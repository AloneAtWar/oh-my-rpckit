package batcher

import (
	"context"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// Transport 是微批攒包器，实现 jsonrpc.NodeTransport。它把发往同一节点、同一 JSON-RPC 版本、同一隔离
// 通道、同一目标（URL 与请求头）的并发单请求攒成一个批次，交给 next 发送一次，再把应答拆回给各个
// 调用方；不参与攒包的请求零等待直接透传给 next。
//
// 它零常驻：没有 Close、没有后台协程与清理循环。发送批次的协程只在该批次在途期间存在，定时器只在一个
// 分桶有请求排队时存在，分桶在队列排空且没有在途批次时立即回收。Transport 必须并发安全，构造后只读，
// next 同样必须并发安全。
type Transport struct {
	next           jsonrpc.NodeTransport
	defaults       NodePolicy
	nodePolicy     NodePolicyFunc
	methodPolicy   MethodPolicyFunc
	bypassMethods  map[string]struct{}
	bypassPrefixes []string
	hooks          Hooks

	// mu 只保护 buckets。锁序恒为 Transport.mu → bucket.mu：持有 bucket.mu 时绝不能再拿 Transport.mu。
	mu      sync.Mutex
	buckets map[bucketKey]*bucket
}

// plan 是一次请求的攒包决策：key 是它该进的分桶，limits 是它生效的上限。
type plan struct {
	key    bucketKey
	limits limits
}

var _ jsonrpc.NodeTransport = (*Transport)(nil)

// New 用 opts 构造包在 next 外层的微批攒包器；next 为 nil 时返回 ErrNilTransport。
func New(next jsonrpc.NodeTransport, opts ...Option) (*Transport, error) {
	if next == nil {
		return nil, ErrNilTransport
	}
	cfg := defaultConfig()
	cfg.normalize(opts)
	return &Transport{
		next:           next,
		defaults:       cfg.defaults,
		nodePolicy:     cfg.nodePolicy,
		methodPolicy:   cfg.methodPolicy,
		bypassMethods:  cfg.bypassSet(),
		bypassPrefixes: cfg.bypassPrefixes,
		hooks:          cfg.hooks,
		buckets:        make(map[bucketKey]*bucket),
	}, nil
}

// Send 实现 jsonrpc.NodeTransport.Send。满足任一绕过条件时零等待直接透传给 next：调用方要求不攒包
// （req.NoBatch）、req 不是单请求、节点不支持攒包、生效的条数上限不大于 1 或字节上限不为正数、method
// 命中绕过规则、单条请求的载荷已经超过字节上限。其余请求进入分桶排队，按条数、字节数与等待时长刷出。
//
// 调用方自己的 ctx 只决定它等多久：ctx 结束时立即返回 ctx.Err()，只摘掉（或离开）它自己那一条，
// 同批的其他请求不受影响；批内全部等待者都离开时底层请求立即中止。
func (t *Transport) Send(ctx context.Context, req *jsonrpc.NodeRequest) (*jsonrpc.NodeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, ok := t.plan(req)
	if !ok {
		return t.next.Send(ctx, req)
	}
	it := newItem(req, p.limits)
	// 单条请求已经超过批的字节上限：不让它挤掉整队列，也不让它拖垮同批请求。
	if it.size > p.limits.maxBytes {
		return t.next.Send(ctx, req)
	}
	for _, bt := range t.enqueue(p.key, it, p.limits) {
		t.launch(bt)
	}
	select {
	case res := <-it.res:
		return res.resp, res.err
	case <-ctx.Done():
		t.cancelItem(it)
		return nil, ctx.Err()
	}
}

// plan 决定 req 是否参与攒包。满足任一绕过条件时返回 ok=false，调用方必须直接透传。
func (t *Transport) plan(req *jsonrpc.NodeRequest) (plan, bool) {
	if req == nil || req.NoBatch || req.Node == nil || len(req.Requests) != 1 {
		return plan{}, false
	}
	node := t.nodePolicyFor(req.Node)
	policy := t.methodPolicyFor(req)
	lim := resolveLimits(node, policy)
	// 字节上限不为正数时任何请求都装不进一批：与条数上限一样等效关闭攒包，不必再算分桶键的摘要。
	if !node.SupportsBatch || lim.maxSize <= 1 || lim.maxBytes <= 0 || policy.Bypass || t.bypassed(req.Requests[0].Method) {
		return plan{}, false
	}
	return plan{
		key: bucketKey{
			nodeID:  req.Node.ID(),
			version: wireVersion(req.Version),
			lane:    policy.Lane,
			target:  targetHash(req.URL, req.Header),
		},
		limits: lim,
	}, true
}

// nodePolicyFor 给出节点的攒包策略：配置了 WithNodePolicy 时完全由它决定，否则以默认策略为基准
// 叠加节点 Metadata 的静态标签。
func (t *Transport) nodePolicyFor(node selector.Node) NodePolicy {
	if t.nodePolicy != nil {
		return t.nodePolicy(node)
	}
	return ResolveNodePolicyFromMetadata(node, t.defaults)
}

// methodPolicyFor 给出这一次尝试的方法策略；没有配置时是零值。
func (t *Transport) methodPolicyFor(req *jsonrpc.NodeRequest) MethodPolicy {
	if t.methodPolicy != nil {
		return t.methodPolicy(req)
	}
	return MethodPolicy{}
}

// bypassed 报告 method 是否命中显式的绕过名单或前缀。
func (t *Transport) bypassed(method string) bool {
	if _, ok := t.bypassMethods[method]; ok {
		return true
	}
	for _, prefix := range t.bypassPrefixes {
		if strings.HasPrefix(method, prefix) {
			return true
		}
	}
	return false
}

// enqueue 把 it 放进 key 对应的分桶，返回需要调用方立即发送的批次（至多两个）。
func (t *Transport) enqueue(key bucketKey, it *item, lim limits) []*batch {
	for {
		t.mu.Lock()
		b := t.buckets[key]
		if b == nil {
			b = &bucket{key: key}
			t.buckets[key] = b
		}
		t.mu.Unlock()
		b.mu.Lock()
		if b.dead {
			// 等锁期间这个分桶已经被回收：重新取桶。
			b.mu.Unlock()
			continue
		}
		batches := t.pushLocked(b, it, lim)
		b.mu.Unlock()
		return batches
	}
}

// pushLocked 把 it 追加进 b 的队列，并按条数、字节数与等待时长三个维度决定刷出。调用时必须持有 b.mu，
// 且不得持有 Transport.mu。
//
// 条数与字节数都按队列的最紧上限切分：旧队列加上新项会超出两者较小的那个上限时，先把旧队列整批刷出，
// 新项成为下一批的首项。因此任何一个批次都不会超出批内任何一条请求的上限，声明了小上限的请求也不会
// 被同通道里上限更宽松的请求带大。
//
// 等待时长按 it 自己生效的 MaxWait 决定：不为正数时它不等凑批，队列连同它自己立刻整批刷出（按等待到时
// 记账），不为它建零时长的定时器；为正数时它入队后至多等这么久，比当前定时器更早时就收紧定时器。
func (t *Transport) pushLocked(b *bucket, it *item, lim limits) []*batch {
	var batches []*batch
	now := time.Now()
	if len(b.pending) > 0 {
		switch {
		case b.pendingBytes+it.size > min(b.queueMaxBytes, lim.maxBytes):
			batches = append(batches, b.takeLocked(FlushByBytes))
		case len(b.pending)+1 > min(b.queueMaxSize, lim.maxSize):
			batches = append(batches, b.takeLocked(FlushBySize))
		}
	}
	it.bucket, it.enqueuedAt = b, now
	b.pending = append(b.pending, it)
	b.pendingBytes += it.size
	if len(b.pending) == 1 {
		b.queueMaxSize, b.queueMaxBytes = lim.maxSize, lim.maxBytes
	} else {
		b.queueMaxSize = min(b.queueMaxSize, lim.maxSize)
		b.queueMaxBytes = min(b.queueMaxBytes, lim.maxBytes)
	}
	if lim.maxWait <= 0 {
		// 排在它前面的旧项随这一批一起发出：只会比它们自己的时限更早，不会更晚。
		return append(batches, b.takeLocked(FlushByTimer))
	}
	deadline := now.Add(lim.maxWait)
	switch {
	case len(b.pending) == 1:
		t.armTimerLocked(b, deadline)
	case deadline.Before(b.deadline):
		// 新项的等待时限更早：收紧定时器，让它按时刷出。
		t.armTimerLocked(b, deadline)
	}
	switch {
	case len(b.pending) >= b.queueMaxSize:
		batches = append(batches, b.takeLocked(FlushBySize))
	case b.pendingBytes >= b.queueMaxBytes:
		batches = append(batches, b.takeLocked(FlushByBytes))
	}
	return batches
}

// armTimerLocked 把 b 的定时器设为在 deadline 触发：已有的定时器被替换，代际号递增，旧定时器迟到的
// 回调据此自行退出。调用时必须持有 b.mu。
func (t *Transport) armTimerLocked(b *bucket, deadline time.Time) {
	b.stopTimerLocked()
	b.deadline = deadline
	b.timerGen++
	gen := b.timerGen
	b.timer = time.AfterFunc(time.Until(deadline), func() { t.fireTimer(b, gen) })
}

// fireTimer 是定时器的回调：代际号相符且分桶仍存活时，把队列按「等待到时」刷出。
func (t *Transport) fireTimer(b *bucket, gen uint64) {
	b.mu.Lock()
	if b.dead || b.timerGen != gen {
		b.mu.Unlock()
		return
	}
	bt := b.takeLocked(FlushByTimer)
	b.mu.Unlock()
	if bt != nil {
		// 定时器回调协程同样不属于任何调用方：底层传输的 panic 在这里转成错误，不让它冲垮进程。
		defer catchPanic(bt)
		t.dispatch(bt)
	}
}

// dispatch 把一个刷出的批次发给底层传输并把结果分发给各等待者。它绝不运行在任何一个等待者的协程里：
// 入队触发的刷出经 launch 交给独立的协程，等待到时的刷出在定时器回调协程里执行。这样每一条等待者
// 都始终停在 select 上，能按自己的 ctx 及时返回；最后一个离开时底层请求立即中止。
func (t *Transport) dispatch(bt *batch) {
	// 收尾先登记：后面无论怎样退出，在途计数都会归零、分桶都能被回收。
	defer t.finishBatch(bt)
	defer bt.flight.cancel()
	t.notifyFlush(bt)
	if err := bt.flight.ctx.Err(); err != nil {
		// 等待者已经全部离开：底层请求已被中止，不再发出。
		for _, it := range bt.items {
			it.res <- sendResult{err: err}
		}
		return
	}
	if len(bt.items) == 1 {
		// 只剩一条：原请求原样单发，不改写 ID，也不需要罚分闸门。
		resp, err := t.next.Send(bt.flight.ctx, bt.items[0].req)
		bt.items[0].res <- sendResult{resp: resp, err: err}
		return
	}
	for i, res := range t.sendBatch(bt) {
		bt.items[i].res <- res
	}
}

// sendBatch 合成并发送一个多条请求的批次，返回与 bt.items 等长、一一对应的结果。
func (t *Transport) sendBatch(bt *batch) []sendResult {
	batchReq, err := buildBatchRequest(bt.items)
	if err != nil {
		return deliver(bt.items, nil, err)
	}
	resp, err := t.next.Send(bt.flight.ctx, batchReq)
	return splitResponse(resp, err, bt.items)
}

// launch 在独立的协程里发送一个入队时刷出的批次。这个协程只存在于该批次在途期间：批内全部等待者
// 离开时底层请求被中止，协程随之结束；Transport 自身不持有任何常驻协程。
func (t *Transport) launch(bt *batch) {
	go func() {
		defer catchPanic(bt)
		t.dispatch(bt)
	}()
}

// notifyFlush 在锁外回调观测钩子；没有配置时零开销。
func (t *Transport) notifyFlush(bt *batch) {
	if t.hooks.OnFlush == nil {
		return
	}
	// 钩子的 panic 隔离在回调里：观测是旁路，一个回调的缺陷既不能中止这一批，也不能传给调用方。
	defer isolateHookPanic()
	t.hooks.OnFlush(FlushEvent{
		NodeID: bt.bucket.key.nodeID,
		Lane:   bt.bucket.key.lane,
		Size:   len(bt.items),
		Bytes:  bt.bytes,
		Wait:   bt.wait,
		Reason: bt.reason,
	})
}

// isolateHookPanic 吸掉观测钩子的 panic。它运行在不属于任何调用方的发送协程里，冒泡会崩溃整个进程；
// 转成错误则会让一个观测回调的缺陷打断整批流量。钩子出错只影响它自己的观测数据。
func isolateHookPanic() { _ = recover() }

// finishBatch 在一个批次结束后把分桶的在途批次数减一，并尝试回收已经空闲的分桶。
func (t *Transport) finishBatch(bt *batch) {
	b := bt.bucket
	b.mu.Lock()
	b.inFlight--
	b.mu.Unlock()
	t.reclaim(b)
}

// cancelItem 处理一个等待者的 ctx 结束。请求还没发出就把它从队列里摘掉（全员摘空时不发任何 HTTP
// 请求）；已经在途则只让这一个等待者离开，批内全部等待者都离开时才中止底层请求。
func (t *Transport) cancelItem(it *item) {
	b := it.bucket
	var cancel context.CancelFunc
	b.mu.Lock()
	if it.flight == nil {
		b.removeLocked(it)
	} else if it.flight.leave() {
		cancel = it.flight.cancel
	}
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	t.reclaim(b)
}

// reclaim 在分桶已经空闲（没有排队、没有在途批次、没有定时器）时把它从表里摘除并标记为 dead；
// 仍持有它引用的路径看到 dead 后会重新取桶。
func (t *Transport) reclaim(b *bucket) {
	t.mu.Lock()
	defer t.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dead || len(b.pending) > 0 || b.inFlight > 0 || b.timer != nil {
		return
	}
	b.dead = true
	delete(t.buckets, b.key)
}

// bucketCount 返回当前存活的分桶数，测试用它验证空桶被回收。
func (t *Transport) bucketCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.buckets)
}

// catchPanic 把底层传输在发送协程里的 panic 转交给批内各等待者：那个协程不属于任何调用方，调用方的
// recovery 中间件接不到它，让它冒泡只会让整个进程崩溃。错误文本带上 panic 的值与堆栈。
//
// 交付是非阻塞的：panic 可能发生在部分结果已经交付、对应等待者已经离开之后，那些容量为 1 的通道已经
// 满了，阻塞发送会让这个协程永远回不来。已经拿到结果的等待者不需要再被告知一次。
func catchPanic(bt *batch) {
	cause := recover()
	if cause == nil {
		return
	}
	err := fmt.Errorf("batcher: node transport panicked: %v\n%s", cause, debug.Stack())
	for _, it := range bt.items {
		select {
		case it.res <- sendResult{err: err}:
		default:
		}
	}
}
