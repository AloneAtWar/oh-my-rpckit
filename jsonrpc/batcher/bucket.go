package batcher

import (
	"context"
	"crypto/sha256"
	"hash"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// bucketKey 是分桶键：只有键完全相同的请求才会被合成一个物理批次。
type bucketKey struct {
	// nodeID 是 Node.ID()。
	nodeID string
	// version 是 JSON-RPC 版本：1.0 与 2.0 的请求绝不混批。
	version jsonrpc.Version
	// lane 是方法策略给出的隔离通道，默认通道为空串。
	lane string
	// target 是 URL 与全部请求头的 SHA-256 摘要。
	target [32]byte
}

// sendResult 是底层传输对一个请求的应答。
type sendResult struct {
	resp *jsonrpc.NodeResponse
	err  error
}

// item 是队列里的一个请求连同它取结果的通道。
type item struct {
	// req 是这一次尝试的原始请求。
	req *jsonrpc.NodeRequest
	// size 是它作为批内一个元素的载荷估算上界。
	size int
	// res 交付结果；容量为 1，至多交付一次，发送永不阻塞。
	res chan sendResult
	// bucket 是它所在的分桶，入队时写入。
	bucket *bucket
	// enqueuedAt 是入队时刻，用来统计等待时长。
	enqueuedAt time.Time
	// lim 是它生效的上限：队列的生效上限取排队中各请求 lim 的最紧值，摘掉一条后按剩余项重算。
	lim limits
	// flight 在被刷出时于 bucket.mu 下写入；nil 表示尚未发出。
	flight *flight
}

// flight 是一个刷出批次的共享在途状态。
type flight struct {
	// ctx 是底层请求使用的 context：它不继承任何单个调用方的 ctx。
	ctx    context.Context
	cancel context.CancelFunc
	// waiters 是仍在等待这一批的调用方数量，归零时取消 ctx。
	waiters atomic.Int64
	// gate 是批内请求共享的罚分闸门；只有 1 条请求时为 nil。
	gate *batchPenaltyGate
}

// leave 记录一个等待者离开，报告这一批是否已经无人等待。
func (f *flight) leave() bool { return f.waiters.Add(-1) == 0 }

// batch 是一次刷出：items 按入队顺序排列，共享同一个 flight。
type batch struct {
	bucket *bucket
	items  []*item
	flight *flight
	// bytes 是批内载荷估算之和。
	bytes int
	// reason 是刷出原因，wait 是批内首条请求在队列里等待的时长。
	reason FlushReason
	wait   time.Duration
}

// batchPenaltyGate 是一个物理批次共享的罚分闸门：K 条请求合成的一次往返只按一次节点故障、一次限流
// 记账，重复的结论改记为 OutcomeCanceled，避免把一个故障放大成 K 次罚分而误触发熔断或指数冷却。
// 其余结论原样放行；调用方自己取消的请求回灌的是 OutcomeCanceled，不会占用名额。
type batchPenaltyGate struct {
	nodeErrorClaimed   atomic.Bool
	rateLimitedClaimed atomic.Bool
}

// filter 是挂到批内每个请求上的 OutcomeFilter：它只改写回灌给 Balancer 的结论。
func (g *batchPenaltyGate) filter(outcome selector.Outcome) selector.Outcome {
	switch outcome {
	case selector.OutcomeNodeError:
		if g.nodeErrorClaimed.CompareAndSwap(false, true) {
			return selector.OutcomeNodeError
		}
		return selector.OutcomeCanceled
	case selector.OutcomeRateLimited:
		if g.rateLimitedClaimed.CompareAndSwap(false, true) {
			return selector.OutcomeRateLimited
		}
		return selector.OutcomeCanceled
	default:
		return outcome
	}
}

// chainFilter 把罚分闸门接在已有的过滤器之后：已有的先改写，闸门再对结果去重。
func chainFilter(existing, gate func(selector.Outcome) selector.Outcome) func(selector.Outcome) selector.Outcome {
	if existing == nil {
		return gate
	}
	return func(outcome selector.Outcome) selector.Outcome {
		return gate(existing(outcome))
	}
}

// bucket 是一个分桶键下的攒包队列与它的在途状态。mu 保护下面的全部字段；锁序恒为
// Transport.mu → bucket.mu，持有 bucket.mu 时绝不能再拿 Transport.mu。
type bucket struct {
	key bucketKey
	mu  sync.Mutex
	// pending 是尚未发出的请求，按入队顺序排列。
	pending []*item
	// pendingBytes 是 pending 的载荷估算之和。
	pendingBytes int
	// queueMaxSize 与 queueMaxBytes 是当前队列的生效上限：排队中各请求上限的最小值，队列为空时无意义。
	// 同一个通道里不同方法的请求可以带着各自更紧的上限入队，批次一律按队列里最紧的那个切分。
	queueMaxSize  int
	queueMaxBytes int
	// timer 是当前等待凑批的定时器，队列非空时恒不为 nil。
	timer *time.Timer
	// deadline 是 timer 的触发时刻。
	deadline time.Time
	// timerGen 是定时器的代际号：每次停止或重设都递增，旧定时器迟到的回调据此退出。
	timerGen uint64
	// inFlight 是已经刷出、尚未结束的批次数。
	inFlight int
	// dead 在分桶被回收时置为 true：仍持有它引用的路径看到后必须重新取桶。
	dead bool
}

// targetHash 计算 URL 与请求头的摘要：键按原样排序，值保持原顺序，全部参与摘要，每一段都带上
// 十进制长度与 NUL 分隔符来界定边界。分桶键里只保存摘要，不驻留明文 URL 口令或鉴权头。
func targetHash(url string, header http.Header) [32]byte {
	hash := sha256.New()
	writeHashField(hash, url)
	for _, key := range slices.Sorted(maps.Keys(header)) {
		writeHashField(hash, key)
		writeHashLength(hash, len(header[key]))
		for _, value := range header[key] {
			writeHashField(hash, value)
		}
	}
	var sum [32]byte
	hash.Sum(sum[:0])
	return sum
}

// writeHashField 以「十进制长度 + NUL」为前缀写入 text。
func writeHashField(hash hash.Hash, text string) {
	writeHashLength(hash, len(text))
	hash.Write([]byte(text))
}

// writeHashLength 写入一个十进制长度与 NUL 分隔符：NUL 不会出现在十进制数字里，长度与内容不会串味。
func writeHashLength(hash hash.Hash, length int) {
	hash.Write([]byte(strconv.Itoa(length)))
	hash.Write([]byte{0})
}

// takeLocked 把队列里的全部请求作为一批取出：停止定时器、建立共享的 flight、挂上罚分闸门，并把
// 在途批次数加一。调用时必须持有 b.mu；队列为空时返回 nil。
func (b *bucket) takeLocked(reason FlushReason) *batch {
	b.stopTimerLocked()
	if len(b.pending) == 0 {
		return nil
	}
	items := b.pending
	b.pending, b.pendingBytes = nil, 0
	ctx, cancel := context.WithCancel(context.Background())
	f := &flight{ctx: ctx, cancel: cancel}
	f.waiters.Store(int64(len(items)))
	bt := &batch{bucket: b, items: items, flight: f, reason: reason, wait: time.Since(items[0].enqueuedAt)}
	for _, it := range items {
		it.flight = f
		bt.bytes += it.size
	}
	if len(items) > 1 {
		f.gate = &batchPenaltyGate{}
		for _, it := range items {
			it.req.OutcomeFilter = chainFilter(it.req.OutcomeFilter, f.gate.filter)
		}
	}
	b.inFlight++
	return bt
}

// removeLocked 把尚未发出的 it 从队列里摘除并扣减字节数，再把队列的生效上限重算为剩余请求里最紧的那个：
// 被摘掉的请求不再约束留在队列里的请求。队列因此变空时停掉定时器并清零上限；it 不在队列里时什么也不做。
// 调用时必须持有 b.mu。
func (b *bucket) removeLocked(it *item) {
	index := slices.Index(b.pending, it)
	if index < 0 {
		return
	}
	b.pending = slices.Delete(b.pending, index, index+1)
	b.pendingBytes -= it.size
	if len(b.pending) == 0 {
		b.stopTimerLocked()
		b.queueMaxSize, b.queueMaxBytes = 0, 0
		return
	}
	b.queueMaxSize, b.queueMaxBytes = b.pending[0].lim.maxSize, b.pending[0].lim.maxBytes
	for _, pending := range b.pending[1:] {
		b.queueMaxSize = min(b.queueMaxSize, pending.lim.maxSize)
		b.queueMaxBytes = min(b.queueMaxBytes, pending.lim.maxBytes)
	}
}

// stopTimerLocked 停掉定时器并递增代际号：已经出发、正在等锁的旧回调据此自行退出。
// 调用时必须持有 b.mu。
func (b *bucket) stopTimerLocked() {
	b.timerGen++
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
}
