package kratos

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/go-kratos/kratos/v3/registry"
)

const (
	// defaultRetryInterval 是 watcher.Next 失败后的默认重试间隔，也是重建退避的起步值。
	defaultRetryInterval = time.Second
	// maxConsecutiveNextFailures 是同一个 watcher 连续返回普通错误多少次后放弃它并重建监听。
	maxConsecutiveNextFailures = 3
	// maxRebuildBackoff 是重建退避的上限；调用方配置的 retryInterval 更大时以 retryInterval 为上限。
	maxRebuildBackoff = 30 * time.Second
)

// errNilRebuiltWatcher 是重建时 discovery.Watch 返回 (nil, nil) 的替身错误，只用于日志。
var errNilRebuiltWatcher = errors.New("selector/kratos: discovery returned a nil watcher")

// discoveryOptions 是 DiscoveryOption 的落点。
type discoveryOptions struct {
	block         bool
	schemes       []string
	allowEmpty    bool
	retryInterval time.Duration
	logger        *slog.Logger
}

// DiscoveryOption 配置 WatchDiscovery；nil 选项被忽略。
type DiscoveryOption func(*discoveryOptions)

// WithBlock 设置是否阻塞等待首轮就绪，默认 true：WatchDiscovery 在拿到第一份有效快照并完成
// target.Apply 之后才返回 nil。设为 false 时立即返回，首轮与其后的更新都在后台完成。
func WithBlock(block bool) DiscoveryOption {
	return func(o *discoveryOptions) {
		o.block = block
	}
}

// WithSchemes 只接受 scheme 在 schemes 内的 endpoint，比较时不区分大小写。空白项被忽略，
// 归一化后为空等价于不过滤；重复调用时后一次的列表覆盖前一次。指定后 endpoint 还必须能被
// url.Parse 解析且 Host 非空，因此 "grpc://" 这类没有主机名的地址会被拒绝。默认不过滤。
func WithSchemes(schemes ...string) DiscoveryOption {
	return func(o *discoveryOptions) {
		o.schemes = normalizeSchemes(schemes)
	}
}

// WithAllowEmpty 设置是否接受空节点列表，默认 false：展开结果为空时忽略本次更新并记一条 Warn，
// 不调用 target.Apply，以免服务发现的瞬态抖动把节点池清空。设为 true 时空列表照常写回。
func WithAllowEmpty(allow bool) DiscoveryOption {
	return func(o *discoveryOptions) {
		o.allowEmpty = allow
	}
}

// WithRetryInterval 设置后台 watcher.Next 失败后的重试间隔，默认 1s，它同时是重建监听时退避的起步值
// 与等待上限的下界；非正值保持默认。等待可以被 ctx 立即打断。
func WithRetryInterval(interval time.Duration) DiscoveryOption {
	return func(o *discoveryOptions) {
		o.retryInterval = interval
	}
}

// WithLogger 设置 WatchDiscovery 使用的日志器，nil 时保持 slog.Default()。
func WithLogger(logger *slog.Logger) DiscoveryOption {
	return func(o *discoveryOptions) {
		o.logger = logger
	}
}

// WatchDiscovery 监听服务 serviceName 的实例变更，把每个实例的 endpoint 展开成 selector.Node 后
// 全量 Apply 给 target，替代各 SDK 手写的 resolver 循环。它是纯 ctx 驱动的：没有 Close，
// ctx 结束时 watcher 立即被停止（每个 watcher 的 Stop 至多调用一次），重试等待与阻塞中的 Next
// 都会立刻被打断，不残留任何协程。
//
// 启动：同步调用 d.Watch，建连失败直接返回该错误。ctx 为 nil、d 为 nil 或 target 为 nil 时返回
// 错误；ctx 已经结束时直接返回 ctx.Err()，这两种情况都不会调用 d.Watch。
//
// 首轮就绪：默认阻塞到拿到第一份有效快照并完成 target.Apply 之后才返回 nil。等待期间 ctx 结束
// 就立即停止 watcher 并返回 ctx.Err()；首轮 Next 报错也停止 watcher 并返回该错误。WithBlock(false)
// 则立即返回 nil，首轮在后台完成。
//
// 自愈重建：返回 nil 之后监听在后台持续，只有 ctx 结束才彻底退出，节点快照不会因为 watcher 自身
// 失效而永久冻结。取消类错误（context.Canceled / DeadlineExceeded）说明 watcher 自己已经终止，
// 立即重建；普通错误先按 WithRetryInterval 重试同一个 watcher，连续失败 3 次后同样重建。重建先停止
// 旧 watcher，再重新调用 d.Watch：首次立即尝试，之后从 WithRetryInterval 起步逐次翻倍，上限为
// max(30s, WithRetryInterval)，等待可被 ctx 立即打断。d.Watch 报错或返回 nil watcher 时只记日志并
// 继续按退避重试。退避只在新 watcher 成功交付一次快照之后才归零，所以建连成功却立刻失效的 watcher
// 不会触发紧循环。
//
// 节点展开：每个实例先筛出 scheme 入选的 endpoint（见 WithSchemes），再逐个构造节点。唯一入选的
// endpoint 直接透传 ins.ID 作为 Node.ID()；同一实例有多个 endpoint 入选时派生为
// 「ins.ID#短哈希」；ins.ID 为空时的兜底规则与 NewNodeFromInstance 相同。空节点列表默认被忽略。
//
// 安全约定：日志里只出现 service、派生后的 node_id、尝试次数、退避与错误，绝不打印原始 endpoint。
func WatchDiscovery(ctx context.Context, d registry.Discovery, serviceName string, target selector.Rebalancer, opts ...DiscoveryOption) error {
	switch {
	case ctx == nil:
		return errors.New("selector/kratos: WatchDiscovery requires a non-nil ctx")
	case d == nil:
		return errors.New("selector/kratos: WatchDiscovery requires a non-nil discovery")
	case target == nil:
		return errors.New("selector/kratos: WatchDiscovery requires a non-nil target")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	o := newDiscoveryOptions(opts)
	watcher, err := d.Watch(ctx, serviceName)
	if err != nil {
		return err
	}
	if watcher == nil {
		return errors.New("selector/kratos: discovery returned a nil watcher")
	}
	return startWatch(ctx, d, watcher, serviceName, target, o)
}

// watcherHandle 把一个 registry.Watcher 与它的「Stop 至多调用一次」保证绑在一起。后台监听可能在
// 重建时换掉 watcher，once 因此必须跟着每个 watcher 走，而不是挂在整段监听上。
type watcherHandle struct {
	watcher  registry.Watcher
	stopOnce sync.Once
}

// discoveryWatch 承载一次 WatchDiscovery 的监听状态：首轮就绪、后台循环与 ctx 监听协程共享它。
// opts 在启动后只读；mu 只保护 handle，handle 指向当前的 watcher，重建时被整体替换。
//
// run 与 awaitFirstSnapshot 都在每轮开头检查 ctx：不能指望 watcher 在 Stop 之后一定报错或阻塞。
// 一个 Stop 之后仍持续返回空快照的异常 registry.Watcher，如果不检查 ctx，会让默认拒绝空列表的
// 循环空转，或让 WithAllowEmpty(true) 的循环在 ctx 结束后继续把空列表写回。
type discoveryWatch struct {
	ctx         context.Context
	discovery   registry.Discovery
	serviceName string
	target      selector.Rebalancer
	opts        discoveryOptions

	mu       sync.Mutex
	handle   *watcherHandle
	loopDone chan struct{}
}

// run 在后台持续监听服务实例变更，只有 ctx 结束才退出。Next 报错时交给 handleNextError：重试同一个
// watcher，或者重建监听。任何路径退出都关闭 loopDone 并停止当前 watcher，让 stopOnDone 立即结束。
// 每轮开头先检查 ctx：已经结束就直接退出，不再调用 Next。
func (w *discoveryWatch) run() {
	defer func() {
		close(w.loopDone)
		w.stopWatcher()
	}()
	// 连续失败数与重建退避只在 run 这一个协程内读写，两者都只在新 watcher 成功交付一次快照后归零。
	var (
		failures int
		backoff  time.Duration
	)
	for {
		if w.ctx.Err() != nil {
			return
		}
		services, err := w.currentHandle().watcher.Next()
		switch {
		case err == nil:
			failures = 0
			if w.apply(services) {
				backoff = 0
			}
		case w.ctx.Err() != nil:
			return
		case !w.handleNextError(err, &failures, &backoff):
			return
		}
	}
}

// awaitFirstSnapshot 循环调用 watcher.Next，直到拿到第一份有效快照并完成 Apply 后返回 nil；
// Next 报错时返回该错误，空列表被忽略时继续等下一轮。每轮开头先检查 ctx：已经结束就返回
// ctx.Err()，不再调用 Next。首轮不做自愈重建：失败原样交还给调用方。
func (w *discoveryWatch) awaitFirstSnapshot() error {
	handle := w.currentHandle()
	for {
		if err := w.ctx.Err(); err != nil {
			return err
		}
		services, err := handle.watcher.Next()
		if err != nil {
			return err
		}
		if w.apply(services) {
			return nil
		}
	}
}

// handleNextError 处理后台 Next 返回的错误，返回是否继续监听。取消类错误说明 watcher 自己已经终止，
// 立即重建监听；普通错误先按 retryInterval 重试同一个 watcher，连续失败达到 maxConsecutiveNextFailures
// 次后同样重建。重建成功后连续失败数归零；任何一步遇到 ctx 结束都返回 false。
func (w *discoveryWatch) handleNextError(err error, failures *int, backoff *time.Duration) bool {
	if watcherEnded(err) {
		w.opts.logger.WarnContext(w.ctx, "discovery watch stopped by watcher, rebuilding",
			"service", w.serviceName, "err", err)
	} else {
		*failures++
		if *failures < maxConsecutiveNextFailures {
			w.opts.logger.ErrorContext(w.ctx, "discovery watch next failed, retrying",
				"service", w.serviceName, "err", err, "failures", *failures, "retry_interval", w.opts.retryInterval)
			return w.sleep(w.opts.retryInterval)
		}
		w.opts.logger.WarnContext(w.ctx, "discovery watch next kept failing, rebuilding",
			"service", w.serviceName, "err", err, "failures", *failures)
	}
	if !w.rebuild(backoff) {
		return false
	}
	*failures = 0
	return true
}

// rebuild 停止失效的 watcher 后重新调用 discovery.Watch，成功装入新 watcher 时返回 true；ctx 结束时
// 返回 false。首次立即尝试，之后每次等待 backoff 再试，等待从 retryInterval 起步逐次翻倍。Watch 报错
// 或返回 nil watcher 都只记日志并继续重试。
//
// backoff 只由 run 在成功拿到一次快照后归零：Watch 成功但新 watcher 立刻又失效时，等待继续增长，
// 不会紧循环。
//
// 装入新 watcher 之后必须再查一次 ctx：ctx 结束与 Watch 返回可能并发，stopOnDone 那一刻停掉的可能
// 还是旧 watcher，新 watcher 不在这里立即停止就会泄漏。
func (w *discoveryWatch) rebuild(backoff *time.Duration) bool {
	w.stopWatcher()
	for attempt := 1; ; attempt++ {
		if !w.sleep(*backoff) {
			return false
		}
		*backoff = nextBackoff(*backoff, w.opts.retryInterval)
		watcher, err := w.discovery.Watch(w.ctx, w.serviceName)
		if err == nil && watcher == nil {
			err = errNilRebuiltWatcher
		}
		if err != nil {
			if w.ctx.Err() != nil {
				return false
			}
			w.opts.logger.ErrorContext(w.ctx, "discovery watch rebuild failed, retrying",
				"service", w.serviceName, "attempt", attempt, "backoff", *backoff, "err", err)
			continue
		}
		handle := &watcherHandle{watcher: watcher}
		w.swapHandle(handle)
		if w.ctx.Err() != nil {
			w.stopHandle(handle)
			return false
		}
		return true
	}
}

// stopOnDone 等待 ctx 结束后停止 watcher，以解除阻塞中的 Next；监听协程先退出时经 loopDone 立即结束。
func (w *discoveryWatch) stopOnDone() {
	select {
	case <-w.ctx.Done():
		w.stopWatcher()
	case <-w.loopDone:
	}
}

// stopWatcher 停止调用那一刻的当前 watcher（至多一次）。之后才装入的新 watcher 由装入方负责：
// 调用方若在 stopWatcher 之后换了 watcher，必须再检查 ctx 并停止新 watcher。
func (w *discoveryWatch) stopWatcher() {
	w.stopHandle(w.currentHandle())
}

// stopHandle 保证 handle 的 Stop 至多被调用一次；停止失败只记一条 Warn，不影响监听流程。
// 调用方不得持有 w.mu：Stop 可能要等到阻塞中的 Next 返回。
func (w *discoveryWatch) stopHandle(handle *watcherHandle) {
	if handle == nil {
		return
	}
	handle.stopOnce.Do(func() {
		if err := handle.watcher.Stop(); err != nil {
			w.opts.logger.WarnContext(w.ctx, "discovery watcher stop failed",
				"service", w.serviceName, "err", err)
		}
	})
}

// currentHandle 返回此刻的 watcher handle。
func (w *discoveryWatch) currentHandle() *watcherHandle {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.handle
}

// swapHandle 把当前 watcher 换成 handle，旧 watcher 不会被停止，调用方负责。
func (w *discoveryWatch) swapHandle(handle *watcherHandle) {
	w.mu.Lock()
	w.handle = handle
	w.mu.Unlock()
}

// sleep 等待 interval 后返回 true，interval 非正时不等待；等待期间 ctx 结束时立即返回 false。
func (w *discoveryWatch) sleep(interval time.Duration) bool {
	if interval <= 0 {
		return w.ctx.Err() == nil
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-w.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// apply 把服务实例列表展开为节点并写入 target，返回是否已写入。allowEmpty 为 false 且展开结果
// 为空时记一条 Warn 并跳过本次 Apply，不把瞬态空列表写回。
func (w *discoveryWatch) apply(services []*registry.ServiceInstance) bool {
	nodes := w.convert(services)
	if len(nodes) == 0 && !w.opts.allowEmpty {
		w.opts.logger.WarnContext(w.ctx, "discovery returned no usable endpoint, update skipped",
			"service", w.serviceName, "instances", len(services))
		return false
	}
	w.target.Apply(nodes)
	return true
}

// convert 把服务实例列表展开为节点列表：跳过 nil 实例，对每个实例先筛出入选的 endpoint，再逐个
// 构造节点；同一实例有多个 endpoint 入选时，Node.ID() 在 ins.ID 之后追加短哈希后缀保持唯一。
// 构造失败的 endpoint 被跳过。
func (w *discoveryWatch) convert(services []*registry.ServiceInstance) []selector.Node {
	var nodes []selector.Node
	for _, ins := range services {
		if ins == nil {
			continue
		}
		matched := w.opts.matchEndpoints(ins.Endpoints)
		for _, endpoint := range matched {
			node, err := buildNodeFromInstance(w.ctx, "", endpoint, ins, len(matched) > 1, w.opts.logger)
			if err != nil {
				continue
			}
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// matchEndpoints 返回 endpoints 中入选的那些，放在新切片里，不修改入参。
func (o discoveryOptions) matchEndpoints(endpoints []string) []string {
	var matched []string
	for _, endpoint := range endpoints {
		if o.accepts(endpoint) {
			matched = append(matched, endpoint)
		}
	}
	return matched
}

// accepts 报告 endpoint 是否入选。未配置 schemes 时除空白外全部入选；配置后 endpoint 必须能被
// url.Parse 解析、scheme 与配置之一大小写不敏感地相等、且 Host 非空。
func (o discoveryOptions) accepts(endpoint string) bool {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return false
	}
	if len(o.schemes) == 0 {
		return true
	}
	parsed, err := url.Parse(endpoint)
	return err == nil && parsed.Host != "" && slices.Contains(o.schemes, strings.ToLower(parsed.Scheme))
}

// watcherEnded 报告 Next 的错误是否为取消类：watcher 因此自行终止，继续调用它没有意义。
func watcherEnded(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// nextBackoff 返回下一次重建之前还要等多久：还没等过就是 retryInterval，之后逐次翻倍，上限是
// maxRebuildBackoff 与 retryInterval 中的较大者。
func nextBackoff(current, retryInterval time.Duration) time.Duration {
	limit := max(maxRebuildBackoff, retryInterval)
	switch {
	case current <= 0:
		return retryInterval
	case current > limit/2:
		return limit
	default:
		return min(2*current, limit)
	}
}

// newDiscoveryOptions 返回默认选项并依次应用 opts：阻塞首轮、不过滤 scheme、拒绝空列表、
// 1s 重试、slog.Default()。非正的重试间隔与 nil 的 logger 回退到默认值。
func newDiscoveryOptions(opts []DiscoveryOption) discoveryOptions {
	o := discoveryOptions{block: true, retryInterval: defaultRetryInterval}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.retryInterval <= 0 {
		o.retryInterval = defaultRetryInterval
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}
	return o
}

// startWatch 启动监听：opts.block 为 true 时阻塞到首轮就绪，否则立即返回。
func startWatch(ctx context.Context, d registry.Discovery, watcher registry.Watcher, serviceName string, target selector.Rebalancer, opts discoveryOptions) error {
	w := &discoveryWatch{
		ctx:         ctx,
		discovery:   d,
		serviceName: serviceName,
		target:      target,
		opts:        opts,
		handle:      &watcherHandle{watcher: watcher},
		loopDone:    make(chan struct{}),
	}
	if !opts.block {
		go w.run()
		go w.stopOnDone()
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- w.awaitFirstSnapshot() }()
	select {
	case <-ctx.Done():
		w.stopWatcher()
		return ctx.Err()
	case err := <-done:
		if err != nil {
			w.stopWatcher()
			return err
		}
		go w.run()
		go w.stopOnDone()
		return nil
	}
}

// normalizeSchemes 去除空白项并转成小写；结果为空时返回 nil。
func normalizeSchemes(schemes []string) []string {
	var normalized []string
	for _, scheme := range schemes {
		if scheme = strings.ToLower(strings.TrimSpace(scheme)); scheme != "" {
			normalized = append(normalized, scheme)
		}
	}
	return normalized
}
