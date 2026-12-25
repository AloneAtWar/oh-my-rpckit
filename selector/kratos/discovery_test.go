package kratos

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/go-kratos/kratos/v3/registry"
	"github.com/go-kratos/kratos/v3/selector/p2c"
)

// watchEvent 是 scriptedWatcher 的一次 Next 返回：一份快照或一个错误。
type watchEvent struct {
	services []*registry.ServiceInstance
	err      error
}

// snapshot 构造一份快照事件。
func snapshot(instances ...*registry.ServiceInstance) watchEvent {
	return watchEvent{services: instances}
}

// failure 构造一个错误事件。
func failure(err error) watchEvent {
	return watchEvent{err: err}
}

// scriptedWatcher 按脚本返回快照或错误；脚本用尽后阻塞，直到有新事件或 Stop 被调用。
// 它刻意不响应父 ctx，模拟最坏情况：只能靠 Stop 解除阻塞中的 Next。
type scriptedWatcher struct {
	ctx    context.Context
	cancel context.CancelFunc
	notify chan struct{}

	mu        sync.Mutex
	queue     []watchEvent
	nextCalls int
	delivered int
	waiting   int
	stops     int
}

// newScriptedWatcher 构造一个带初始脚本的 watcher。
func newScriptedWatcher(events ...watchEvent) *scriptedWatcher {
	ctx, cancel := context.WithCancel(context.Background())
	watcher := &scriptedWatcher{ctx: ctx, cancel: cancel, notify: make(chan struct{}, 1)}
	watcher.push(events...)
	return watcher
}

// Next 返回脚本中的下一件事；脚本用尽后阻塞，直到有新事件或 Stop 被调用。
func (w *scriptedWatcher) Next() ([]*registry.ServiceInstance, error) {
	for {
		w.mu.Lock()
		w.nextCalls++
		if len(w.queue) > 0 {
			event := w.queue[0]
			w.queue = w.queue[1:]
			w.delivered++
			w.mu.Unlock()
			return event.services, event.err
		}
		w.waiting++
		w.mu.Unlock()

		var err error
		select {
		case <-w.ctx.Done():
			err = w.ctx.Err()
		case <-w.notify:
		}
		w.mu.Lock()
		w.waiting--
		w.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// Stop 记录调用次数并解除阻塞中的 Next。
func (w *scriptedWatcher) Stop() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stops++
	w.cancel()
	return nil
}

// push 追加脚本事件并唤醒阻塞中的 Next。
func (w *scriptedWatcher) push(events ...watchEvent) {
	w.mu.Lock()
	w.queue = append(w.queue, events...)
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

// stopCount 返回 Stop 被调用的次数。
func (w *scriptedWatcher) stopCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stops
}

// callCount 返回 Next 被调用的次数。
func (w *scriptedWatcher) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextCalls
}

// deliveredCount 返回已经交出去的脚本事件数。
func (w *scriptedWatcher) deliveredCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.delivered
}

// isWaiting 报告是否有 Next 正阻塞在等待新事件。
func (w *scriptedWatcher) isWaiting() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.waiting > 0
}

// spinningWatcher 模拟一种异常的 watcher：Stop 之后 Next 既不报错也不阻塞，而是持续返回空快照
// (nil, nil)。它不响应任何 ctx，discoveryWatch 只能靠自己在每轮开头检查 ctx 来打断循环。
// 它是并发安全的。
type spinningWatcher struct {
	mu        sync.Mutex
	nextCalls int
	stops     int
}

// Next 立即返回一份空快照。
func (w *spinningWatcher) Next() ([]*registry.ServiceInstance, error) {
	w.mu.Lock()
	w.nextCalls++
	w.mu.Unlock()
	return nil, nil
}

// Stop 只记录调用次数，此后的 Next 照旧返回空快照。
func (w *spinningWatcher) Stop() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stops++
	return nil
}

// callCount 返回 Next 被调用的次数。
func (w *spinningWatcher) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextCalls
}

// stopCount 返回 Stop 被调用的次数。
func (w *spinningWatcher) stopCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stops
}

// scriptedDiscovery 返回预置的 watcher 或错误，并记录 Watch 收到的参数。
type scriptedDiscovery struct {
	watcher    registry.Watcher
	watchErr   error
	nilWatcher bool

	mu       sync.Mutex
	watches  int
	watchCtx context.Context
	name     string
}

// GetService 本测试组不用，返回空列表。
func (d *scriptedDiscovery) GetService(context.Context, string) ([]*registry.ServiceInstance, error) {
	return []*registry.ServiceInstance{}, nil
}

// Watch 记录入参后返回预置结果；nilWatcher 为 true 时返回 (nil, nil)。
func (d *scriptedDiscovery) Watch(ctx context.Context, serviceName string) (registry.Watcher, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.watches++
	d.watchCtx = ctx
	d.name = serviceName
	if d.watchErr != nil {
		return nil, d.watchErr
	}
	var watcher registry.Watcher
	if !d.nilWatcher {
		watcher = d.watcher
	}
	return watcher, nil
}

// watchCount 返回 Watch 被调用的次数。
func (d *scriptedDiscovery) watchCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.watches
}

// watchedName 返回最近一次 Watch 收到的服务名。
func (d *scriptedDiscovery) watchedName() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.name
}

// watchedCtx 返回最近一次 Watch 收到的 ctx。
func (d *scriptedDiscovery) watchedCtx() context.Context {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.watchCtx
}

// applyRecorder 记录每次 Apply 收到的节点，并在收到时发出信号。
type applyRecorder struct {
	mu      sync.Mutex
	applies [][]selector.Node
	wake    chan struct{}
}

// newApplyRecorder 构造一个记录型 Rebalancer。
func newApplyRecorder() *applyRecorder {
	return &applyRecorder{wake: make(chan struct{}, 1)}
}

// Apply 记录 nodes 的拷贝并发出信号。
func (r *applyRecorder) Apply(nodes []selector.Node) {
	r.mu.Lock()
	r.applies = append(r.applies, slices.Clone(nodes))
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// applied 返回到目前为止收到的节点批次。
func (r *applyRecorder) applied() [][]selector.Node {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.applies)
}

// waitApplies 等到至少 n 次 Apply 后返回全部批次，超时则终止测试。
func (r *applyRecorder) waitApplies(t *testing.T, n int) [][]selector.Node {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		batches := r.applied()
		if len(batches) >= n {
			return batches
		}
		select {
		case <-r.wake:
		case <-deadline:
			t.Fatalf("got %d Apply calls, want at least %d", len(batches), n)
		}
	}
}

// quietLogger 返回丢弃全部输出的日志器。
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startWatching 在后台协程里用日志器 logger 调用 WatchDiscovery，返回它的结果通道。
func startWatching(ctx context.Context, watcher registry.Watcher, target selector.Rebalancer, logger *slog.Logger, opts ...DiscoveryOption) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- WatchDiscovery(ctx, &scriptedDiscovery{watcher: watcher}, "svc", target, append(opts, WithLogger(logger))...)
	}()
	return done
}

// awaitResult 在 2s 内等待后台 WatchDiscovery 的结果，超时则终止测试。
func awaitResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("WatchDiscovery did not return within 2s")
		return nil
	}
}

// consumeSnapshot 用阻塞模式消费一份能产出节点的快照：WatchDiscovery 返回后立即取消监听，
// 返回那段时间里收到的全部 Apply。空快照不能用这个助手：阻塞模式会一直等下去。
func consumeSnapshot(t *testing.T, services []*registry.ServiceInstance, opts ...DiscoveryOption) [][]selector.Node {
	t.Helper()
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, newScriptedWatcher(snapshot(services...)), target, quietLogger(), opts...)
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	applies := target.applied()
	cancel()
	waitWatchGoroutines(t)
	return applies
}

// waitFor 每 2ms 轮询一次 cond，2s 内不成立则终止测试。
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// watchGoroutineFrames 是 WatchDiscovery 内部协程出现在调用栈里的函数名片段。
// 匹配 startWatch 而非 startWatch.func，确保 go 语句刚排队尚未执行时也能被 created by 栈帧计入。
var watchGoroutineFrames = []string{"selector/kratos.(*discoveryWatch).", "selector/kratos.startWatch"}

// watchGoroutines 返回仍在运行的 WatchDiscovery 内部协程数，按调用栈里的函数名识别。
func watchGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			stack := buf[:n]
			count := 0
			for _, frame := range watchGoroutineFrames {
				count += bytes.Count(stack, []byte(frame))
			}
			return count
		}
		buf = make([]byte, 2*len(buf))
	}
}

// waitWatchGoroutines 等待 WatchDiscovery 的内部协程全部退出，2s 内没有退出则终止测试。
func waitWatchGoroutines(t *testing.T) {
	t.Helper()
	waitFor(t, "the WatchDiscovery goroutines to exit", func() bool { return watchGoroutines() == 0 })
}

// TestWatchDiscoveryRejectsInvalidArguments 验证非法入参、已取消的 ctx 与 discovery.Watch 报错
// 都立即返回错误，且前两种情况根本不会调用 d.Watch。
func TestWatchDiscoveryRejectsInvalidArguments(t *testing.T) {
	watcher := newScriptedWatcher()
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	canceled, cancelCanceled := context.WithCancel(context.Background())
	cancelCanceled()

	// d 与 target 用接口类型承接，nil 才是真正的 nil 接口而不是装在接口里的 nil 指针。
	invalid := []struct {
		name   string
		ctx    context.Context
		d      registry.Discovery
		target selector.Rebalancer
		want   error
	}{
		{"nil ctx", nil, &scriptedDiscovery{watcher: watcher}, target, nil},
		{"nil discovery", ctx, nil, target, nil},
		{"nil target", ctx, &scriptedDiscovery{watcher: watcher}, nil, nil},
		{"canceled ctx", canceled, &scriptedDiscovery{watcher: watcher}, target, context.Canceled},
	}
	for _, tc := range invalid {
		err := WatchDiscovery(tc.ctx, tc.d, "svc", tc.target)
		switch {
		case err == nil:
			t.Errorf("%s: want an error", tc.name)
		case tc.want != nil && !errors.Is(err, tc.want):
			t.Errorf("%s: error = %v, want it to wrap %v", tc.name, err, tc.want)
		}
		if discovery, ok := tc.d.(*scriptedDiscovery); ok && discovery.watchCount() != 0 {
			t.Errorf("%s: d.Watch must not be called", tc.name)
		}
	}

	watchErr := errors.New("dial etcd failed")
	failing := &scriptedDiscovery{watchErr: watchErr}
	if err := WatchDiscovery(ctx, failing, "svc", target); !errors.Is(err, watchErr) {
		t.Errorf("error = %v, want the discovery error %v", err, watchErr)
	}
	if failing.watchCount() != 1 || failing.watchedName() != "svc" || failing.watchedCtx() != ctx {
		t.Errorf("d.Watch was called %d time(s) with name %q, want once with %q and the caller's ctx",
			failing.watchCount(), failing.watchedName(), "svc")
	}
	if watcher.stopCount() != 0 {
		t.Errorf("Stop was called %d time(s) for a watcher that was never created", watcher.stopCount())
	}

	broken := &scriptedDiscovery{nilWatcher: true}
	if err := WatchDiscovery(ctx, broken, "svc", target); err == nil || !strings.Contains(err.Error(), "nil watcher") {
		t.Errorf("error = %v, want a complaint about the nil watcher", err)
	}
}

// TestWatchDiscoveryBlocksUntilFirstApply 验证默认的阻塞首轮就绪：WatchDiscovery 返回之前
// 首轮已经完成 Apply，返回之后 watcher 继续运行，ctx 结束时恰好停止一次。
func TestWatchDiscoveryBlocksUntilFirstApply(t *testing.T) {
	watcher := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")))
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := startWatching(ctx, watcher, target, quietLogger())
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	applies := target.applied()
	if len(applies) != 1 {
		t.Fatalf("got %d Apply calls when WatchDiscovery returned, want exactly 1", len(applies))
	}
	assertIDs(t, applies[0], "inst-a")
	if node := applies[0][0]; node.Address() != "https://a:8545" || node.ServiceName() != "helloworld" || node.Version() != "v1.0.0" {
		t.Errorf("first node = id %q address %q service %q version %q", node.ID(), node.Address(), node.ServiceName(), node.Version())
	}
	if watcher.stopCount() != 0 {
		t.Fatalf("Stop was called %d time(s) before ctx ended: the watcher must keep running", watcher.stopCount())
	}

	cancel()
	waitWatchGoroutines(t)
	if watcher.stopCount() != 1 {
		t.Fatalf("Stop was called %d time(s), want exactly 1", watcher.stopCount())
	}
	if got := len(target.applied()); got != 1 {
		t.Fatalf("got %d Apply calls after shutdown, want 1", got)
	}
}

// TestWatchDiscoveryFeedsDefaultSelector 验证阻塞模式下 SDK 构造完成即可选点，
// 不会撞上服务发现尚未就绪的冷启动错误。
func TestWatchDiscoveryFeedsDefaultSelector(t *testing.T) {
	// 组合路径与 Phase 1B 各 SDK 的用法一致：DefaultBuilder 接受 FromKratosBuilder 的返回值。
	sel := (&selector.DefaultBuilder{Balancer: FromKratosBuilder(p2c.NewBuilder())}).Build()
	watcher := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := WatchDiscovery(ctx, &scriptedDiscovery{watcher: watcher}, "svc", sel, WithLogger(quietLogger()))
	if err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	node, done, err := sel.Select(context.Background())
	if err != nil {
		t.Fatalf("Select right after WatchDiscovery: %v", err)
	}
	if node.ID() != "inst-a" || node.Address() != "https://a:8545" {
		t.Errorf("selected id=%q address=%q, want inst-a at https://a:8545", node.ID(), node.Address())
	}
	done(context.Background(), selector.DoneInfo{})
	cancel()
	waitWatchGoroutines(t)
}

// TestWatchDiscoverySkipsEmptyFirstSnapshots 验证默认拒绝空列表：前几轮空快照被忽略，
// 直到出现可用节点才返回。
func TestWatchDiscoverySkipsEmptyFirstSnapshots(t *testing.T) {
	watcher := newScriptedWatcher(snapshot(), snapshot(testInstance("inst-empty")))
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := startWatching(ctx, watcher, target, quietLogger())
	select {
	case err := <-done:
		t.Fatalf("WatchDiscovery returned %v before any usable snapshot", err)
	case <-time.After(50 * time.Millisecond):
	}
	if got := len(target.applied()); got != 0 {
		t.Fatalf("an empty snapshot was applied %d time(s)", got)
	}

	watcher.push(snapshot(testInstance("inst-a", "https://a:8545")))
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	applies := target.applied()
	if len(applies) != 1 {
		t.Fatalf("got %d Apply calls, want exactly 1: empty snapshots must be skipped", len(applies))
	}
	assertIDs(t, applies[0], "inst-a")
	cancel()
	waitWatchGoroutines(t)
}

// TestWatchDiscoveryAllowEmptyAppliesEmptyList 验证 WithAllowEmpty(true) 时空列表直接就绪并写回。
func TestWatchDiscoveryAllowEmptyAppliesEmptyList(t *testing.T) {
	applies := consumeSnapshot(t, nil, WithAllowEmpty(true))
	if len(applies) != 1 || len(applies[0]) != 0 {
		t.Fatalf("got %d Apply calls with sizes %v, want a single empty Apply", len(applies), batchSizes(applies))
	}
}

// batchSizes 返回每批节点的数量。
func batchSizes(batches [][]selector.Node) []int {
	sizes := make([]int, 0, len(batches))
	for _, batch := range batches {
		sizes = append(sizes, len(batch))
	}
	return sizes
}

// TestWatchDiscoveryCancelDuringFirstRound 验证首轮等待期间取消 ctx 会立即停止 watcher
// 并返回 ctx.Err()。
func TestWatchDiscoveryCancelDuringFirstRound(t *testing.T) {
	watcher := newScriptedWatcher()
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, watcher, target, quietLogger())
	waitFor(t, "the first Next to block", watcher.isWaiting)

	start := time.Now()
	cancel()
	if err := awaitResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("WatchDiscovery error = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancel took %v to return, want it to be immediate", elapsed)
	}
	if watcher.stopCount() != 1 {
		t.Fatalf("Stop was called %d time(s), want exactly 1", watcher.stopCount())
	}
	if got := len(target.applied()); got != 0 {
		t.Fatalf("Apply was called %d time(s) without any snapshot", got)
	}
	waitWatchGoroutines(t)
}

// TestWatchDiscoveryFirstRoundError 验证首轮 Next 报错时立刻停止 watcher 并返回该错误。
func TestWatchDiscoveryFirstRoundError(t *testing.T) {
	watchErr := errors.New("watch broke")
	watcher := newScriptedWatcher(failure(watchErr))
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, watcher, target, quietLogger())

	if err := awaitResult(t, done); !errors.Is(err, watchErr) {
		t.Fatalf("WatchDiscovery error = %v, want %v", err, watchErr)
	}
	if watcher.stopCount() != 1 {
		t.Fatalf("Stop was called %d time(s), want exactly 1", watcher.stopCount())
	}
	if got := len(target.applied()); got != 0 {
		t.Fatalf("Apply was called %d time(s) after a failed first round, want 0", got)
	}
	waitWatchGoroutines(t)
}

// TestWatchDiscoveryNonBlockReturnsImmediately 验证 WithBlock(false) 立即返回，
// 首轮快照在后台异步推进。
func TestWatchDiscoveryNonBlockReturnsImmediately(t *testing.T) {
	watcher := newScriptedWatcher()
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	start := time.Now()
	done := startWatching(ctx, watcher, target, quietLogger(), WithBlock(false))
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("WithBlock(false) took %v to return, want it to be immediate", elapsed)
	}
	if got := len(target.applied()); got != 0 {
		t.Fatalf("Apply was called %d time(s) without any snapshot", got)
	}

	watcher.push(snapshot(testInstance("inst-a", "https://a:8545")))
	applies := target.waitApplies(t, 1)
	assertIDs(t, applies[0], "inst-a")
	cancel()
	waitWatchGoroutines(t)
	if watcher.stopCount() != 1 {
		t.Fatalf("Stop was called %d time(s), want exactly 1", watcher.stopCount())
	}
}

// TestWatchDiscoveryAppliesBackgroundUpdates 验证首轮之后的实例变更继续写回，
// 瞬态空快照仍然被忽略。
func TestWatchDiscoveryAppliesBackgroundUpdates(t *testing.T) {
	watcher := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")))
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, watcher, target, quietLogger())
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}

	watcher.push(snapshot(testInstance("inst-a", "https://a:8545"), testInstance("inst-b", "https://b:8545")))
	assertIDs(t, target.waitApplies(t, 2)[1], "inst-a", "inst-b")

	watcher.push(snapshot(testInstance("inst-b", "https://b:8545")))
	assertIDs(t, target.waitApplies(t, 3)[2], "inst-b")

	watcher.push(snapshot())
	time.Sleep(20 * time.Millisecond)
	if got := len(target.applied()); got != 3 {
		t.Fatalf("got %d Apply calls, want 3: an empty snapshot must be skipped", got)
	}
	cancel()
	waitWatchGoroutines(t)
}

// TestWatchDiscoveryExpandsInstances 验证实例到节点的展开规则：endpoint 过滤、
// 单匹配透传实例 ID、多匹配追加短哈希后缀、实例 ID 缺失时的兜底派生。
func TestWatchDiscoveryExpandsInstances(t *testing.T) {
	//nolint:gosec // G101: 测试 fixture 凭据，非真实凭据，用来断言它不会泄露到 ID 与日志
	const secret = "https://alice:s3cret@a:8545/v1?apikey=KEY123"
	cases := []struct {
		name     string
		services []*registry.ServiceInstance
		opts     []DiscoveryOption
		wantIDs  []string
	}{
		{
			name:     "multi endpoint derives hash suffix",
			services: []*registry.ServiceInstance{testInstance("inst-a", "http://a:8545", "https://a:8546")},
			wantIDs:  []string{"inst-a#" + shortHash("http://a:8545"), "inst-a#" + shortHash("https://a:8546")},
		},
		{
			name:     "single match passes instance id through",
			services: []*registry.ServiceInstance{testInstance("inst-a", "grpc://a:9000", "http://a:8545")},
			opts:     []DiscoveryOption{WithSchemes("http", "https")},
			wantIDs:  []string{"inst-a"},
		},
		{
			name:     "schemes reject hostless grpc",
			services: []*registry.ServiceInstance{testInstance("inst-a", "grpc://", "grpc://a:9000", "http://a:8545")},
			opts:     []DiscoveryOption{WithSchemes("grpc", "grpcs")},
			wantIDs:  []string{"inst-a"},
		},
		{
			name:     "scheme match ignores case",
			services: []*registry.ServiceInstance{testInstance("inst-a", "HTTPS://b:443/x")},
			opts:     []DiscoveryOption{WithSchemes("https")},
			wantIDs:  []string{"inst-a"},
		},
		{
			name:     "no filter accepts every endpoint",
			services: []*registry.ServiceInstance{testInstance("inst-a", "grpc://", "http://a:8545", "  ")},
			wantIDs:  []string{"inst-a#" + shortHash("grpc://"), "inst-a#" + shortHash("http://a:8545")},
		},
		{
			name:     "blank schemes mean no filter",
			services: []*registry.ServiceInstance{testInstance("inst-a", "http://a:8545", "ws://a:8546")},
			opts:     []DiscoveryOption{WithSchemes("  ", "")},
			wantIDs:  []string{"inst-a#" + shortHash("http://a:8545"), "inst-a#" + shortHash("ws://a:8546")},
		},
		{
			name:     "later schemes replace earlier",
			services: []*registry.ServiceInstance{testInstance("inst-a", "http://a:8545", "ws://a:8546")},
			opts:     []DiscoveryOption{WithSchemes("http"), WithSchemes("WS")},
			wantIDs:  []string{"inst-a"},
		},
		{
			name:     "missing instance id derives host hash",
			services: []*registry.ServiceInstance{testInstance("", secret)},
			wantIDs:  []string{"a:8545#" + shortHash(secret)},
		},
		{
			name:     "nil instance and blank endpoint are skipped",
			services: []*registry.ServiceInstance{nil, testInstance("inst-a", "  ", "http://a:8545")},
			wantIDs:  []string{"inst-a"},
		},
		{
			name:     "instances keep registry order",
			services: []*registry.ServiceInstance{testInstance("inst-b", "http://b:1"), testInstance("inst-a", "http://a:1")},
			wantIDs:  []string{"inst-b", "inst-a"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capture := &logCapture{}
			opts := append(slices.Clone(tc.opts), WithLogger(capture.logger()))
			applies := consumeSnapshot(t, tc.services, opts...)
			if len(applies) != 1 {
				t.Fatalf("got %d Apply calls, want exactly 1", len(applies))
			}
			assertIDs(t, applies[0], tc.wantIDs...)
			for _, node := range applies[0] {
				if node.Scheme() != schemeOf(t, node.Address()) {
					t.Errorf("node %q has scheme %q, want %q", node.ID(), node.Scheme(), schemeOf(t, node.Address()))
				}
			}
			if logged := capture.String(); strings.Contains(logged, secret) || strings.Contains(logged, "s3cret") {
				t.Errorf("log leaks the endpoint:\n%s", logged)
			}
		})
	}
}

// schemeOf 解析 endpoint 的 scheme，解析失败时终止测试。
func schemeOf(t *testing.T, endpoint string) string {
	t.Helper()
	parsed, err := url.Parse(endpoint)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", endpoint, err)
	}
	return parsed.Scheme
}

// TestWatchDiscoveryRetriesAfterTransientError 验证后台 Next 的瞬态错误会记 ErrorContext 日志
// 并按 retryInterval 重试，而不是退出监听。
func TestWatchDiscoveryRetriesAfterTransientError(t *testing.T) {
	capture := &logCapture{}
	transient := errors.New("temporary failure")
	watcher := newScriptedWatcher(failure(transient))
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, watcher, target, capture.logger(), WithBlock(false), WithRetryInterval(10*time.Millisecond))
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}

	watcher.push(snapshot(testInstance("inst-a", "https://a:8545")))
	assertIDs(t, target.waitApplies(t, 1)[0], "inst-a")
	if watcher.callCount() < 2 {
		t.Fatalf("Next was called %d time(s), want a retry after the transient error", watcher.callCount())
	}
	logged := capture.String()
	for _, want := range []string{"level=ERROR", "temporary failure", "retrying"} {
		if !strings.Contains(logged, want) {
			t.Errorf("log is missing %q:\n%s", want, logged)
		}
	}
	cancel()
	waitWatchGoroutines(t)
}

// TestWatchDiscoveryRetryWaitIsCancelable 验证重试等待能被 ctx 立即打断，
// 不必等完整个 retryInterval。
func TestWatchDiscoveryRetryWaitIsCancelable(t *testing.T) {
	const interval = 5 * time.Second
	watcher := newScriptedWatcher(failure(errors.New("temporary failure")))
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, watcher, target, quietLogger(), WithBlock(false), WithRetryInterval(interval))
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	waitFor(t, "the transient error to be consumed", func() bool { return watcher.deliveredCount() == 1 })

	start := time.Now()
	cancel()
	waitWatchGoroutines(t)
	if elapsed := time.Since(start); elapsed >= interval/5 {
		t.Fatalf("cancel took %v to interrupt the retry wait, want far less than %v", elapsed, interval)
	}
	if watcher.callCount() != 1 {
		t.Fatalf("Next was called %d time(s), want no retry after cancel", watcher.callCount())
	}
	if watcher.stopCount() != 1 {
		t.Fatalf("Stop was called %d time(s), want exactly 1", watcher.stopCount())
	}
}

// TestWatchDiscoveryStopsWhenWatcherSpinsAfterStop 验证两个循环都在每轮开头检查 ctx：Stop 之后
// Next 仍持续返回空快照、既不报错也不阻塞的异常 watcher，不会让首轮等待或后台循环死循环，
// 也不会让空列表在 ctx 结束后继续写回。
func TestWatchDiscoveryStopsWhenWatcherSpinsAfterStop(t *testing.T) {
	cases := []struct {
		name string
		opts []DiscoveryOption
		// want 是 WatchDiscovery 的预期返回：阻塞模式等不到有效快照，随 ctx 返回 Canceled。
		want error
		// allowEmpty 为 true 时空快照照常写回，否则被跳过、一次 Apply 都不该有。
		allowEmpty bool
	}{
		{name: "first round keeps skipping empty snapshots", want: context.Canceled},
		{name: "background loop keeps skipping empty snapshots", opts: []DiscoveryOption{WithBlock(false)}},
		{
			name:       "background loop keeps applying empty snapshots",
			opts:       []DiscoveryOption{WithBlock(false), WithAllowEmpty(true)},
			allowEmpty: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			watcher := &spinningWatcher{}
			target := newApplyRecorder()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startWatching(ctx, watcher, target, quietLogger(), tc.opts...)

			waitFor(t, "the watch loop to spin on empty snapshots", func() bool { return watcher.callCount() >= 3 })
			cancel()
			if err := awaitResult(t, done); !errors.Is(err, tc.want) || (err == nil) != (tc.want == nil) {
				t.Fatalf("WatchDiscovery error = %v, want %v", err, tc.want)
			}
			// cancel 返回之后 ctx.Err() 恒为非 nil：循环最多再做完手头这一轮的 1 次 Next 就该退出，
			// 之后不会再有 Apply。
			settled := watcher.callCount()
			waitWatchGoroutines(t)
			if got := watcher.callCount(); got > settled+1 {
				t.Fatalf("Next was called %d more time(s) after cancel, want at most 1", got-settled)
			}
			if watcher.stopCount() != 1 {
				t.Fatalf("Stop was called %d time(s), want exactly 1", watcher.stopCount())
			}
			if got := len(target.applied()); tc.allowEmpty && got == 0 || !tc.allowEmpty && got != 0 {
				t.Fatalf("got %d Apply calls with allowEmpty=%t", got, tc.allowEmpty)
			}
		})
	}
}

// TestDiscoveryWatchLoopsExitOnEndedCtx 验证两个循环在每轮开头就检查 ctx：ctx 已经结束时直接
// 退出，一次 Next 都不调用，即便 watcher 会不停返回空快照。
func TestDiscoveryWatchLoopsExitOnEndedCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	opts := newDiscoveryOptions([]DiscoveryOption{WithLogger(quietLogger()), WithAllowEmpty(true)})

	waiting := &spinningWatcher{}
	first := &discoveryWatch{
		ctx:         ctx,
		serviceName: "svc",
		target:      newApplyRecorder(),
		opts:        opts,
		handle:      &watcherHandle{watcher: waiting},
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.awaitFirstSnapshot() }()
	select {
	case err := <-firstDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("awaitFirstSnapshot() = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("awaitFirstSnapshot did not return within 2s of the ctx ending")
	}
	if got := waiting.callCount(); got != 0 {
		t.Fatalf("Next was called %d time(s) on an ended ctx, want 0", got)
	}

	looping := &spinningWatcher{}
	target := newApplyRecorder()
	background := &discoveryWatch{
		ctx:         ctx,
		serviceName: "svc",
		target:      target,
		opts:        opts,
		handle:      &watcherHandle{watcher: looping},
		loopDone:    make(chan struct{}),
	}
	go background.run()
	select {
	case <-background.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("run did not return within 2s of the ctx ending")
	}
	// run 先关闭 loopDone 再停止 watcher：等它的延迟清理跑完再数 Stop。
	waitWatchGoroutines(t)
	if got := looping.callCount(); got != 0 {
		t.Fatalf("Next was called %d time(s) on an ended ctx, want 0", got)
	}
	if looping.stopCount() != 1 {
		t.Fatalf("Stop was called %d time(s), want exactly 1", looping.stopCount())
	}
	if got := len(target.applied()); got != 0 {
		t.Fatalf("Apply was called %d time(s) on an ended ctx, want 0", got)
	}
}

// TestWatchDiscoveryLogsSkippedEmptyUpdate 验证跳过空列表时记一条 Warn，
// WithAllowEmpty(true) 时照常写回且不告警。
func TestWatchDiscoveryLogsSkippedEmptyUpdate(t *testing.T) {
	capture := &logCapture{}
	watcher := newScriptedWatcher(snapshot())
	target := newApplyRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startWatching(ctx, watcher, target, capture.logger(), WithBlock(false))
	if err := awaitResult(t, done); err != nil {
		t.Fatalf("WatchDiscovery: %v", err)
	}
	waitFor(t, "the empty snapshot to be consumed", func() bool { return watcher.deliveredCount() == 1 })
	// 快照被取走不等于已经处理：等后台循环回到 Next 再次阻塞，跳过与告警才都已发生。
	waitFor(t, "the watch loop to come back around", watcher.isWaiting)
	if got := len(target.applied()); got != 0 {
		t.Fatalf("got %d Apply calls for an empty snapshot, want 0", got)
	}
	logged := capture.String()
	for _, want := range []string{"level=WARN", "update skipped", "service=svc"} {
		if !strings.Contains(logged, want) {
			t.Errorf("log is missing %q:\n%s", want, logged)
		}
	}
	cancel()
	waitWatchGoroutines(t)

	capture = &logCapture{}
	if applies := consumeSnapshot(t, nil, WithAllowEmpty(true), WithLogger(capture.logger())); len(applies) != 1 || len(applies[0]) != 0 {
		t.Fatalf("got applies %v, want a single empty Apply", batchSizes(applies))
	}
	if logged := capture.String(); logged != "" {
		t.Errorf("nothing should be logged when empty lists are allowed, got:\n%s", logged)
	}
}

// TestWatchDiscoveryConcurrentSnapshotsAndCancel 让多个协程并发推送快照与错误，
// 同时取消 ctx；由 -race 检出数据竞争，并确认没有协程残留。
func TestWatchDiscoveryConcurrentSnapshotsAndCancel(t *testing.T) {
	for range 6 {
		watcher := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")))
		target := newApplyRecorder()
		ctx, cancel := context.WithCancel(context.Background())
		opts := []DiscoveryOption{WithLogger(quietLogger()), WithRetryInterval(time.Millisecond)}
		if err := WatchDiscovery(ctx, &scriptedDiscovery{watcher: watcher}, "svc", target, opts...); err != nil {
			t.Fatalf("WatchDiscovery: %v", err)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := range 50 {
					watcher.push(snapshot(testInstance("inst-a", "https://a:8545"), testInstance("inst-b", "https://b:8545")))
					if k%10 == 0 {
						watcher.push(failure(errors.New("transient failure")))
					}
				}
			}()
		}
		wg.Wait()
		cancel()
	}
	waitWatchGoroutines(t)
}
