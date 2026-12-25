package kratos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/go-kratos/kratos/v3/registry"
)

// 本文件验证 WatchDiscovery 的自愈重建：调用方 ctx 仍然存活而 watcher 自身失效时，后台循环停止旧
// watcher 并重新调用 discovery.Watch，而不是把节点快照永久冻结在最后一份上。

// watchResult 是 queuedDiscovery 一次 Watch 的脚本化结果：watcher 非 nil 时返回它，否则返回 err；
// 两者都为 nil 时返回 (nil, nil)，模拟不守约定的 discovery。gate 非 nil 时 Watch 一直阻塞到它关闭，
// 并且无视 ctx 结束照样返回脚本结果，模拟「建连完成与 ctx 结束并发」且不响应取消的 discovery。
type watchResult struct {
	watcher registry.Watcher
	err     error
	gate    chan struct{}
}

// errWatchScriptExhausted 是 queuedDiscovery 的脚本用尽后的 Watch 错误。
var errWatchScriptExhausted = errors.New("watch script exhausted")

// queuedDiscovery 按脚本依次应答 Watch，记录每次 Watch 收到的 ctx 与服务名，并在每次 Watch 被调用时
// 向 called 发出信号。它是并发安全的。
type queuedDiscovery struct {
	mu      sync.Mutex
	results []watchResult
	ctxs    []context.Context
	names   []string
	called  chan struct{}
}

func newQueuedDiscovery(results ...watchResult) *queuedDiscovery {
	return &queuedDiscovery{results: results, called: make(chan struct{}, 1)}
}

// GetService 本测试组不用，返回空列表。
func (*queuedDiscovery) GetService(context.Context, string) ([]*registry.ServiceInstance, error) {
	return []*registry.ServiceInstance{}, nil
}

// Watch 取出脚本中的下一项返回；脚本用尽后返回 errWatchScriptExhausted。
func (d *queuedDiscovery) Watch(ctx context.Context, serviceName string) (registry.Watcher, error) {
	d.mu.Lock()
	result := watchResult{err: errWatchScriptExhausted}
	if len(d.results) > 0 {
		result, d.results = d.results[0], d.results[1:]
	}
	d.ctxs = append(d.ctxs, ctx)
	d.names = append(d.names, serviceName)
	d.mu.Unlock()
	select {
	case d.called <- struct{}{}:
	default:
	}
	if result.gate != nil {
		<-result.gate
	}
	return result.watcher, result.err
}

// watchCount 返回 Watch 被调用的次数。
func (d *queuedDiscovery) watchCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.ctxs)
}

// awaitWatches 等到 Watch 至少被调用 n 次，2s 内没有则终止测试。
func (d *queuedDiscovery) awaitWatches(t *testing.T, n int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("Watch call #%d", n), func() bool { return d.watchCount() >= n })
}

// recorded 返回每次 Watch 收到的 ctx 与服务名。
func (d *queuedDiscovery) recorded() ([]context.Context, []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]context.Context(nil), d.ctxs...), append([]string(nil), d.names...)
}

// countedWatcher 是能报告 Next 与 Stop 次数的 watcher，scriptedWatcher 与 dyingWatcher 都满足它。
type countedWatcher interface {
	registry.Watcher
	callCount() int
	stopCount() int
}

// dyingWatcher 模拟「建连成功却立刻失效」的 watcher：每次 Next 立即返回取消类错误。它是并发安全的。
type dyingWatcher struct {
	mu        sync.Mutex
	nextCalls int
	stops     int
}

// Next 立即返回 context.Canceled。
func (w *dyingWatcher) Next() ([]*registry.ServiceInstance, error) {
	w.mu.Lock()
	w.nextCalls++
	w.mu.Unlock()
	return nil, context.Canceled
}

// Stop 记录调用次数。
func (w *dyingWatcher) Stop() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stops++
	return nil
}

// callCount 返回 Next 被调用的次数。
func (w *dyingWatcher) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextCalls
}

// stopCount 返回 Stop 被调用的次数。
func (w *dyingWatcher) stopCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stops
}

// endlessDiscovery 第一次 Watch 返回 first，之后每次都返回一个新的 dyingWatcher，并记录全部创建出来的
// watcher。它是并发安全的。
type endlessDiscovery struct {
	first countedWatcher

	mu      sync.Mutex
	created []countedWatcher
	watches int
}

func newEndlessDiscovery(first countedWatcher) *endlessDiscovery {
	return &endlessDiscovery{first: first}
}

// GetService 本测试组不用，返回空列表。
func (*endlessDiscovery) GetService(context.Context, string) ([]*registry.ServiceInstance, error) {
	return []*registry.ServiceInstance{}, nil
}

// Watch 第一次返回 first，之后每次返回并记录一个新的 dyingWatcher。
func (d *endlessDiscovery) Watch(context.Context, string) (registry.Watcher, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.watches++
	if d.watches == 1 {
		return d.first, nil
	}
	watcher := &dyingWatcher{}
	d.created = append(d.created, watcher)
	return watcher, nil
}

// createdWatchers 返回第一次之后创建出来的全部 watcher。
func (d *endlessDiscovery) createdWatchers() []countedWatcher {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]countedWatcher(nil), d.created...)
}

// watchCount 返回 Watch 被调用的次数。
func (d *endlessDiscovery) watchCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.watches
}

// startWatchingOn 在后台协程里用 discovery 与日志器 logger 调用 WatchDiscovery，返回它的结果通道。
func startWatchingOn(ctx context.Context, discovery registry.Discovery, target selector.Rebalancer, logger *slog.Logger, opts ...DiscoveryOption) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- WatchDiscovery(ctx, discovery, "svc", target, append(opts, WithLogger(logger))...)
	}()
	return done
}

// startRebuilding 启动一段监听并等首轮快照就绪：首个 watcher 先交付 inst-a，随后返回取消类错误。
func startRebuilding(t *testing.T, discovery registry.Discovery, target *applyRecorder, logger *slog.Logger, opts ...DiscoveryOption) (<-chan error, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := startWatchingOn(ctx, discovery, target, logger, opts...)
	if err := awaitResult(t, done); err != nil {
		cancel()
		t.Fatalf("WatchDiscovery: %v", err)
	}
	assertIDs(t, target.waitApplies(t, 1)[0], "inst-a")
	return done, cancel
}

// TestNextBackoff 验证重建退避的序列：首次不等待，之后从 retryInterval 起步逐次翻倍，上限是
// maxRebuildBackoff 与 retryInterval 中的较大者。
func TestNextBackoff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval time.Duration
		want     []time.Duration
	}{
		{
			name:     "capped at 30s",
			interval: time.Second,
			want:     []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second},
		},
		{
			name:     "a larger retry interval is the cap",
			interval: time.Minute,
			want:     []time.Duration{0, time.Minute, time.Minute, time.Minute},
		},
		{
			name:     "sub-millisecond intervals keep doubling",
			interval: 300 * time.Microsecond,
			want:     []time.Duration{0, 300 * time.Microsecond, 600 * time.Microsecond, 1200 * time.Microsecond},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backoff := time.Duration(0)
			for i, want := range tc.want {
				if backoff != want {
					t.Fatalf("wait before rebuild attempt %d = %s, want %s", i+1, backoff, want)
				}
				backoff = nextBackoff(backoff, tc.interval)
			}
		})
	}
}

// TestWatchDiscoveryRebuildsWhenWatcherEndsWhileCtxAlive 验证调用方 ctx 仍然存活而 watcher 自行返回
// 取消类错误时监听不再退出：旧 watcher 恰好被停止一次，discovery.Watch 以调用方的 ctx 与服务名重新
// 建立监听，新 watcher 的快照继续 Apply；重建日志只带 service 与 err，不泄露 endpoint。
func TestWatchDiscoveryRebuildsWhenWatcherEndsWhileCtxAlive(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			//nolint:gosec // G101: 测试 fixture 凭据，非真实凭据，用来断言重建日志不会泄露 endpoint
			const secret = "https://alice:s3cret@a:8545/v1?apikey=KEY123"
			first := newScriptedWatcher(snapshot(testInstance("inst-a", secret)), failure(tc.err))
			second := newScriptedWatcher()
			discovery := newQueuedDiscovery(watchResult{watcher: first}, watchResult{watcher: second})
			target := newApplyRecorder()
			capture := &logCapture{}

			_, cancel := startRebuilding(t, discovery, target, capture.logger())
			defer cancel()
			discovery.awaitWatches(t, 2)
			// 重建先停止旧 watcher 再调用 Watch：第二次 Watch 已经发生时旧 watcher 必然已停止。
			if got := first.stopCount(); got != 1 {
				t.Fatalf("the ended watcher was stopped %d time(s), want exactly 1", got)
			}
			ctxs, names := discovery.recorded()
			if len(ctxs) != 2 || ctxs[0] != ctxs[1] || ctxs[1].Err() != nil || names[0] != "svc" || names[1] != "svc" {
				t.Fatalf("rebuild Watch was called with ctx %v and names %v, want the live caller ctx and svc twice", ctxs, names)
			}

			// 新 watcher 的快照照常 Apply，节点快照没有冻结在最后一份上。
			second.push(snapshot(testInstance("inst-b", "https://b:8545")))
			assertIDs(t, target.waitApplies(t, 2)[1], "inst-b")
			logged := capture.String()
			for _, want := range []string{"level=WARN", "stopped by watcher", "rebuilding", "service=svc", tc.err.Error()} {
				if !strings.Contains(logged, want) {
					t.Errorf("log is missing %q:\n%s", want, logged)
				}
			}
			if strings.Contains(logged, secret) || strings.Contains(logged, "s3cret") || strings.Contains(logged, "KEY123") {
				t.Errorf("rebuild log leaks the endpoint:\n%s", logged)
			}

			cancel()
			waitWatchGoroutines(t)
			if first.stopCount() != 1 || second.stopCount() != 1 {
				t.Fatalf("Stop calls = %d for the ended watcher and %d for the rebuilt watcher, want exactly 1 each",
					first.stopCount(), second.stopCount())
			}
			if got := len(target.applied()); got != 2 {
				t.Fatalf("got %d Apply calls after shutdown, want 2", got)
			}
		})
	}
}

// TestWatchDiscoveryRebuildsAfterConsecutiveNextFailures 验证普通错误的处理：先按 retryInterval 重试
// 同一个 watcher，不足 3 次不重建；成功的快照会把连续失败计数清零；连续第 3 次失败才停止旧 watcher
// 并重建。
func TestWatchDiscoveryRebuildsAfterConsecutiveNextFailures(t *testing.T) {
	first := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")))
	second := newScriptedWatcher()
	third := newScriptedWatcher()
	discovery := newQueuedDiscovery(watchResult{watcher: first}, watchResult{watcher: second}, watchResult{watcher: third})
	target := newApplyRecorder()
	capture := &logCapture{}

	_, cancel := startRebuilding(t, discovery, target, capture.logger(), WithRetryInterval(time.Millisecond))
	defer cancel()

	// pushFailure 在监听循环回到 Next 之后交出一个普通错误，等它被取走且循环再次回到同一个 watcher 的
	// Next 才返回；此后可以断言这段时间里有没有发生重建。
	pushFailure := func(watcher *scriptedWatcher) {
		t.Helper()
		waitFor(t, "the watch loop to come back around", watcher.isWaiting)
		before := watcher.deliveredCount()
		watcher.push(failure(errors.New("temporary failure")))
		waitFor(t, "the failure to be consumed", func() bool { return watcher.deliveredCount() == before+1 })
		waitFor(t, "the watch loop to retry the same watcher", watcher.isWaiting)
	}
	// 前两次失败都只是重试同一个 watcher。
	for i := 1; i <= 2; i++ {
		pushFailure(first)
		if got := discovery.watchCount(); got != 1 {
			t.Fatalf("Watch was called %d time(s) after %d consecutive failures, want the watcher retried instead", got, i)
		}
	}
	logged := capture.String()
	for _, want := range []string{"level=ERROR", "temporary failure", "retrying", "failures=2"} {
		if !strings.Contains(logged, want) {
			t.Errorf("retry log is missing %q:\n%s", want, logged)
		}
	}

	// 成功的快照清零连续失败计数：之后再失败两次仍然不重建。
	first.push(snapshot(testInstance("inst-a", "https://a:8545"), testInstance("inst-b", "https://b:8545")))
	assertIDs(t, target.waitApplies(t, 2)[1], "inst-a", "inst-b")
	for i := 3; i <= 4; i++ {
		pushFailure(first)
	}
	if got := discovery.watchCount(); got != 1 {
		t.Fatalf("Watch was called %d time(s) after a snapshot reset the counter, want still 1", got)
	}

	// 连续第 3 次失败：停止旧 watcher 并重建。
	waitFor(t, "the watch loop to come back around", first.isWaiting)
	before := first.deliveredCount()
	first.push(failure(errors.New("registry is broken")))
	waitFor(t, "the third consecutive failure to be consumed", func() bool { return first.deliveredCount() == before+1 })
	discovery.awaitWatches(t, 2)
	if got := first.stopCount(); got != 1 {
		t.Fatalf("the failing watcher was stopped %d time(s), want exactly 1", got)
	}
	logged = capture.String()
	for _, want := range []string{"level=WARN", "kept failing", "rebuilding", "failures=3", "registry is broken"} {
		if !strings.Contains(logged, want) {
			t.Errorf("rebuild log is missing %q:\n%s", want, logged)
		}
	}
	second.push(snapshot(testInstance("inst-c", "https://c:8545")))
	assertIDs(t, target.waitApplies(t, 3)[2], "inst-c")

	cancel()
	waitWatchGoroutines(t)
	if first.stopCount() != 1 || second.stopCount() != 1 {
		t.Fatalf("Stop calls = %d for the old watcher and %d for the rebuilt watcher, want exactly 1 each",
			first.stopCount(), second.stopCount())
	}
	// 第三个 watcher 从未被创建：脚本里排在它之前的结果已经足够恢复。
	if got := discovery.watchCount(); got != 2 {
		t.Fatalf("Watch was called %d time(s), want exactly 2: one rebuild", got)
	}
}

// TestWatchDiscoveryRebuildRetriesWhenWatchFails 验证重建时 d.Watch 报错或返回 nil watcher 都只记
// 日志并按退避继续重试，直到成功；恢复后新 watcher 的快照照常 Apply。
func TestWatchDiscoveryRebuildRetriesWhenWatchFails(t *testing.T) {
	errDial := errors.New("dial etcd failed")
	first := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")), failure(context.Canceled))
	second := newScriptedWatcher()
	discovery := newQueuedDiscovery(
		watchResult{watcher: first},
		watchResult{err: errDial},
		watchResult{},
		watchResult{watcher: second},
	)
	target := newApplyRecorder()
	capture := &logCapture{}

	_, cancel := startRebuilding(t, discovery, target, capture.logger(), WithRetryInterval(5*time.Millisecond))
	defer cancel()

	// 首次重建立即尝试，之后 5ms、10ms 的退避：三次失败之后第四次 Watch 成功。
	discovery.awaitWatches(t, 4)
	second.push(snapshot(testInstance("inst-b", "https://b:8545")))
	assertIDs(t, target.waitApplies(t, 2)[1], "inst-b")
	logged := capture.String()
	// 前两次重建失败各记一条日志（带尝试序号与下一次等待），第三次成功不留失败日志。
	for _, want := range []string{
		"level=ERROR", "rebuild failed", errDial.Error(), errNilRebuiltWatcher.Error(),
		"attempt=1", "attempt=2", "backoff=5ms", "backoff=10ms",
	} {
		if !strings.Contains(logged, want) {
			t.Errorf("rebuild failure log is missing %q:\n%s", want, logged)
		}
	}
	if strings.Contains(logged, "attempt=3") {
		t.Errorf("the successful rebuild attempt must not be logged as a failure:\n%s", logged)
	}

	cancel()
	waitWatchGoroutines(t)
	if first.stopCount() != 1 || second.stopCount() != 1 {
		t.Fatalf("Stop calls = %d for the ended watcher and %d for the rebuilt watcher, want exactly 1 each",
			first.stopCount(), second.stopCount())
	}
}

// TestWatchDiscoveryRebuildWaitIsCancelable 验证重建退避的等待能被 ctx 立即打断，不必等完整个间隔，
// 打断后不再重试。
func TestWatchDiscoveryRebuildWaitIsCancelable(t *testing.T) {
	const interval = 5 * time.Second
	first := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")), failure(context.Canceled))
	discovery := newQueuedDiscovery(watchResult{watcher: first}, watchResult{err: errors.New("dial etcd failed")})
	target := newApplyRecorder()

	_, cancel := startRebuilding(t, discovery, target, quietLogger(), WithRetryInterval(interval))
	// 首次重建立即尝试并失败，随后进入 interval 的退避。
	discovery.awaitWatches(t, 2)

	start := time.Now()
	cancel()
	waitWatchGoroutines(t)
	if elapsed := time.Since(start); elapsed >= interval/5 {
		t.Fatalf("cancel took %v to interrupt the rebuild backoff, want far less than %v", elapsed, interval)
	}
	if got := discovery.watchCount(); got != 2 {
		t.Fatalf("Watch was called %d time(s), want no rebuild attempt after cancel", got)
	}
	if got := first.stopCount(); got != 1 {
		t.Fatalf("Stop was called %d time(s) for the ended watcher, want exactly 1", got)
	}
}

// TestWatchDiscoveryRebuildBacksOffWithoutSnapshot 验证退避只在新 watcher 成功交付一次快照后归零：
// d.Watch 每次都成功、新 watcher 却立刻失效时，重建之间的等待仍然逐次翻倍，不会紧循环地反复建连。
func TestWatchDiscoveryRebuildBacksOffWithoutSnapshot(t *testing.T) {
	const interval = 20 * time.Millisecond
	first := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")), failure(context.Canceled))
	discovery := newEndlessDiscovery(first)
	target := newApplyRecorder()

	_, cancel := startRebuilding(t, discovery, target, quietLogger(), WithRetryInterval(interval))
	defer cancel()
	// 等待序列是 0 / 20 / 40 / 80 / 160ms：250ms 内至多完成 5 次重建，不退避时会是成百上千次。
	time.Sleep(250 * time.Millisecond)
	cancel()
	waitWatchGoroutines(t)

	if got := discovery.watchCount(); got < 3 || got > 7 {
		t.Fatalf("Watch was called %d time(s) in 250ms, want the bounded backoff sequence (about 5)", got)
	}
	for i, watcher := range discovery.createdWatchers() {
		if got := watcher.stopCount(); got != 1 {
			t.Fatalf("rebuilt watcher %d was stopped %d time(s), want exactly 1", i, got)
		}
	}
	if got := first.stopCount(); got != 1 {
		t.Fatalf("the ended watcher was stopped %d time(s), want exactly 1", got)
	}
	if got := len(target.applied()); got != 1 {
		t.Fatalf("got %d Apply calls, want only the first snapshot: dying watchers deliver nothing", got)
	}
}

// TestWatchDiscoveryRebuildStopsWatcherReturnedAfterCancel 验证 ctx 结束与重建中的 d.Watch 并发：
// Watch 在 ctx 结束之后才返回新 watcher 时，新 watcher 被立即停止、一次 Next 都不调用，也不残留协程。
// 多跑几轮让调度覆盖「ctx 监听协程先停掉旧 watcher」与「新 watcher 先装入」两种先后顺序。
func TestWatchDiscoveryRebuildStopsWatcherReturnedAfterCancel(t *testing.T) {
	for round := range 30 {
		first := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")), failure(context.Canceled))
		second := newScriptedWatcher()
		gate := make(chan struct{})
		discovery := newQueuedDiscovery(watchResult{watcher: first}, watchResult{watcher: second, gate: gate})
		target := newApplyRecorder()

		_, cancel := startRebuilding(t, discovery, target, quietLogger())
		// 重建的 Watch 已经发出，正阻塞在 gate 上。
		discovery.awaitWatches(t, 2)
		cancel()
		if round%2 == 0 {
			// 让 ctx 监听协程先停下来：它停掉的是已经停止的旧 watcher，新 watcher 只能靠重建路径自己收尾。
			time.Sleep(time.Millisecond)
		}
		close(gate)
		waitWatchGoroutines(t)

		if got := second.stopCount(); got != 1 {
			t.Fatalf("round %d: the watcher returned after cancel was stopped %d time(s), want exactly 1", round, got)
		}
		if got := second.callCount(); got != 0 {
			t.Fatalf("round %d: Next was called %d time(s) on a watcher created after cancel, want 0", round, got)
		}
		if got := first.stopCount(); got != 1 {
			t.Fatalf("round %d: the ended watcher was stopped %d time(s), want exactly 1", round, got)
		}
		if got := len(target.applied()); got != 1 {
			t.Fatalf("round %d: got %d Apply calls, want only the first snapshot", round, got)
		}
	}
}

// TestWatchDiscoveryRebuildConcurrentWithCancel 让 watcher 失效与 ctx 取消在随机时刻并发触发：由 -race
// 检出数据竞争，并确认每个创建出来的 watcher 的 Stop 恰好调用一次、没有协程残留。
func TestWatchDiscoveryRebuildConcurrentWithCancel(t *testing.T) {
	for round := range 40 {
		first := newScriptedWatcher(snapshot(testInstance("inst-a", "https://a:8545")))
		discovery := newEndlessDiscovery(first)
		target := newApplyRecorder()

		_, cancel := startRebuilding(t, discovery, target, quietLogger(), WithRetryInterval(time.Millisecond))
		// 首个 watcher 在随机延迟后失效，触发持续重建；ctx 在另一个随机时刻取消，覆盖重建的各个窗口：
		// 退避等待中、d.Watch 进行中、新 watcher 刚装入。
		end := make(chan struct{})
		go func() {
			defer close(end)
			time.Sleep(time.Duration(round%5) * time.Millisecond)
			first.push(failure(context.Canceled))
		}()
		time.Sleep(time.Duration(round%7) * time.Millisecond)
		cancel()
		<-end
		waitWatchGoroutines(t)

		watchers := append([]countedWatcher{first}, discovery.createdWatchers()...)
		for i, watcher := range watchers {
			if got := watcher.stopCount(); got != 1 {
				t.Fatalf("round %d: watcher %d was stopped %d time(s) after %d Next call(s), want exactly 1",
					round, i, got, watcher.callCount())
			}
		}
		if got := len(target.applied()); got != 1 {
			t.Fatalf("round %d: got %d Apply calls, want only the first snapshot", round, got)
		}
	}
}
