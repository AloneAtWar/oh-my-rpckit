package stream

import (
	"context"
	"errors"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync/atomic"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

const (
	// DefaultMinBackoff 是重连指数退避的默认初始间隔。
	DefaultMinBackoff = 250 * time.Millisecond
	// DefaultMaxBackoff 是重连指数退避的默认上限。
	DefaultMaxBackoff = 10 * time.Second
	// DefaultStableAfter 是判定流已稳定运行的默认最短存活时长：稳定后断流会清空排除集并重置退避。
	DefaultStableAfter = 30 * time.Second
	// DefaultJitter 是退避抖动的默认对称比例（0.2 表示随机落在 [0.8x, 1.2x]）。
	DefaultJitter = 0.2
)

// Reconnector 封装面向节点池的长连接重连、节点排除集与拓扑 Drain 切换状态机。
//
// 契约要点：
//   - Reconnector 本身无运行期可变状态、零后台协程、没有 Close，可被多条流（如多订阅通道）并发调用 Run；
//   - 每次 Open 自动在 ctx 上预注入新鲜的 *selector.Peer 并经 selector.WithExclude 透传本轮排除集；
//   - 只有 Peer 中写回的节点非空且 Node.ID() != DirectNodeID 时才按「节点池模式」参与排除与 Drain 监听，
//     直连模式或未写回 Peer 的订阅器保持直连语义（拒绝类错误直接停止，不启用 Drain 监听）；
//   - 命中节点被 DrainWatcher 确认下线（含可选 DrainGrace 抖动二次确认）时优雅关闭当前流并立即换点，
//     不回调 OnError、不排除节点、不叠加退避；摘除前已稳定运行的流顺带清空排除集并重置退避；
//   - 选点返回 selector.ReasonAllExcluded 时清空排除集从头再来（若全部被排除节点均为节点拒绝，则以
//     ErrAllNodesRejected 停止）；返回 selector.ReasonRateLimited 时至少等待 RetryAfter；
//   - ctx 正常取消时 Run 返回 nil；遇到 FailureFatal、直连 FailureRejected 或全部节点拒绝时返回
//     非 nil 终态错误，方便外层（如多流客户端）联动停摆。
type Reconnector[S io.Closer] interface {
	// Run 运行单条流的建流—消费—重连主循环，直至 ctx 结束或遇到不可恢复的失败。
	Run(ctx context.Context, handler ReconnectHandler[S]) error
}

// ReconnectConfig 配置 Reconnector 的退避、稳定阈值、Drain 切换与失败分类策略。
// MinBackoff <= 0 时取 DefaultMinBackoff，MaxBackoff < MinBackoff 时夹紧为 MinBackoff；
// StableAfter、DrainGrace 为负或 Jitter 不在 [0, 1] 时构造期报错。需要推荐默认值时请从
// DefaultReconnectConfig() 起步。
type ReconnectConfig struct {
	// MinBackoff 是指数退避初始时长；小于等于 0 时取 DefaultMinBackoff。
	MinBackoff time.Duration
	// MaxBackoff 是指数退避上限；小于 MinBackoff 时取 MinBackoff。
	MaxBackoff time.Duration
	// StableAfter 是流收到至少一条数据后被视为「稳定」的最短存活时长；0 表示只要收到数据即视为稳定，
	// 负值是构造期配置错误。
	StableAfter time.Duration
	// Jitter 是退避时长的对称抖动比例，合法范围为 [0, 1]；0 表示不抖动。
	Jitter float64
	// DrainWatcher 可选的拓扑下线通知器（通常为 *selector.DrainNotifier）；为 nil 时不监听拓扑摘除。
	DrainWatcher selector.DrainWatcher
	// DrainGrace 是收到下线通知后的二次确认等待窗口，默认 0（收到即换点）；大于 0 时等待该时长后经
	// DrainWatcher.IsActive 复查以过滤瞬时拓扑抖动，负值是构造期配置错误。
	DrainGrace time.Duration
	// Classifier 把建流或消费错误分类为 FailureRetryable / FailureFatal / FailureRejected；
	// 为 nil 时默认全部按 FailureRetryable 处理。
	Classifier FailureClassifier
	// Clock 可选时钟源，便于确定性测试；为 nil 时使用 time.Now。
	Clock func() time.Time
	// Sleep 可选退避/宽限期等待函数，返回 false 表示等待被 ctx 打断；为 nil 时使用 time.NewTimer。
	Sleep func(ctx context.Context, d time.Duration) bool
}

// ReconnectHooks 是重连循环的可选观测回调。
type ReconnectHooks struct {
	// OnError 在记录到真实建流或断流失败时调用（已过滤 nil、context.Canceled 与 ErrClosed，且不因
	// 拓扑 Drain 切换触发），便于外层保存最近错误并按业务字段打日志。
	OnError func(ctx context.Context, err error)
	// OnDrained 在命中节点因拓扑摘除而平滑换点时调用，nodeID 是被摘除的节点标识。
	OnDrained func(ctx context.Context, nodeID string)
}

// ReconnectHandler 提供单条流接入 Reconnector 所需的业务回调。
type ReconnectHandler[S io.Closer] struct {
	// BeforeOpen 可选前置钩子：每次尝试 Open 之前调用（例如等待下游缓存容量）；返回非 nil 错误时
	// 终止 Run 循环。
	BeforeOpen func(ctx context.Context) error
	// Open 必填：在已注入 Peer 与排除集的 ctx 上建立一条流。
	Open func(ctx context.Context) (S, error)
	// Consume 必填：在受 Drain 监控的 loopCtx 上消费流数据直到流结束，返回本次消费到的有效条数与
	// 退出错误。Consume 返回后由 Reconnector 统一负责关闭流并等待 Drain 监听退出。
	Consume func(ctx context.Context, s S) (received int, err error)
	// Hooks 是可选的错误与 Drain 切换观测回调。
	Hooks ReconnectHooks
}

// DefaultReconnectConfig 返回推荐的默认重连策略：退避 250ms–10s，稳定阈值 30s，抖动 0.2。
func DefaultReconnectConfig() ReconnectConfig {
	return ReconnectConfig{
		MinBackoff:  DefaultMinBackoff,
		MaxBackoff:  DefaultMaxBackoff,
		StableAfter: DefaultStableAfter,
		Jitter:      DefaultJitter,
	}
}

type reconnector[S io.Closer] struct{ cfg ReconnectConfig }

// NewReconnector 校验并保存重连策略。每次 Run 独立持有退避进度和节点排除集。
func NewReconnector[S io.Closer](cfg ReconnectConfig) (Reconnector[S], error) {
	switch {
	case cfg.StableAfter < 0:
		return nil, errors.New("stream: negative stable duration")
	case cfg.DrainGrace < 0:
		return nil, errors.New("stream: negative drain grace")
	case !(cfg.Jitter >= 0 && cfg.Jitter <= 1):
		return nil, errors.New("stream: jitter must be in [0,1]")
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = DefaultMinBackoff
	}
	cfg.MaxBackoff = max(cfg.MinBackoff, cfg.MaxBackoff)
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = waitBackoff
	}
	if cfg.Classifier == nil {
		cfg.Classifier = FailureClassifierFunc(nil)
	}
	return &reconnector[S]{cfg: cfg}, nil
}

func (r *reconnector[S]) Run(ctx context.Context, h ReconnectHandler[S]) error {
	if ctx == nil {
		return ErrNilContext
	}
	if h.Open == nil || h.Consume == nil {
		return errors.New("stream: missing open or consume handler")
	}
	state := retryState{backoff: r.cfg.MinBackoff, excluded: make(exclusion)}
	for ctx.Err() == nil {
		if h.BeforeOpen != nil {
			err := h.BeforeOpen(ctx)
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return err
			}
		}
		peer := &selector.Peer{}
		attemptCtx := selector.WithContextOptions(selector.NewPeerContext(ctx, peer), selector.WithExclude(state.excluded.list()...))
		s, err := h.Open(attemptCtx)
		id := ""
		if node := peer.Node(); node != nil && node.ID() != DirectNodeID {
			id = node.ID()
		}
		var stable, drained bool
		if err == nil {
			if nilCloser(s) {
				return errors.New("stream: Open returned a nil stream without an error")
			}
			stable, drained, err = r.consume(ctx, h, s, id)
		}
		if ctx.Err() != nil {
			return nil
		}
		if drained {
			if stable {
				state.reset(r.cfg.MinBackoff)
			}
			if h.Hooks.OnDrained != nil {
				h.Hooks.OnDrained(ctx, id)
			}
			continue
		}
		if stop := state.failure(ctx, r.cfg, h.Hooks, id, stable, err); stop != nil {
			return stop
		}
		if !state.waitReconnect(ctx, r.cfg, err) {
			return nil
		}
	}
	return nil
}

func (r *reconnector[S]) consume(ctx context.Context, h ReconnectHandler[S], s S, id string) (stable, drained bool, err error) {
	loopCtx, cancel := context.WithCancel(ctx)
	const (
		running int32 = iota
		consumed
		drainConfirmed
	)
	var state atomic.Int32
	watchDone := make(chan struct{})
	if id != "" && r.cfg.DrainWatcher != nil {
		go func() {
			defer close(watchDone)
			if r.watchDrain(loopCtx, id) && state.CompareAndSwap(running, drainConfirmed) {
				cancel()
			}
		}()
	} else {
		close(watchDone)
	}
	start := r.cfg.Clock()
	received, err := h.Consume(loopCtx, s)
	// 先到者决定本轮退出原因，慢 Close 期间不再接受摘除通知。
	drained = !state.CompareAndSwap(running, consumed)
	cancel()
	stable = received > 0 && (r.cfg.StableAfter == 0 || r.cfg.Clock().Sub(start) >= r.cfg.StableAfter)
	_ = s.Close()
	<-watchDone
	return stable, drained, err
}

func (r *reconnector[S]) watchDrain(ctx context.Context, id string) bool {
	cfg := r.cfg
	for ctx.Err() == nil {
		notify := cfg.DrainWatcher.Drained(id)
		if notify == nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-notify:
		}
		if cfg.DrainGrace > 0 {
			if !cfg.Sleep(ctx, cfg.DrainGrace) || ctx.Err() != nil {
				return false
			}
			if cfg.DrainWatcher.IsActive(id) {
				continue
			}
		}
		return ctx.Err() == nil
	}
	return false
}

type exclusion map[string]bool // true 表示拒绝，false 表示临时故障。

func (e exclusion) list() []string { return slices.Collect(maps.Keys(e)) }

func (e exclusion) allRejected() bool {
	for _, rejected := range e {
		if !rejected {
			return false
		}
	}
	return len(e) > 0
}

type retryState struct {
	backoff  time.Duration
	excluded exclusion
}

func (s *retryState) reset(initial time.Duration) {
	clear(s.excluded)
	s.backoff = initial
}

func (s *retryState) failure(ctx context.Context, cfg ReconnectConfig, hooks ReconnectHooks, id string, stable bool, err error) error {
	if hooks.OnError != nil && err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, ErrClosed) {
		hooks.OnError(ctx, err)
	}
	var unavailable *selector.UnavailableError
	if errors.As(err, &unavailable) && unavailable.Reason == selector.ReasonAllExcluded && s.excluded.allRejected() {
		return ErrAllNodesRejected
	}
	class := cfg.Classifier.ClassifyFailure(err)
	if class == FailureFatal || (class == FailureRejected && id == "") {
		return err
	}
	if stable {
		s.reset(cfg.MinBackoff)
	}
	if id != "" && (!stable || class == FailureRejected) {
		s.excluded[id] = s.excluded[id] || class == FailureRejected
	}
	return nil
}

func (s *retryState) waitReconnect(ctx context.Context, cfg ReconnectConfig, err error) bool {
	delay := jittered(s.backoff, cfg.Jitter)
	var unavailable *selector.UnavailableError
	if errors.As(err, &unavailable) {
		switch unavailable.Reason {
		case selector.ReasonAllExcluded:
			clear(s.excluded)
		case selector.ReasonRateLimited:
			delay = max(delay, unavailable.RetryAfter)
		}
	}
	if !cfg.Sleep(ctx, delay) {
		return false
	}
	if s.backoff > cfg.MaxBackoff/2 {
		s.backoff = cfg.MaxBackoff
	} else {
		s.backoff *= 2
	}
	return true
}

// nilCloser 同时识别空接口和装有空指针等可空类型的 io.Closer。
func nilCloser(s io.Closer) bool {
	v := reflect.ValueOf(s)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Chan, reflect.Func, reflect.Map, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func jittered(d time.Duration, jitter float64) time.Duration {
	if jitter == 0 {
		return d
	}
	factor := 1 - jitter + 2*jitter*rand.Float64() //nolint:gosec // 退避抖动不需要密码学随机数。
	delay := float64(d) * factor
	if delay >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(delay)
}

func waitBackoff(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
