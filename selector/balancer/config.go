package balancer

import (
	"context"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

var (
	_ selector.Balancer        = (*Balancer)(nil)
	_ selector.Rebalancer      = (*Balancer)(nil)
	_ selector.Reporter        = (*Balancer)(nil)
	_ selector.BalancerBuilder = (*Builder)(nil)
)

// Circuit 表示节点熔断状态。
type Circuit uint8

const (
	// CircuitClosed 表示正常接收请求。
	CircuitClosed Circuit = iota
	// CircuitOpen 表示节点处于熔断期。
	CircuitOpen
	// CircuitHalfOpen 表示熔断期结束后等待探测请求。
	CircuitHalfOpen
)

// String 返回熔断状态名称。
func (c Circuit) String() string {
	switch c {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Hooks 是状态转换回调。回调执行时 Balancer 内部锁已经释放。
type Hooks struct {
	// OnCircuitChange 在熔断状态变化时调用。
	OnCircuitChange func(nodeID string, from, to Circuit)
	// OnCooldown 在节点进入限流冷却时调用。
	OnCooldown func(nodeID string, retryAfter time.Duration)
	// OnUnsupported 在某个操作被节点拒绝时调用。
	OnUnsupported func(nodeID, op string, expiresAt time.Time)
}

// NodeView 是候选集门禁可见的运行期只读快照。
type NodeView struct {
	// Node 是候选节点。
	Node selector.Node
	// Inflight 是该节点所有操作的并发总数。
	Inflight int64
	// Circuit 是节点熔断状态。
	Circuit Circuit
	// CustomState 是 StateUpdater 写入的自定义状态。
	CustomState any
}

// NodeSnapshot 是 Snapshot 返回的节点状态快照，只包含 NodeID，不暴露地址。
type NodeSnapshot struct {
	// NodeID 是节点标识。
	NodeID string
	// Inflight 是该节点所有操作的并发总数。
	Inflight int64
	// Circuit 是当前熔断状态。
	Circuit Circuit
	// ConsecutiveFailures 是连续节点故障数。
	ConsecutiveFailures int
	// CooldownUntil 是限流冷却结束时间。
	CooldownUntil time.Time
	// CircuitUntil 是熔断结束时间。
	CircuitUntil time.Time
	// CustomState 是自定义状态。
	CustomState any
	// NodePenalty 是快照时刻的节点级罚分（已经按半衰期结算）：每次节点级故障加一、随时间衰减，
	// 把该节点全部 Operation 的选点分数放大 (1 + NodePenalty*4) 倍。
	NodePenalty float64
	// NodeFaults 是节点级连续故障数，不被单个 Operation 的成功清零，静默超过熔断时长后归零。
	NodeFaults int
	// Ops 是按操作排序的运行期统计。
	Ops []OpSnapshot
}

// OpSnapshot 是单个操作维度的状态快照。
type OpSnapshot struct {
	// Operation 是规范化后的操作名。
	Operation string
	// Inflight 是该操作的并发数。
	Inflight int64
	// Latency 是延迟 EWMA，单位为秒。
	Latency float64
	// ErrorRate 是错误率 EWMA。
	ErrorRate float64
	// Samples 是反馈样本数（延迟与错误率各计一次）；缺数据不计样本，只进 UnavailableRate。
	Samples int64
	// UnsupportedUntil 是能力黑名单结束时间。
	UnsupportedUntil time.Time
	// UnavailableRate 是缺数据（OutcomeDataUnavailable）比例的 EWMA：缺数据升到 1、成功衰减回 0，
	// 只放大选点分数，不熔断也不冷却。
	UnavailableRate float64
}

// CandidateGate 在基础健康门禁完成后过滤候选集。
type CandidateGate func(ctx context.Context, req selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError)

// Option 配置 Balancer。
type Option func(*config)

type config struct {
	clock           timeFunc
	threshold       int
	circuitDuration time.Duration
	cooldownBase    time.Duration
	cooldownMax     time.Duration
	unsupportedTTL  time.Duration
	maxInflight     int64
	halfOpenMax     int64
	maxOps          int
	normalize       func(string) string
	updater         func(any, string, selector.DoneInfo) any
	scoreFn         ScoreFunc
	gate            CandidateGate
	hooks           Hooks
	alpha           float64
}

type timeFunc func() time.Time

// WithClock 注入时钟，便于确定性测试。
func WithClock(clock func() time.Time) Option {
	return func(c *config) {
		if clock != nil {
			c.clock = clock
		}
	}
}

// WithCircuitThreshold 设置连续故障熔断阈值：单个 Operation 上的连续节点故障，与 Report 传入空 Operation
// 记下的节点级连续故障，各自达到阈值时熔断。
func WithCircuitThreshold(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.threshold = n
		}
	}
}

// WithCircuitOpenDuration 设置熔断持续时间，它同时是节点级罚分的衰减半衰期与节点级连续故障的静默窗口。
func WithCircuitOpenDuration(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.circuitDuration = d
		}
	}
}

// WithCooldownBase 设置指数退避初始时长。
func WithCooldownBase(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.cooldownBase = d
		}
	}
}

// WithCooldownMax 设置指数退避上限。
func WithCooldownMax(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.cooldownMax = d
		}
	}
}

// WithUnsupportedTTL 设置操作黑名单有效期。
func WithUnsupportedTTL(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.unsupportedTTL = d
		}
	}
}

// WithMaxInflight 设置每节点并发上限，小于等于零表示不限。
func WithMaxInflight(n int64) Option { return func(c *config) { c.maxInflight = n } }

// WithHalfOpenMaxInflight 设置半开熔断并发上限。
func WithHalfOpenMaxInflight(n int64) Option {
	return func(c *config) {
		if n > 0 {
			c.halfOpenMax = n
		}
	}
}

// WithMaxTrackedOps 设置单节点最多追踪的操作数，零表示不限。
func WithMaxTrackedOps(n int) Option { return func(c *config) { c.maxOps = n } }

// WithOpNormalizer 设置操作名规范化函数。
func WithOpNormalizer(fn func(string) string) Option {
	return func(c *config) {
		if fn != nil {
			c.normalize = fn
		}
	}
}

// WithStateUpdater 设置每次反馈更新节点自定义状态的函数。带外 Report 传入空 Operation 时它同样被调用，
// 第二个参数是空串。
func WithStateUpdater(fn func(any, string, selector.DoneInfo) any) Option {
	return func(c *config) { c.updater = fn }
}

// WithScoreFunc 用自定义打分函数替换内置公式，适合长连接这类「在途数不反映负载」的场景：每个通过
// 健康门禁的候选各调用一次，拿到只读的 ScoreInput（含 StateUpdater 维护的 CustomState），返回值是
// 运行代价，越低越优先。fn 为 nil 时被忽略，保持内置公式 DefaultScore；返回 NaN 或 ±Inf 的候选按极大
// 代价 math.MaxFloat64 处理。打分函数在 Balancer 内部锁内被调用，必须并发安全、不得阻塞，也不得回调
// 同一个 Balancer。流式场景可直接用 NewStreamScoreFunc 或 StreamOptions。
func WithScoreFunc(fn ScoreFunc) Option {
	return func(c *config) {
		if fn != nil {
			c.scoreFn = fn
		}
	}
}

// WithCandidateGate 设置基础门禁后的候选集过滤函数。需要串联多个门禁时经 ChainCandidateGates 组合后传入。
func WithCandidateGate(fn CandidateGate) Option { return func(c *config) { c.gate = fn } }

// WithHooks 设置状态转换回调。
func WithHooks(h Hooks) Option { return func(c *config) { c.hooks = h } }

// WithOnCircuitChange 设置熔断回调。
func WithOnCircuitChange(fn func(string, Circuit, Circuit)) Option {
	return func(c *config) { c.hooks.OnCircuitChange = fn }
}

// WithOnCooldown 设置冷却回调。
func WithOnCooldown(fn func(string, time.Duration)) Option {
	return func(c *config) { c.hooks.OnCooldown = fn }
}

// WithOnUnsupported 设置能力黑名单回调。
func WithOnUnsupported(fn func(string, string, time.Time)) Option {
	return func(c *config) { c.hooks.OnUnsupported = fn }
}

// WithEWMAAlpha 设置 EWMA 新样本权重，范围外使用默认值。
func WithEWMAAlpha(alpha float64) Option {
	return func(c *config) {
		if alpha > 0 && alpha <= 1 {
			c.alpha = alpha
		}
	}
}

func defaultConfig() config {
	return config{clock: time.Now, threshold: 5, circuitDuration: 30 * time.Second, cooldownBase: time.Second, cooldownMax: 60 * time.Second, unsupportedTTL: 5 * time.Minute, halfOpenMax: 1, maxOps: 256, alpha: .2}
}
