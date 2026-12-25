package selector

import (
	"context"
	"time"
)

// Rebalancer 接收全量节点拓扑。Apply 只表达成员变更：仅在服务发现或配置实际发生节点增删改时调用；
// 运行期的健康变化应走 Reporter.Report，不要用 Apply 反复改写成员，否则 Balancer 会丢失未变节点的画像。
type Rebalancer interface {
	// Apply 用 nodes 全量替换当前节点拓扑。实现不得原地修改 nodes，需要保留时应自行拷贝。
	Apply(nodes []Node)
}

// Selector 是节点选择器：Apply 维护节点拓扑，Select 发起一次选点。
// 它不提供读取整池节点的方法，业务代码只能经 Select 取得节点。
type Selector interface {
	Rebalancer

	// Select 按全局默认、Context 透传、显式传入的顺序合并 opts 后选出一个节点。
	// 返回的 err 为 nil 时 selected 与 done 均非 nil，调用方必须在本次调用结束后恰好调用一次 done。
	// 没有可用节点时 err 满足 errors.Is(err, ErrNoAvailable)，并可用 errors.As 取出
	// *UnavailableError 查看原因；WithPin 的节点被拦截时 err 同时满足
	// errors.Is(err, ErrPinnedNodeUnavailable)。
	Select(ctx context.Context, opts ...SelectOption) (selected Node, done DoneFunc, err error)
}

// RebalancerFunc 把函数适配成 Rebalancer。
type RebalancerFunc func(nodes []Node)

// Apply 调用 f 本身；f 为 nil 时不做任何事。
func (f RebalancerFunc) Apply(nodes []Node) {
	if f == nil {
		return
	}
	f(nodes)
}

// Reporter 是请求路径之外的带外反馈通道：主动探活、主动扫链与运维摘流不必经过一次 Select，
// 就能用结构化结果向 Balancer 回灌某个节点的观测。nodeID 是 Node.ID()，op 是操作名。
type Reporter interface {
	// Report 向 Balancer 回灌一次观测，info.Outcome 决定它的语义。
	Report(ctx context.Context, nodeID string, op string, info DoneInfo)
}

// Balancer 承载均衡算法与节点状态：从候选节点中选出一个，并给出记账回调。Pick 必须并发安全。
//
// req.PinNodeID 非空且 nodes 只有一个元素表示软 Pin 命中：有状态或轮询实现只做健康门禁与正常记账，
// 绕开会污染全局轮询权重的路径。nodes 可能是选择器快照的底层数组，实现不得原地修改。
// 没有可用节点时返回的 err 应是 *UnavailableError 或包装它的错误。
//
// 有状态实现可以额外实现 Rebalancer 以接收拓扑变更、实现 Reporter 以接收带外回灌，
// DefaultSelector 会自动识别并转发。
type Balancer interface {
	Pick(ctx context.Context, req PickRequest, nodes []Node) (selected Node, done DoneFunc, err error)
}

// Builder 构造 Selector。
type Builder interface {
	Build() Selector
}

// BalancerBuilder 构造 Balancer。
type BalancerBuilder interface {
	Build() Balancer
}

// ReplyMD 是回复元数据的只读视图，兼容 kratos selector.ReplyMD。
type ReplyMD interface {
	Get(key string) string
}

// Outcome 是一次调用的结构化结论，由调用方在 DoneInfo 中回传，让 Balancer 区分节点故障、限流、
// 缺块与调用方取消，避免把合约 revert 或 Hedge 慢分支取消误记为节点故障。
type Outcome uint8

const (
	// OutcomeAuto 是零值：调用方未给出结论，由 Balancer 按 DoneInfo.Err 自行推断。
	OutcomeAuto Outcome = iota
	// OutcomeSuccess 表示节点正常响应，包括合约 revert 等业务错误，不罚分。
	OutcomeSuccess
	// OutcomeCanceled 表示调用方取消或 Hedge 慢分支被取消，不罚分。
	OutcomeCanceled
	// OutcomeNodeError 表示节点故障、超时、5xx 或 Batch 内嵌的节点错误，罚分。
	OutcomeNodeError
	// OutcomeRateLimited 表示节点限流，罚分并进入冷却，RetryAfter 可携带冷却时长。
	OutcomeRateLimited
	// OutcomeDataUnavailable 表示节点本身健康但当前给不出本次请求的数据视图，如缺块、
	// 状态已裁剪或尚未追上目标高度；不按宕机重罚，外层可换节点重试。
	OutcomeDataUnavailable
	// OutcomeUnsupported 表示节点不支持该 Operation 或能力，只按维度降权，不误杀整机。
	OutcomeUnsupported
	// OutcomeObserved 表示纯观测反馈（如带外水位探活或被动元数据更新）：仅更新自定义状态，
	// 不采样延迟、错误率与缺数据率，不改变连续失败计数、冷却与熔断状态。
	OutcomeObserved
)

// String 返回结论的简短英文标识，用于日志与指标标签；未取值返回 "unknown"。
func (o Outcome) String() string {
	switch o {
	case OutcomeAuto:
		return "auto"
	case OutcomeSuccess:
		return "success"
	case OutcomeCanceled:
		return "canceled"
	case OutcomeNodeError:
		return "node error"
	case OutcomeRateLimited:
		return "rate limited"
	case OutcomeDataUnavailable:
		return "data unavailable"
	case OutcomeUnsupported:
		return "unsupported"
	case OutcomeObserved:
		return "observed"
	default:
		return "unknown"
	}
}

// DoneInfo 是一次调用结束后回传给 Balancer 的结构化结果，经 DoneFunc 或 Reporter.Report 传递。
type DoneInfo struct {
	// Err 是调用返回的错误。
	Err error
	// Outcome 是调用结论，零值即 OutcomeAuto。
	Outcome Outcome
	// Duration 是可选的显式耗时；为 0 时由 Balancer 自行按 Pick 到 Done 计时。
	Duration time.Duration
	// RetryAfter 是服务端给出的限流冷却时长，仅 OutcomeRateLimited 时有意义。
	RetryAfter time.Duration
	// ReplyMD 是可选的回复元数据，兼容 kratos selector.ReplyMD。
	ReplyMD ReplyMD
	// Attrs 是可选的扩展反馈，如观测到的块高、HTTP 状态码。
	Attrs Attrs
}

// DoneFunc 在一次调用结束后回传结果供 Balancer 记账。调用方保证恰好调用一次；
// DefaultSelector 返回的 DoneFunc 就是 Balancer.Pick 给出的那个，没有任何包装。
type DoneFunc func(ctx context.Context, info DoneInfo)
