package selector

import (
	"errors"
	"strings"
	"time"
)

var (
	// ErrNoAvailable 表示本轮没有可用节点。DefaultSelector 与 Balancer 返回的不可用错误都包装它，
	// 调用方统一用 errors.Is(err, ErrNoAvailable) 判定。
	ErrNoAvailable = errors.New("selector: no available node")
	// ErrPinnedNodeUnavailable 表示 WithPin 指定的节点不可用：节点池为空、节点不在池中、被 Exclude
	// 排除、被 NodeFilter 过滤，或 Balancer.Pick 拒绝。被拦截时错误链同时保留底层的
	// *UnavailableError，可用 errors.As 取出原因与 RetryAfter。
	ErrPinnedNodeUnavailable = errors.New("selector: pinned node unavailable")
	// errNilBalancer 表示 DefaultSelector 没有配置 Balancer。
	errNilBalancer = errors.New("selector: balancer is nil")
)

// UnavailableReason 是一次选点失败的结构化原因：DefaultSelector 在漏斗归零时给出，
// 有状态 Balancer 也可以在 Pick 中给出。零值不是合法原因。
type UnavailableReason uint8

const (
	// ReasonEmptyPool 表示节点池为空：服务发现尚未就绪，或全部节点已下线。
	ReasonEmptyPool UnavailableReason = iota + 1
	// ReasonAllExcluded 表示全部候选节点均已被本轮 Exclude 排除。
	ReasonAllExcluded
	// ReasonAllFiltered 表示没有节点满足静态或动态过滤条件，如池内没有 Archive 节点。
	ReasonAllFiltered
	// ReasonRateLimited 表示全部候选节点处于限流冷却中，RetryAfter 可能携带最短冷却时长。
	ReasonRateLimited
	// ReasonCircuitOpen 表示全部候选节点被熔断或健康分归零。
	ReasonCircuitOpen
)

// String 返回原因的简短英文标识，用于日志与错误信息；未取值返回 "unknown"。
func (r UnavailableReason) String() string {
	switch r {
	case ReasonEmptyPool:
		return "empty pool"
	case ReasonAllExcluded:
		return "all excluded"
	case ReasonAllFiltered:
		return "all filtered"
	case ReasonRateLimited:
		return "rate limited"
	case ReasonCircuitOpen:
		return "circuit open"
	default:
		return "unknown"
	}
}

// UnavailableError 是结构化的不可用错误：Reason 说明候选集在哪一步归零，Detail 与 RetryAfter
// 提供给外层决定重试、退避还是直接回传。它包装 ErrNoAvailable。
type UnavailableError struct {
	// Reason 是结构化失败原因。
	Reason UnavailableReason
	// RetryAfter 是建议的重试等待时长，仅冷却场景有值。
	RetryAfter time.Duration
	// Detail 是可选明细。DefaultSelector 因过滤归零时留空，保留给有状态 Balancer.Pick 填充。
	Detail string
}

// Error 拼出包含 ErrNoAvailable 的消息、原因以及可选的 detail 与 retry_after 的错误文本。
// 接收者为 nil 时退化为 ErrNoAvailable 的消息。
func (e *UnavailableError) Error() string {
	if e == nil {
		return ErrNoAvailable.Error()
	}
	var sb strings.Builder
	sb.WriteString(ErrNoAvailable.Error())
	sb.WriteString(" (reason=")
	sb.WriteString(e.Reason.String())
	if e.Detail != "" {
		sb.WriteString("; detail=")
		sb.WriteString(e.Detail)
	}
	if e.RetryAfter > 0 {
		sb.WriteString("; retry_after=")
		sb.WriteString(e.RetryAfter.String())
	}
	sb.WriteString(")")
	return sb.String()
}

// Unwrap 返回 ErrNoAvailable，保证 errors.Is(err, ErrNoAvailable) 对任何包装层都成立。
func (*UnavailableError) Unwrap() error {
	return ErrNoAvailable
}
