package stream

import (
	"context"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// FailureClass 是一次订阅建流或消费失败的重连语义分类，决定重连循环如何处置命中的节点。
type FailureClass uint8

const (
	// FailureRetryable 是零值默认：临时故障，节点池模式下排除该节点并退避重连，直连模式下退避重连。
	FailureRetryable FailureClass = iota
	// FailureFatal 是客户端参数或前置条件错误：换节点无济于事，重连循环立即停止并返回该错误。
	FailureFatal
	// FailureRejected 是节点拒绝（如鉴权失败、权限不足、方法不支持）：直连模式下立即停止，
	// 节点池模式下将该节点标记为「拒绝排除」并继续换点；若整轮排除后剩下的全是拒绝则以
	// ErrAllNodesRejected 停止。
	FailureRejected
)

// String 返回分类的简短英文标识，用于日志与指标标签；未取值返回 "unknown"。
func (c FailureClass) String() string {
	switch c {
	case FailureRetryable:
		return "retryable"
	case FailureFatal:
		return "fatal"
	case FailureRejected:
		return "rejected"
	default:
		return "unknown"
	}
}

// OutcomeClassifier 把协议层的建流失败与异常断流错误翻译成 selector.Outcome。
// 协议适配层（如 stream/grpc）按自身错误码实现它；未提供时健康回灌采用保守默认规则：
// parentCtx 已结束时建流记 OutcomeCanceled，其余建流失败记 OutcomeNodeError，短命异常断流记
// OutcomeNodeError，长命稳定流断流记 OutcomeObserved。
type OutcomeClassifier interface {
	// ClassifyOpen 翻译建流握手阶段的失败错误。parentCtx 是调用方的外部 ctx，用于区分调用方主动
	// 取消与内部连接超时或上游故障。
	ClassifyOpen(parentCtx context.Context, err error) selector.Outcome
	// ClassifyClosed 翻译非调用方主动发起的流终止错误。shortLived 为 true 表示流在确认健康前或
	// 稳定阈值之前异常断开。
	ClassifyClosed(terminal error, shortLived bool) selector.Outcome
}

// FailureClassifier 把一次建流或流消费失败翻译成 FailureClass，供重连循环决定退避、排除还是终止。
type FailureClassifier interface {
	// ClassifyFailure 返回 err 对应的重连失败分类。
	ClassifyFailure(err error) FailureClass
}

// FailureClassifierFunc 把函数适配成 FailureClassifier。
type FailureClassifierFunc func(err error) FailureClass

// ClassifyFailure 调用 f 本身；f 为 nil 时默认返回 FailureRetryable。
func (f FailureClassifierFunc) ClassifyFailure(err error) FailureClass {
	if f == nil {
		return FailureRetryable
	}
	return f(err)
}
