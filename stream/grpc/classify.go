package grpc

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// Classifier 同时实现 stream.OutcomeClassifier 与 stream.FailureClassifier，承载 gRPC status.Code
// 到两阶段健康结论与重连失败分类的协议映射：
//
//   - ClassifyOpen：parentCtx 已结束 → OutcomeCanceled；codes.ResourceExhausted → OutcomeRateLimited；
//     codes.Unimplemented → OutcomeUnsupported；其余 → OutcomeNodeError。
//   - ClassifyClosed（非调用方主动终止）：codes.ResourceExhausted → OutcomeRateLimited；
//     codes.Unimplemented → OutcomeUnsupported；shortLived → OutcomeNodeError；长命稳定流 → OutcomeObserved。
//   - ClassifyFailure：codes.InvalidArgument / codes.FailedPrecondition → FailureFatal；
//     codes.Unauthenticated / codes.PermissionDenied / codes.Unimplemented → FailureRejected；
//     其余 → FailureRetryable。
type Classifier interface {
	stream.OutcomeClassifier
	stream.FailureClassifier
}

type classifier struct{}

// DefaultClassifier 返回按 gRPC 状态码分类的无状态实现。
func DefaultClassifier() Classifier { return classifier{} }

func (c classifier) ClassifyOpen(parentCtx context.Context, err error) selector.Outcome {
	if parentCtx != nil && parentCtx.Err() != nil {
		return selector.OutcomeCanceled
	}
	return c.ClassifyClosed(err, true)
}

func (classifier) ClassifyClosed(err error, shortLived bool) selector.Outcome {
	switch status.Code(err) {
	case codes.ResourceExhausted:
		return selector.OutcomeRateLimited
	case codes.Unimplemented:
		return selector.OutcomeUnsupported
	}
	if shortLived {
		return selector.OutcomeNodeError
	}
	return selector.OutcomeObserved
}

func (classifier) ClassifyFailure(err error) stream.FailureClass {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.FailedPrecondition:
		return stream.FailureFatal
	case codes.Unauthenticated, codes.PermissionDenied, codes.Unimplemented:
		return stream.FailureRejected
	default:
		return stream.FailureRetryable
	}
}
