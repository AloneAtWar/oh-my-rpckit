package grpc

import "github.com/AloneAtWar/oh-my-rpckit/stream"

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
