// Package grpc 在 gRPC、Kratos middleware/transport 与顶层 stream、selector 底座之间提供长连接
// 流式建流适配。各链 gRPC Streaming SDK（如 Solana Geyser、Hyperliquid Streaming）经本包接入
// 选点、拨号就绪等待、认证 metadata、Kratos Transporter/Middleware 与两阶段健康回灌，自身仅保留
// protobuf 协议编解码与业务流语义。
//
// 职责：
//   - gRPC 错误分类（classify.go）：Classifier 同时满足 stream.OutcomeClassifier 与 stream.FailureClassifier，
//     按 google.golang.org/grpc/status 的错误码统一翻译建流失败、断流结论与重连失败分类；
//   - 流式传输元数据（transport.go）：Transporter 扩展 Kratos transport.Transporter，暴露 Method 与 Parent，
//     在进入中间件链前经 transport.NewServerContext 注入 ctx，Endpoint 始终为逻辑标识或脱敏直连地址；
//   - 选点拨号与两阶段建流（client.go）：Opener[Req, T] 自身零后台协程、没有 Close，支持直连与 WithSelector
//     两种模式。直连模式下 endpoint 为空不在构造期报错，调用 Open 时返回 ErrEmptyEndpoint，命中节点以
//     ID 为 stream.DirectNodeID 的静态节点写入 Peer；WithSelector(nil) 是构造期配置错误（ErrNilSelector）。
//     拨号支持 grpc://（未显式指定凭据时自动使用 insecure）与 grpcs://（passthrough + TLS 1.2+），并等待
//     连接进入 Ready；Handshake 成功后立即以 OutcomeObserved + StreamEventOpened 结清 Select 的 DoneFunc，
//     后续健康确认、水位与终止移交给 stream.Stream[T] 与 stream.Health。
//
// 边界：非测试代码只允许 import Go 标准库、本仓 selector 与 stream、go-kratos/kratos/v3 与
// google.golang.org/grpc（由 .golangci.yml 的 foundation-stream-grpc 规则与 boundary_test.go 共同核对），
// 不含任何链专属 protobuf 或业务语义。建议业务方导入时起别名：
//
//	grpcstream "github.com/AloneAtWar/oh-my-rpckit/stream/grpc"
//
// 构造入口与选项：
//   - DefaultClassifier() Classifier
//   - NewOpener[Req, T any](endpoint string, spec OpenSpec[Req, T], opts ...Option) (Opener[Req, T], error)
//   - WaitReady(ctx context.Context, conn *stdgrpc.ClientConn, timeout time.Duration) error
//   - RedactEndpoint(raw string) string
//   - Option：WithSelector / WithReporter / WithClassifier / WithMiddlewares / WithHeaders / WithNodeHeaders /
//     WithDialOptions / WithTransportCredentials / WithConnectTimeout / WithIdleTimeout / WithPingInterval /
//     WithKeepalive / WithMaxRecvMessageSize / WithStreamBuffer / WithStableThreshold /
//     WithHeightReportInterval / WithClock
package grpc
