// Package stream 提供协议无关的长连接流治理契约与基础构件：两阶段存活期健康回灌、背压豁免的
// 泛型缓冲流泵，以及面向节点池的断流换点与拓扑 Drain 切换状态机。
//
// 职责：本包只表达长连接治理的通用协议与状态机，不感知 gRPC、WebSocket、Kratos 或任何链的业务协议：
//   - 两阶段健康回灌（health.go）：握手阶段由建流方经 DoneFunc 回灌 StreamEventOpened 后立即结清，
//     建流之后由 Health 经 selector.Reporter 带外回灌 Healthy、节流后的 ObservedHeight 与 Closed，
//     并在短命异常断流时补灌节点级 OutcomeNodeError；协议错误到 Outcome 的翻译经 OutcomeClassifier 注入。
//   - 缓冲流与背压豁免看门狗（stream.go）：Stream[T] 约定了非并发 Recv 与幂等 Close 的消费契约；
//     Pump[T] 把数据投递、背压豁免空闲计时、与 CloseSend 共享发送锁的串行 Send 以及 Health 暴露给
//     上层协议读取循环（PumpFunc[T]）。
//   - 断流换点与 Drain 切换（reconnect.go）：Reconnector[S] 基于 selector.Peer、selector.WithExclude
//     与 selector.DrainWatcher 维护排除集（区分临时故障与节点拒绝）、Drain 宽限期抖动过滤、指数退避
//     与抖动，并响应 selector.UnavailableError（ReasonAllExcluded / ReasonRateLimited）。
//
// 边界：非测试代码只允许 import Go 标准库与顶层 selector（由 .golangci.yml 的 foundation-stream 规则
// 与 boundary_test.go 共同核对），绝不依赖 gRPC、Kratos 或任何业务包。具体协议适配（如 gRPC 拨号、
// status.Code 分类与 Kratos Transporter/Middleware 集成）放在子包 stream/grpc。
//
// 计划构造入口（具体实现阶段补齐）：
//   - NewHealth(parentCtx context.Context, cfg HealthConfig, info HandshakeInfo) Health
//   - New[T any](ctx context.Context, cancel context.CancelCauseFunc, cfg PumpConfig[T]) (Stream[T], error)
//   - NewReconnector[S io.Closer](cfg ReconnectConfig) (Reconnector[S], error)
package stream
