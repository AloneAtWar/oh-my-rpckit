# 长连接流式底座（`stream` 与 `stream/grpc`）：两阶段健康回灌、缓冲流泵、重连/Drain 与 gRPC 适配

本文说明顶层包 `stream` 与子包 `stream/grpc`：面向异构上游节点池的长连接订阅治理底座。它与
`selector`（见 [docs/selector.md](selector.md)）和 `selector/balancer` 的流式 Profile 配套工作，
解决长连接场景下「握手即结清、运行期带外回灌、背压豁免空闲超时、发送与半关闭串行、断流换点排除与
拓扑 Drain 平滑切换」等协议与链无关的通用并发治理问题，使各链 Streaming SDK 与 Hybrid 客户端只需
保留自身的 protobuf 编解码与业务缓存逻辑。

## 1. 分层与依赖边界

```text
应用 / Hybrid 客户端 / Streaming SDK
   │  业务重连循环、protobuf 编解码、区块/多流缓存
┌──▼──────────────────────────────────────────────────────────────────────────┐
│ stream/grpc        gRPC + Kratos 适配层：Opener、拨号与 WaitReady、凭据脱敏、 │
│                    Transporter、Middleware 链、gRPC status.Code 分类器       │
├─────────────────────────────────────────────────────────────────────────────┤
│ stream             协议无关治理层：Health 两阶段回灌、Stream[T]/Pump[T]       │
│                    背压豁免流泵、Reconnector[S] 排除集与 Drain 状态机         │
├─────────────────────────────────────────────────────────────────────────────┤
│ selector           零依赖选点底座：Selector / Reporter / Peer / StreamEvent  │
│                    DrainNotifier / DrainWatcher                             │
├─────────────────────────────────────────────────────────────────────────────┤
│ selector/balancer  流式 Profile：StreamState / StreamOptions / 水位门禁       │
└─────────────────────────────────────────────────────────────────────────────┘
```

依赖方向严格单向，由 `.golangci.yml` 的 strict `depguard` 规则与各自的 `boundary_test.go` 双重守护：

- **`stream`**（`foundation-stream`）：非测试代码只允许 import Go 标准库与顶层 `selector`，不依赖
  gRPC、Kratos 或任何链业务包。未来接入 WebSocket 等非 gRPC 长连接协议时可直接复用整套健康回灌、
  流泵与重连/Drain 状态机。
- **`stream/grpc`**（`foundation-stream-grpc`）：非测试代码只允许 import Go 标准库、顶层 `selector`、
  顶层 `stream`、`go-kratos/kratos/v3` 与 `google.golang.org/grpc`。建议调用方导入时使用别名
  `grpcstream "github.com/AloneAtWar/oh-my-rpckit/stream/grpc"` 以避免与 `google.golang.org/grpc` 撞名。
- **零常驻协程契约**：`stream.Reconnector[S]` 与 `stream/grpc.Opener[Req, T]` 自身零后台协程、均不暴露
  `Close()`（由 `stream/grpc/boundary_test.go` 反射守护），可安全被多个并发订阅共享。只有每条实际
  打开的 `stream.Stream[T]` 持有连接与流内协程，并在 `Close()` 返回前确保全部协程退出。

## 2. 核心契约总览

### 2.1 `stream` 包

| 符号 | 职责 | 要点 |
| --- | --- | --- |
| `DirectNodeID` | 直连模式静态节点 ID（`"direct"`） | 重连循环据此区分「单节点直连」与「selector 节点池」 |
| `ErrClosed` / `ErrIdleTimeout` / `ErrConcurrentRecv` / `ErrNilContext` / `ErrAllNodesRejected` | 规范哨兵错误 | 下游 SDK 可直接做变量别名（如 `var ErrStreamClosed = stream.ErrClosed`），实现零适配壳与统一过滤 |
| `FailureClass` | 重连语义分类 | `FailureRetryable`（零值默认）、`FailureFatal`（立即停机）、`FailureRejected`（直连停机，节点池标记拒绝排除） |
| `OutcomeClassifier` / `FailureClassifier` | 协议错误翻译接口 | 前者给 `Health` 翻译建流/断流 `selector.Outcome`，后者给 `Reconnector` 翻译 `FailureClass` |
| `Health` / `NewHealth` | 握手后的二阶段健康回灌器 | `MarkHealthy`、`ReportHeight`、`ReportClosed` 全部经 `selector.Reporter` 带外回灌（`context.WithoutCancel`） |
| `Attrs` | 标准流属性构造 | 统一封装 `KeyStreamEvent`、`KeyStreamID` 及附加属性 |
| `Stream[T]` | 单消费者流出口 | `Recv(ctx)` 与幂等 `Close()`，直接同构于业务流接口 |
| `Pump[T]` / `PumpFunc[T]` / `New[T]` | 生产者入口与缓冲流运行时 | 托管非并发 `Recv`、背压豁免 `watchIdle`、`sendMu` 串行发送/心跳/半关闭与统一收尾 |
| `Reconnector[S]` / `NewReconnector[S]` | 断流换点与 Drain 切换状态机 | 无状态、可多流并发 `Run`，内置排除集、`DrainWatcher` 宽限期抖动过滤与指数抖动退避 |

### 2.2 `stream/grpc` 包

| 符号 | 职责 | 要点 |
| --- | --- | --- |
| `Classifier` / `DefaultClassifier` | gRPC `status.Code` 分类器 | 同时满足 `stream.OutcomeClassifier` 与 `stream.FailureClassifier` |
| `Transporter` / `KindGRPCStream` / `HeaderMethod` | Kratos 传输元数据 | 扩展 `kratos/v3 transport.Transporter`，补充 `Method()` 与 `Parent()`，绝不暴露认证头 |
| `Opener[Req, T]` / `NewOpener` | gRPC 流式建流器 | 零协程、无 `Close()`；串联 Peer、Transporter、Kratos 中间件、选点、拨号就绪、握手与流启动 |
| `OpenSpec[Req, T]` / `StreamSpec[T]` / `HandshakeFunc[Req, T]` | 协议接入规格 | 业务方只需实现开流+首帧订阅（`Handshake`）与收帧解码循环（`Pump`） |
| `NodeHeadersFunc` | 按节点动态注入出站 metadata | 按 `node.ID()` 从调用方配置取凭据，同名键覆盖静态头 |
| `WaitReady` | 主动建连并等待 `connectivity.Ready` | `timeout <= 0` 跳过等待；`ctx == nil` 或 `conn == nil` 立即报错 |
| `RedactEndpoint` | 地址凭据脱敏 | 剥离 userinfo 为 `redacted@`，同时支持普通 URL、无协议地址与 `passthrough:///` / `dns:///` |
| `ErrNilSelector` / `ErrEmptyEndpoint` / `ErrEmptyMethod` / `ErrNilHandshake` | 建流配置哨兵 | `WithSelector(nil)` / 空 `Method` / nil `Handshake` 构造期报错；直连空 `endpoint` 调用 `Open` 时报错 |

## 3. 两阶段健康回灌（`stream.Health`）

长连接不能把 `Select` 返回的 `DoneFunc` 拖欠到流结束（否则一条活几小时的流会让 `Balancer` 的在途数
与握手延迟统计失真），也不能把所有断流一刀切当成节点宕机。`stream` 与 `stream/grpc` 按统一两阶段
生命周期回灌：

| 阶段 | 回灌通道 | `Outcome` 与属性 | 说明 |
| --- | --- | --- | --- |
| 建流失败（拨号 / `WaitReady` / `Handshake` 报错） | 带内 `DoneFunc`（恰好一次） | `OutcomeClassifier.ClassifyOpen(ctx, err)`，`Duration` 为建流耗时 | 结清本次 `Select` |
| 握手完成（`Handshake` 返回） | 带内 `DoneFunc`（恰好一次） | `OutcomeObserved`，`Duration` 为握手耗时，`KeyStreamEvent=Opened` + `KeyStreamID` | `DoneFunc` 至此结清，只增加活跃流数与握手样本 |
| 首次收到有效业务数据或有效心跳 | `Health.MarkHealthy()`（带外 `Report(op, ...)`） | `OutcomeSuccess`，`Duration` 为握手耗时，`KeyStreamEvent=Healthy` + `KeyStreamID` | 每条流至多一次，收回 `HalfOpen` 并衰减错误率 |
| 运行期块高 / 槽位前进 | `Health.ReportHeight(h)`（带外 `Report("", ...)`） | `OutcomeObserved`（节点级），`KeyStreamObservedHeight=h` | 仅当 `h > lastHeight` 且超出 `HeightReportInterval`（默认 `1s`）时锁外上报 |
| 流终止 | `Health.ReportClosed(rawTerminal)`（带外 `Report(op, ...)`） | 见下表，携带 `KeyStreamEvent=Closed`、`KeyStreamID`、`KeyStreamAliveDuration`、`KeyStreamShortLived` | 每条流恰好一次，脱离调用方 `ctx` 取消（`context.WithoutCancel`） |

`ReportClosed(terminal)` 的裁决规则：

1. **调用方主动终止优先**：`errors.Is(terminal, ErrClosed)`，或 `parentCtx.Err() != nil` 且 `terminal`
   匹配 `parentCtx.Err()` 或 `context.Cause(parentCtx)` → 固定记 `OutcomeObserved`、`shortLived = false`，
   只扣减活跃流数，绝不罚分；
2. **非调用方终止**：流尚未确认健康，或 `StableThreshold > 0` 且存活时间 `< StableThreshold`（默认 `10s`）
   时判定为 `shortLived = true`，交由 `OutcomeClassifier.ClassifyClosed(terminal, shortLived)` 裁决
   （未配置分类器时：短命 → `OutcomeNodeError`，长命 → `OutcomeObserved`）；
3. **短命故障双层降权**：当操作级结论为 `OutcomeNodeError` 时，自动补灌一次节点级
   `Report("", OutcomeNodeError)`，使 `selector/balancer` 的节点级罚分立刻放大该节点全部 Operation
   的代价并在连续短命断流达到阈值时触发熔断；
4. **严格防 `ActiveStreams` 泄漏**：`MarkHealthy` 与 `ReportClosed` 共用同一个 `sync.Once` 收敛顺序——
   若流已进入关闭，后续 `MarkHealthy` 直接忽略；若 `MarkHealthy` 正在执行，`ReportClosed` 等待其送达
   后再发出 `StreamEventClosed`，从结构上杜绝 `Closed` 先到、`Healthy` 后到导致 `StreamState.ActiveStreams`
   永久 `+1` 泄漏的并发竞态。

`HealthConfig` 各时长按原值生效（`StableThreshold <= 0` 表示确认健康即视为稳定；`HeightReportInterval <= 0`
表示不做节流）；使用推荐默认值请从 `stream.DefaultHealthConfig()` 起步。`Reporter == nil` 或
`HandshakeInfo.NodeID == ""` 时 `NewHealth` 返回零开销的空实现。

## 4. 泛型缓冲流与背压豁免泵（`Stream[T]` 与 `Pump[T]`）

`Stream[T]`（消费者出口）与 `Pump[T]`（生产者入口）是同一条单消费者异步有界流的两端：业务协议只需
提供一个 `PumpFunc[T]`，把所有容易出竞态的并发骨架交给 `stream.New[T]` 托管。

### 4.1 关键并发不变量

- **非并发 `Recv` 守卫**：多协程同时调用 `Recv` 时，后来者立即返回 `ErrConcurrentRecv`。
- **`Recv(ctx)` 取消语义**：调用时已结束的 `ctx` 优先于缓冲数据与终态错误立即返回 `ctx.Err()`；等待中
  `ctx` 超时或取消只中止本次等待，**不关闭流本身**。流终止后，`Recv` 会先排空缓冲区中已就绪的数据，
  排空后返回终态错误。
- **背压豁免空闲看门狗（`watchIdle`）**：`IdleTimeout > 0` 时启动。`Pump.Deliver(item)` 在向有界通道
  写入期间置位 `delivering = true`（写入完成或流结束时复位）；下游消费慢导致 `Deliver` 阻塞期间，
  看门狗到期直接重置计时，绝不把背压误判成上游静默触发 `ErrIdleTimeout`。`Pump.SignalActivity()`
  用于在收到数据帧、开始解码前刷新最后活跃时间。
- **统一写锁 `sendMu`**：gRPC 等底层双向流的 `Send` 与 `CloseSend` 非并发安全。`Pump.Send(fn)`（例如
  回应服务端 Ping）、周期心跳 `OnPing`（`PingInterval > 0` 时由 `pingLoop` 触发）以及 `Close()` 触发的
  `CloseSend()` 全部在 `sendMu` 下串行执行，从结构上根治漏调 `CloseSend` 与发送竞态。
- **确定性收尾与同步可见性**：无论由 `Close()`、`ErrIdleTimeout`、`OnPing` 报错、父 `ctx` 取消还是
  `PumpFunc` 返回错误/EOF 触发退出，`readLoop` 均按固定顺序收尾：
  1. 确定未包装的原始终止原因 `rawTerminal`（优先采用 `context.Cause(streamCtx)`，防止底层取消触发的
     gRPC `Canceled` 覆盖真实的 `ErrClosed` / `ErrIdleTimeout` / 心跳错误；若两者皆为空则取 `io.EOF`）；
  2. `cancel(rawTerminal)` 通知 `watchIdle` 与 `pingLoop` 退出，并**等待这两个辅助协程全部退出**；
  3. 在 `sendMu` 下调用 `CloseConn()` 关连接（避免心跳发包与关连接竞态）；
  4. 写入 `terminal`（若提供 `WrapTerminal`，仅包装给 `Recv` 读取）；
  5. 先调用 `Health.ReportClosed(rawTerminal)`（传未包装的原始错误），**再** `close(results)` 与 `close(done)`——
     通过 `close(results)` 建立 happens-before 边，保证消费者从 `Recv()` 拿到终态错误的那一刻，`ReportClosed`
     已落账完毕，立刻重新选点或查询 `Balancer.Snapshot()` 绝不会看到滞后状态；
  6. `Close()` 幂等且等待 `<-done`，返回后**严格零残留协程**。

## 5. 断流换点与拓扑 Drain 状态机（`Reconnector[S]`）

`NewReconnector[S io.Closer](cfg)` 构造无状态重连器（零协程、无 `Close()`），可被多条流（例如同时维护
`trades` / `orders` / `events` 三条订阅流）并发调用 `Run(ctx, handler)`；每条 `Run` 独立持有各自的
退避进度与节点排除集。

### 5.1 单轮执行流

1. **前置钩子**：若配置了 `BeforeOpen(ctx)`（如等待下游缓存容量），先执行；`ctx` 结束时 `Run` 返回 `nil`；
2. **选点上下文注入**：自动新建 `*selector.Peer` 并经 `selector.WithContextOptions` 附加当前排除集
   `selector.WithExclude(...)`，传给 `handler.Open(attemptCtx)`；
3. **直连 vs 节点池识别**：仅当 `peer.Node()` 非空且 `node.ID() != ""` 且 `node.ID() != DirectNodeID` 时按
   节点池模式处置（启用节点排除与 `DrainWatcher` 监听）；直连模式或未写回 `Peer` 的订阅器不排除节点、
   忽略 Drain 通知；
4. **原子裁决 Drain 与宽限期抖动过滤**：节点池模式下若配置了 `DrainWatcher`（如 `*selector.DrainNotifier`），
   在派生 `loopCtx` 上并行监听 `Drained(nodeID)`。配置了 `DrainGrace > 0` 时先休眠宽限期再经 `IsActive(nodeID)`
   复查，节点已回归则视为瞬时拓扑抖动并继续监听下一代际；确认下线后以单一 `atomic.Int32` 状态机 CAS 抢占
   `drainConfirmed` 并取消 `loopCtx`。`Consume` 一旦自行返回，主协程立即 CAS 抢占 `consumed` 并**先取消
   `loopCtx`**、再 `Close()` 流与等待监听协程退出——彻底消除慢 `Close()` 期间迟到的 Drain 覆盖真实故障的
   TOCTOU 竞态，且 `Run` 返回后零残留协程。

### 5.2 结算与退避规则

| 场景 | 处置 |
| --- | --- |
| 节点被拓扑 Drain 确认摘除 | 不回调 `OnError`、不排除节点、不退避，回调 `OnDrained(ctx, nodeID)` 后立即换点；若摘除前流已稳定（`received > 0` 且满足 `StableAfter`），顺带清空排除集并重置退避 |
| `FailureFatal` | 回调 `OnError`，`Run` 立即返回该错误停止 |
| `FailureRejected`（直连模式） | 回调 `OnError`，`Run` 立即返回该错误停止 |
| `FailureRejected`（节点池模式） | 加入排除集并标记为「拒绝」（后续临时故障不会把它降级），退避换点；若随后选点返回 `ReasonAllExcluded` 且排除集全为拒绝，返回 `ErrAllNodesRejected` 停止 |
| `FailureRetryable`（短命或未收到数据） | 节点池模式加入排除集，退避换点 |
| 稳定运行过的流异常断开 | 清空排除集并重置退避为 `MinBackoff`；若本次断流本身为 `FailureRejected`，仍保留排除该节点 |
| 选点返回 `ReasonAllExcluded`（非全拒绝） | 清空排除集从头再来，正常退避 |
| 选点返回 `ReasonRateLimited` | 本轮等待时长至少为 `max(jittered(backoff), unavailable.RetryAfter)` |
| `ctx` 正常取消 | `Run` 返回 `nil`（不视为失败） |

`OnError` 自动过滤 `nil`、`context.Canceled` 与 `stream.ErrClosed`。`ReconnectConfig` 推荐默认值见
`DefaultReconnectConfig()`（`MinBackoff = 250ms`、`MaxBackoff = 10s`、`StableAfter = 30s`、`Jitter = 0.2`）；
`StableAfter < 0`、`DrainGrace < 0` 或 `Jitter` 不在 `[0, 1]` 时构造期报错。

## 6. gRPC 适配层（`stream/grpc`）

### 6.1 两种节点模式与配置校验

| 模式 | 触发条件 | `endpoint` 的含义 | 命中节点 |
| --- | --- | --- | --- |
| 直连模式 | 未传 `WithSelector` | 真实拨号地址；构造期**允许为空**，调用 `Open` 时返回 `ErrEmptyEndpoint` | ID 为 `stream.DirectNodeID`（`"direct"`）的静态节点，写入 `Peer` |
| 外部 selector | 传入 `WithSelector(sel)` | 逻辑标识（允许为空、不会被拨号），经 `RedactEndpoint` 脱敏后供 `Transporter.Endpoint()` 展示 | 每次 `Open` 以 `OpenSpec.Method` 为 `Operation` 选出，由 `selector` 写入 `Peer` |

- `OpenSpec.Method == ""` → `ErrEmptyMethod`；`OpenSpec.Handshake == nil` → `ErrNilHandshake`；`WithSelector(nil)`
  → `ErrNilSelector`（均为构造期错误）。
- `NewOpener`、`WithMiddlewares` 与 `WithDialOptions` 均安全忽略 `nil` 元素；`WithSelector`、`WithReporter`
  等重复传入以最后一次为准；未传 `WithReporter` 时自动取 `selector.(selector.Reporter)`，显式 `WithReporter(nil)`
  关闭带外回灌。

### 6.2 拨号目标与凭据安全

- **协议识别**：
  - `grpc://host:port` → 转为 `passthrough:///host:port`，未显式传 `WithTransportCredentials` 时自动使用
    `insecure.NewCredentials()`；
  - `grpcs://host:port` → 转为 `passthrough:///host:port`，默认使用 TLS 1.2+；
  - `passthrough:///...`、`dns:///...`、以及裸 `host:port`（含裸 IPv6 `"[::1]:443"`）→ 直接交由 gRPC resolver，
    未指定凭据时默认 TLS 1.2+。
- **展示脱敏与拨号目标彻底分离**：拨号前会彻底剥离地址中的 userinfo（绝不把 `"redacted@"` 拼进真实拨号目标）；
  `Transporter.Endpoint()`、拨号报错文案以及导出的 `RedactEndpoint(raw)` 均统一把 userinfo 替换为
  `redacted@`（同样覆盖 `passthrough:///user:pass@host:443`、`dns:///...` 与无 scheme 地址）。
- **认证 metadata 隔离**：`WithHeaders` 在构造期做防御性拷贝并转为小写 key，`WithNodeHeaders` 按节点动态生成头
  并覆盖同名静态头；两者仅注入出站 gRPC metadata，绝不写入 `Transporter.RequestHeader`。
- **异常与 panic 防泄漏**：`Opener.Open` 在 `NodeHeadersFunc` 或 `Handshake` 发生 panic 时（外层可能挂载 Kratos
  `recovery` 中间件），经 `defer` 释放未移交的 `*grpc.ClientConn`、取消 `streamCtx` 并以 `OutcomeNodeError`
  结清一次 `DoneFunc`，避免连接与 `Balancer` `Inflight`/`HalfOpen` 永久泄漏；若 Kratos 中间件在下游已返回
  流之后再返回错误，外层会自动 `Close()` 该流防泄漏。

### 6.3 gRPC 状态码分类表（`DefaultClassifier()`）

| 入口 | 信号 / `status.Code` | 映射结论 |
| --- | --- | --- |
| `ClassifyOpen` | `parentCtx != nil && parentCtx.Err() != nil` | `selector.OutcomeCanceled` |
| `ClassifyOpen` / `ClassifyClosed` | `codes.ResourceExhausted` | `selector.OutcomeRateLimited` |
| `ClassifyOpen` / `ClassifyClosed` | `codes.Unimplemented` | `selector.OutcomeUnsupported` |
| `ClassifyOpen` / `ClassifyClosed`（短命） | 其余错误码（含 `Unavailable` / `DeadlineExceeded` / `Internal` / `Unauthenticated` / `PermissionDenied`） | `selector.OutcomeNodeError` |
| `ClassifyClosed`（长命稳定流） | 其余错误码 | `selector.OutcomeObserved` |
| `ClassifyFailure` | `codes.InvalidArgument`、`codes.FailedPrecondition` | `stream.FailureFatal` |
| `ClassifyFailure` | `codes.Unauthenticated`、`codes.PermissionDenied`、`codes.Unimplemented` | `stream.FailureRejected` |
| `ClassifyFailure` | 其余错误码 | `stream.FailureRetryable` |

自定义健康分类器可通过 `WithClassifier(c stream.OutcomeClassifier)` 注入（`nil` 时回退 `DefaultClassifier()`）。

## 7. 端到端接线示例

下面展示如何把 `selector/balancer` 流式 Profile、`DrainNotifier`、`WatchDiscovery`、`stream/grpc.Opener`
与 `stream.Reconnector` 组装成完整的节点池长连接订阅管道：

```go
package example

import (
	"context"
	"time"

	stdgrpc "google.golang.org/grpc"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
	kratosselector "github.com/AloneAtWar/oh-my-rpckit/selector/kratos"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
	grpcstream "github.com/AloneAtWar/oh-my-rpckit/stream/grpc"
)

func runPoolStream(ctx context.Context, discovery /* registry.Discovery */ any) error {
	// 1. 流式均衡器 + 选择器 + 拓扑下线通知器。
	b := balancer.New(balancer.StreamOptions(balancer.StreamProfileConfig{})...)
	sel := selector.NewDefaultSelector(b)
	drain := selector.NewDrainNotifier(sel)
	_ = discovery
	// 生产环境由 WatchDiscovery(ctx, discovery, "my-stream", drain, kratosselector.WithSchemes("grpc", "grpcs")) 驱动拓扑。
	_ = kratosselector.WithSchemes

	// 2. gRPC 建流器（零后台协程、无 Close）：只写协议握手与收帧循环。
	opener, err := grpcstream.NewOpener[uint64, []byte]("my-stream",
		grpcstream.OpenSpec[uint64, []byte]{
			Operation: "mystream.Subscribe",
			Method:    "Subscribe",
			Handshake: func(streamCtx context.Context, conn *stdgrpc.ClientConn, node selector.Node, fromHeight uint64) (grpcstream.StreamSpec[[]byte], error) {
				// 在 conn 上发起具体 protobuf 双向流并发送首帧订阅请求。
				_ = fromHeight
				_ = grpcstream.RedactEndpoint(node.Address()) // 构造业务 StreamError 时脱敏
				return grpcstream.StreamSpec[[]byte]{
					// CloseSend: raw.CloseSend, // 由 stream 运行时在 sendMu 内统一串行调用
					Pump: func(ctx context.Context, p stream.Pump[[]byte]) error {
						// 收到数据帧：p.SignalActivity() -> 解码 -> p.Health().MarkHealthy()
						//             -> p.Health().ReportHeight(h) -> p.Deliver(payload)
						// 收到服务端 Ping：p.Send(回送Pong) -> p.Health().MarkHealthy()
						<-ctx.Done()
						return nil
					},
				}, nil
			},
		},
		grpcstream.WithSelector(sel),
		grpcstream.WithStableThreshold(10*time.Second),
		grpcstream.WithHeightReportInterval(time.Second),
		grpcstream.WithIdleTimeout(30*time.Second),
	)
	if err != nil {
		return err
	}

	// 3. 重连与 Drain 切换器（无状态，可被多条订阅流并发复用）。
	rcCfg := stream.DefaultReconnectConfig()
	rcCfg.DrainWatcher = drain
	rcCfg.DrainGrace = 2 * time.Second
	rcCfg.Classifier = grpcstream.DefaultClassifier()
	rc, err := stream.NewReconnector[stream.Stream[[]byte]](rcCfg)
	if err != nil {
		return err
	}

	var nextHeight uint64
	return rc.Run(ctx, stream.ReconnectHandler[stream.Stream[[]byte]]{
		Open: func(ctx context.Context) (stream.Stream[[]byte], error) {
			return opener.Open(ctx, nextHeight)
		},
		Consume: func(ctx context.Context, s stream.Stream[[]byte]) (int, error) {
			received := 0
			for {
				item, err := s.Recv(ctx)
				if err != nil {
					return received, err
				}
				_ = item
				nextHeight++
				received++
			}
		},
	})
}
```

### 下游 SDK 迁移建议

- **哨兵错误直接做别名**：将既有 SDK 的 `ErrStreamClosed` / `ErrIdleTimeout` / `ErrConcurrentRecv` 定义为
  `stream.ErrClosed` / `stream.ErrIdleTimeout` / `stream.ErrConcurrentRecv` 的变量别名，既零破坏保持
  `errors.Is` 兼容，又无需在 `stream.Stream[T]` 外再包一层转发壳，且与 `Reconnector` 的 `OnError` 过滤一致。
- **多流客户端联动停摆**：像 Hyperliquid 这样并发维护多条流（`trades` / `orders` / `events`）的客户端，
  只需共享同一个 `Reconnector` 实例并在各协程调用 `if err := rc.Run(runCtx, ...); err != nil { cancel() }`，
  任一条流触发 `FailureFatal` / 直连拒绝 / `ErrAllNodesRejected` 时即取消共享 `runCtx` 带动所有流停止。
- **自定义错误脱敏**：在 `HandshakeFunc` 中为 `WrapTerminal` 构造业务 `StreamError` 时，使用
  `grpcstream.RedactEndpoint(node.Address())` 避免把 URL 凭据带进错误文本。

## 8. 验证命令

```bash
go test -race -count=1 ./stream/...
go test -race -count=5 ./stream/...
golangci-lint run ./stream/...
```

`stream/boundary_test.go` 与 `stream/grpc/boundary_test.go` 在 `go test` 中重复核对 `depguard` 边界与
`Opener` 零关闭契约；`stream/grpc/loopback_test.go`、`pool_test.go`、`client_test.go` 与
`lifecycle_test.go` 基于真实本地 TCP 双向 gRPC 流验证心跳、背压、熔断、拓扑摘除与凭据隔离。
