# 节点选择底座（`selector`）：异构节点池的选点契约与 Kratos 适配

本文说明如何用顶层包 `selector` 为区块链节点池做节点选择：谁来维护节点拓扑、一次选点如何表达意图、
调用结果如何回灌，以及四条链的 HTTP SDK、两条 gRPC Streaming SDK 与它们的 hybrid 客户端怎样经
`WithSelector` 接入。`selector` 只依赖 Go 标准库，
不认识 Kratos、`registry` 或任何链；与 Kratos 生态的对接全部收在子包 `selector/kratos`，与各链 SDK、
`jsonrpc`、扫链器、下游 RPC Proxy 的组合只发生在应用组装处。

## 1. 它解决什么问题

Kratos 自带的 `selector` 面向同质化的无状态微服务：实例之间可以互换，失败基本等于宕机。区块链节点池
不是这样：

- 节点是异构的：有的只开了 `/jsonrpc`，有的支持 `debug_trace*`，有的是归档节点；
- 失败有很多种：限流（HTTP 429、JSON-RPC `-32005`）、缺块、方法不支持、调用方主动取消，都不该按
  「宕机」同一种方式罚分；
- 同一个调用要能钉在同一个节点上：状态读取的多次子 RPC 必须落在同一节点，才能得到一致的执行证据；
- 调用方常常在 SDK 之外就知道节点的好坏：主动探活、主动扫链的观测应该能回灌给选点，而不是靠下一次
  请求去试。

`selector` 把这些问题拆成两半。**选点的容器与契约**（节点快照、选项合并、过滤漏斗、`Peer`、`Outcome`）
由 `DefaultSelector` 统一实现；**均衡算法与节点画像**（轮询、平滑加权、延迟、熔断、按方法打分）属于
`Balancer` 实现。Kratos 已有的 `wrr`、`p2c`、`random` 经 `selector/kratos` 适配后可以直接用在这个容器
之下。

## 2. 核心契约

所有契约都在 `selector` 包内，类型之间只有依赖方向，没有实现耦合：

| 符号 | 职责 | 要点 |
| --- | --- | --- |
| `Node` | 选择器眼中的一个候选节点 | `ID()` 稳定唯一，用于 Pin、Exclude、监控与日志；`Address()` 才是真实拨号地址，可能含凭据；方法集合是 Kratos `selector.Node` 的超集。`NewNode` 构造静态节点 |
| `Rebalancer` | 接收全量节点拓扑 | `Apply(nodes)` 只表达成员变更，用 `nodes` 整体替换当前拓扑 |
| `Selector` | 选点器 = `Rebalancer` + `Select` | 不暴露 `Nodes()`，业务代码只能经 `Select` 取得节点，绕不过过滤与限流策略 |
| `Reporter` | 请求路径之外的带外反馈 | `Report(ctx, nodeID, op, info)` 让主动探活、主动扫链不必经过一次 `Select` 就能回灌观测 |
| `Balancer` | 均衡算法与节点状态 | `Pick(ctx, req, nodes)` 必须并发安全；可以额外实现 `Rebalancer` 与 `Reporter`，`DefaultSelector` 会自动识别并转发 |
| `Builder` / `BalancerBuilder` | 构造 `Selector` / `Balancer` | `DefaultBuilder` 用后者构造前者 |
| `SelectOption` | 表达一次选点的意图 | `WithOperation` / `WithPin` / `WithExclude` / `WithFilter` / `WithAttr` / `WithAttrs`，见 §4 |
| `PickRequest` | 三层选项合并后的请求意图 | `Operation`、`PinNodeID`、`Exclude`、`Attrs`，在单次 `Select` 内只读，原样交给过滤器与 `Balancer` |
| `NodeFilter` | 按请求意图筛掉本轮不该参与的节点 | 纯函数，不阻塞、不做 I/O；`FilterFunc` 保留满足谓词的节点，`PreferFilter` 表达软偏好 |
| `Outcome` | 一次调用的结构化结论 | 见下表 |
| `DoneInfo` / `DoneFunc` | 调用结束后回传给 `Balancer` | `Err`、`Outcome`、可选的 `Duration` / `RetryAfter` / `ReplyMD` / `Attrs` |
| `Peer` | 当前调用分支命中的节点 | 原子读写，供外层中间件经 `FromPeerContext` 读取，见 §7 |
| `AttrKey[T]` / `Attrs` | 协议或链专属的路由属性 | 编译期类型安全，零值无分配；键用包级变量定义，如 `var KeyArchive = selector.NewAttrKey[bool]("evm.archive")` |
| `StreamEvent` 与 `KeyStream*` 属性键 | 长连接两阶段生命周期的通用词汇 | `StreamEventOpened` / `Healthy` / `Closed` 经 `KeyStreamEvent` 回灌，`KeyStreamID`、`KeyStreamAliveDuration`、`KeyStreamObservedHeight`、`KeyStreamShortLived` 携带流 ID、存活时长、观测高度与是否短命；`NextStreamID()` 产出全局单调的流 ID，零分配，见 §5.6 |
| `DrainNotifier` / `DrainWatcher` | 把拓扑摘除翻译成「节点下线」通知的 `Rebalancer` 中间层及其只读消费契约 | `DrainNotifier` 包着任意下游 `Rebalancer`，零协程：`Apply` 做集合差，新加入或回归的节点换一个新 channel，消失的节点关闭其 `Drained(nodeID)` channel——关闭一定发生在下游 `Apply` 返回之后，被唤醒的重连不会再选中刚摘除的节点；`IsActive` 报告节点是否在最新拓扑中。`DrainWatcher` 抽取其只读方法集供 `stream.Reconnector` 等重连循环消费，见 §5.6 与 [docs/stream.md](stream.md) |

`Outcome` 由调用方在 `DoneInfo` 中回传，让 `Balancer` 区分节点故障、限流、缺块与调用方取消：

| `Outcome` | 含义 | 约定的处理方式 |
| --- | --- | --- |
| `OutcomeAuto` | 零值：调用方没有给出结论 | `Balancer` 按 `DoneInfo.Err` 自行推断 |
| `OutcomeSuccess` | 节点正常响应，包括合约 revert 等业务错误 | 不罚分 |
| `OutcomeCanceled` | 调用方取消，或 Hedge 的慢分支被取消 | 不罚分 |
| `OutcomeNodeError` | 节点故障、超时、5xx、Batch 内嵌的节点错误 | 罚分 |
| `OutcomeRateLimited` | 节点限流 | 罚分并进入冷却，`RetryAfter` 可携带冷却时长 |
| `OutcomeDataUnavailable` | 节点健康但当前给不出这份数据视图（缺块、状态已裁剪、尚未追上） | 不按宕机重罚；`selector/balancer` 只按缺数据率软降权（§2.1），外层可换节点重试 |
| `OutcomeUnsupported` | 节点不支持该 Operation 或能力 | 只按维度降权，不误杀整机 |
| `OutcomeObserved` | 纯观测反馈（如带外水位探活、被动块高更新） | 仅更新自定义状态，不采样延迟/错误率/缺数据率，不改变连续失败、冷却与熔断状态 |

选不出节点时错误链里一定有哨兵，调用方按需取用：

| 符号 | 用途 |
| --- | --- |
| `ErrNoAvailable` | 本轮没有可用节点。`DefaultSelector` 与 `Balancer` 的不可用错误都包装它，统一用 `errors.Is(err, selector.ErrNoAvailable)` 判定 |
| `*UnavailableError` | 结构化原因：`Reason` 说明候选集在哪一步归零（`ReasonEmptyPool` / `ReasonAllExcluded` / `ReasonAllFiltered` / `ReasonRateLimited` / `ReasonCircuitOpen`），`RetryAfter` 与 `Detail` 供外层决定重试、退避还是回传；用 `errors.As` 取出 |
| `ErrPinnedNodeUnavailable` | `WithPin` 指定的节点被拦截。除「节点不在池中」只带这一个哨兵外，其余拦截的错误链同时保留 `*UnavailableError`，因此也满足 `errors.Is(err, ErrNoAvailable)` |

### 2.1 `selector/balancer` 怎么用这些结论

`selector/balancer.Balancer` 按节点与 Operation 维护延迟、错误率与缺数据率的 EWMA。一次选点先做健康门禁
（冷却、熔断、能力黑名单、并发上限），再给通过门禁的候选打分，分数最低的当选：

```text
分数 = 延迟 × (1 + 节点并发) × (1 + 错误率×4) × (1 + 缺数据率×4) × (1 + 节点级罚分×4) ÷ 权重
```

- **没有延迟样本的节点按探索基线参与比较**：同一次选点里通过门禁、已有延迟样本的候选的延迟中位数（偶数个
  取中间两个的平均），一个都没有时回退到 50ms。新入池的节点总有机会被探测一次，但不会永久压过比 50ms 慢的
  健康节点——基线写死 50ms 时，秒回 `null`（因而永远没有延迟样本）的坏节点会永久优于 80–200ms 的健康节点。
- **打平手按「最久未被选中」轮转**：每个 Operation 记下最近一次当选的单调序号，分数相同时从未被选中的优先、
  其次序号最小的。轮转不依赖墙钟，冻结时钟下同样确定；`[坏节点, 健康节点]` 这样的入池顺序不再饿死健康节点，
  冷启动的并发请求仍按在途数均匀分散。
- **`OutcomeDataUnavailable` 只软降权**：缺数据率升到 1、成功按 EWMA 衰减回 0，只放大分数；不采样延迟、不累计
  连续失败、不熔断也不冷却。持续回 `null` 的节点稳定排在健康节点之后；全池都回 `null`（追链头时区块还没出）
  时所有节点照常轮转调度。
- **`OutcomeObserved` 纯观测更新（Issue #81）**：仅执行 `WithStateUpdater` 更新 `CustomState`，不采样延迟、
  错误率与缺数据率，不清零连续失败、节点级罚分/故障或关闭半开熔断；带外 `Report` 传入非空或空 Operation
  均不创建 `state.ops` 槽位，带内 `DoneFunc` 正常释放并发计数（含 `halfInflight`）。适合后台水位探活或
  `ResultInspector` 被动刷新节点视图画像，与健康/熔断记账解耦。

**候选集门禁组合与分层视野（Issue #81）。** `WithCandidateGate` 保持单槽注入，串联多个门禁经
`balancer.ChainCandidateGates(gates...)` 组合（跳过 `nil`，遇错或空候选即短路并补齐 `ReasonAllFiltered`）。
`WatermarkGateConfig.BypassKey` 允许携带指定布尔属性且值为 `true` 的请求（如经 `WithPin` 发起的定向探活）
跳过水位过滤，避免冷启动或掉队恢复中的节点被门禁自身锁死（仍受基础熔断与冷却门禁约束）。注意
`TieredBalancer` 按层级切片分别调用 `inner.Pick`，`NewWatermarkGate` 的 `MaxLag` 只在同层内比较——
若 Tier 0 整体滞后于 Tier 1，不带绝对目标水位不会触发跨层溢流；需要跨层比较相对水位再按层收窄时，请在
单个 `Balancer` 上经 `ChainCandidateGates` 将 `NewWatermarkGate` 排在自定义分层门禁之前。

**节点级带外反馈：`Report(ctx, nodeID, "", info)`。** 有些观测属于节点本身而不是某个 RPC method，典型的是 EVM
拉块阶段的同节点视图不一致（[docs/evm-dialects-and-rpc.md](evm-dialects-and-rpc.md) §1.4）。`*Balancer` 约定
带外 `Report` 传入空 Operation 时按节点级反馈记账，它不创建任何 Operation 的统计，与 `WithMaxTrackedOps` 溢出
用的空桶严格隔离（`Pick` 时 `Operation` 为空的带内记账仍是 Operation 级的）：

| 节点级结论 | 效果 |
| --- | --- |
| `OutcomeNodeError`（或 `OutcomeAuto` 带非取消的 `Err`） | 节点级罚分加一（上限 4），按 `WithCircuitOpenDuration`（默认 30s）半衰期指数衰减，放大该节点**全部** Operation 的分数：一次故障就是 5 倍，健康节点下一次选点立刻接管，偶发的错配一两分钟后自然衰减回去。同时累计节点级连续故障数：不被单个 Operation 的成功清零，静默超过熔断时长归零，达到 `WithCircuitThreshold`（默认 5）时熔断，再按 HalfOpen 探测恢复 |
| `OutcomeSuccess` | 罚分、节点级连续故障数、Operation 级连续失败数与冷却退避全部清零，HalfOpen 收回 Closed |
| `OutcomeRateLimited` | 与 Operation 级限流走同一套节点冷却 |
| `OutcomeCanceled` / `OutcomeDataUnavailable` / `OutcomeUnsupported` / `OutcomeObserved` | 没有节点级健康语义，什么都不记（`WithStateUpdater` 照常运行） |

`WithStateUpdater` 对节点级反馈同样生效，它看到的 Operation 是空串。`Snapshot()` 暴露 `NodeSnapshot.NodePenalty`
（快照时刻已结算）与 `NodeFaults`，`OpSnapshot.UnavailableRate` 是各 Operation 的缺数据率。`TieredBalancer`
原样转发 `Report`，节点级反馈经它到达内部 Balancer 时语义不变。

**可插拔打分（Issue #56）。** 健康门禁之后的打分不再是写死的公式：`WithScoreFunc(fn)` 注入 `ScoreFunc`，
`commitPick` 对每个通过门禁的候选组装一份 `ScoreInput`（`Node`、`Operation`、`Weight`、`Inflight`、
`OpInflight`、`Latency`、`LatencySamples`、`ErrorRate`、`UnavailableRate`、`NodePenalty`、`ExplorationBase`
与 `CustomState`）交给它，分数最低者当选；不注入时走 `DefaultScore`，公式与上面完全一致（零分配路径不变）。
`ScoreFunc` 返回 NaN 或 ±Inf 时按 `math.MaxFloat64` 参与比较——该节点仍可被选中，一个坏掉的打分函数不会让
`Pick` 直接失败。`ScoreInput.Latency` 在 `LatencySamples == 0` 时是 0 而不是探索基线：自定义打分在这种
情况下要自己改用 `ExplorationBase`（`DefaultScore` 已经这么处理，可以直接以它为基础再缩放）。

**流式 Profile（`selector/balancer/stream.go`，Issue #56）。** 长连接的选点回调只在握手期间计入在途数，
一条流可以存活数小时，在途数反映不了节点负载。`balancer.StreamOptions(balancer.StreamProfileConfig{})`
一次性装上两件套：

- `NewStreamStateUpdater`：消费 §5.6 的流事件，把节点流画像维护成**不可变**的 `*StreamState`
  （`ActiveStreams`、握手耗时 EWMA、短命断流率 EWMA、`ObservedHeight`，活跃流集合写时复制），放进
  `CustomState` 槽位；读到它的 `NodeFilter`、`ScoreFunc` 与 `Snapshot` 可以安全地长期持有引用。
  短命断流率一条流只在 `Closed` 时采样一次（`KeyStreamShortLived` 为真记 1，否则记 0），`Healthy` 不采样，
  重复的 `Closed` 幂等：确认健康后立刻闪断的节点断流率会升到 1，而不是被健康样本稀释。
- `NewStreamScoreFunc`：按 `(1 + 活跃流数) × (1 + 短命断流率×4) × (1 + 错误率×4) × (1 + 节点级罚分×4)
  × 握手因子 ÷ 权重` 打分，握手因子是 `1 + min(握手耗时, 5s)×0.25`。Least-Connections、短命断流率与
  节点罚分主导选点，而不是微秒级的 RTT 差异。

`Balancer` 只有一个 `CustomState` 槽位，流式 Profile 独占它：需要并存别的自定义状态时自行实现
`StateUpdater`，不要再叠加一个 updater。`StreamObservedHeight(view)` 读取节点当前的观测高度，可直接
作为 `NewWatermarkGate` 的 `Read`。

## 3. 职责红线：`Apply` 与 `Report` / `DoneFunc`

两条回灌通道管的事不同，混用会让 `Balancer` 丢掉它为节点累积的画像：

| 通道 | 表达什么 | 何时调用 | 不要用它做什么 |
| --- | --- | --- | --- |
| `Apply`（`Rebalancer`） | 拓扑与成员变更 | 服务发现推送新快照、静态配置增删节点、节点的能力标签变化 | 不要为了让某个节点「暂时不选」而反复 `Apply` 一份改写过的列表 |
| `DoneFunc` | 一次请求路径上的结果 | `Select` 返回的 `done` 在本次调用结束后恰好调用一次 | 不要漏调，也不要调两次；`DefaultSelector` 对 `done` 零包装 |
| `Reporter.Report` | 请求路径之外的观测 | 主动探活、主动扫链、运维摘流，按 `Node.ID()` 与操作名回灌；观测属于节点本身而不是某个操作时传空操作名（`selector/balancer` 按节点级反馈记账，见 §2.1） | 不要为了回灌一次观测去改写成员列表 |

原因很直接：`Apply` 是「成员变了」的信号。Kratos 自带的 `selector.Default.Apply` 每次都重建全部
`WeightedNode`，把延迟与成功率统计清零；`selector/kratos` 的适配器虽然会按指纹做增量 diff 来保住未变
节点的统计，但一个自定义 `Balancer` 完全有理由在 `Apply` 时重置状态。节点健康变化属于运行期观测，
走 `DoneFunc` 或 `Report`，`Balancer` 自己决定降权、冷却还是熔断；只有节点真的加入、下线，或者它的
能力标签变了，才调用 `Apply`。

## 4. 三层选项与选点漏斗

`SelectOption` 有三种用法，`DefaultSelector.Select` 按「全局默认 → Context 透传 → 显式传入」的顺序依次
应用，后应用的覆盖先应用的：

```go
// 1. 全局默认：构造时给出，优先级最低。
archived := func(n selector.Node) bool { return n.Metadata()["archive"] == "true" }
sel := selector.NewDefaultSelector(balancer, selector.WithFilter(selector.FilterFunc(archived)))

// 2. Context 透传：外层中间件把意图挂到 context 上，内层不必显式传参。
ctx = selector.WithContextOptions(ctx, selector.WithOperation("eth_getBlockByNumber"))

// 3. 显式传入：本次调用自己的意图，优先级最高。
node, done, err := sel.Select(ctx, selector.WithExclude(lastNodeID))
```

合并规则因选项而异：`WithOperation` 与 `WithPin` 是覆盖（`WithPin("")` 清除继承来的 Pin），
`WithExclude` 与 `WithFilter` 是追加，`WithAttr` 同键覆盖。`WithContextOptions` 存入的选项切片是
不可变的写时复制，并发的 Hedge 分支各自派生子 context 时没有数据竞争。

不带 Pin 的一次 `Select` 依次经过：

```text
节点快照 ──Exclude──▶ 候选集 ──NodeFilter（按追加顺序）──▶ 候选集 ──Balancer.Pick──▶ 选中节点 ──▶ 写入 Peer
   │                    │                                        │
   └─ 为空：ReasonEmptyPool  └─ 归零：ReasonAllExcluded            └─ 归零：ReasonAllFiltered
```

过滤器执行在 `Balancer.Pick` 之前，看不到哪些节点正处于限流冷却或熔断，因此冷却与熔断属于 `Balancer`，
不能放进过滤器。需要「优先 A、A 全部不可用时溢流到 B」时，用 `PreferFilter` 表达静态偏好，或者实现
`Balancer`。

带 Pin 的路径见 §6。`DefaultSelector` 对 `Balancer.Pick` 给出的 `DoneFunc` 不做任何包装：没有
`sync.Once`、不自动计时、不做 nil 兜底，保持选点热路径零额外分配；幂等与状态保护由有状态的
`Balancer` 在内部自行处理。

## 5. 接入方式：推模式三段式管道

拓扑由调用方在 SDK 外部维护，推送给一个 `Selector`；SDK 只持有这个 `Selector`，每次调用向它要节点：

```text
registry.Discovery ─▶ selector/kratos.WatchDiscovery ─▶ [可选：探活 / 能力过滤中间层] ─▶ DefaultSelector ─▶ SDK.WithSelector(sel)
静态节点池 ───────────────────────────────────────────────────────────────────────────────▶ DefaultSelector ─▶ SDK.WithSelector(sel)
```

### 5.1 HTTP SDK 的三种通道模式

`chain/btc/sdk/impl`、`chain/evm/sdk/impl`、`chain/solana/sdk/impl` 与 `chain/hyperliquid/sdk/impl` 的
构造器只有三种通道模式，自身都不启动后台协程，也没有 `Close`：

| 模式 | 触发条件 | `endpoint` 的含义 | 命中节点 |
| --- | --- | --- | --- |
| 单节点直连 | 既没有 `WithSelector` 也没有 `WithJSONRPCClient` | 节点地址，构造期校验（空白报 `jsonrpc.ErrEmptyEndpoint`，缺协议 / 协议不支持 / 缺主机同样报错），每次调用都拨它 | ID 为 `"direct"` 的静态节点，同样写入 `Peer` |
| 外部 selector | 传入 `WithSelector(sel)` | 逻辑标识，可以为空、不会被拨号 | 每个请求经 `sel.Select` 选出，以 JSON-RPC method 作为 `Operation` |
| 外部 jsonrpc.Client | 传入 `WithJSONRPCClient(c)` | 逻辑标识（TRON 的 `/wallet/*` 另用它或 `c` 自带的 selector 求节点地址） | 由 `c` 决定：`c` 是 `*jsonrpc.HTTPClient` 且带 `WithSelector` 时，选点与 `Peer` 的行为同上一行 |

- `WithSelector(nil)` 与 `WithJSONRPCClient(nil)` 都是构造期配置错误，构造器直接返回错误；多次传入以
  最后一次为准。
- 四个 SDK 的全部 JSON-RPC 请求都经顶层 `jsonrpc.Client` 发出（见 `docs/jsonrpc.md`）：选点、节点级
  中间件、传输、错误分类与回灌 `DoneFunc` 都发生在 `jsonrpc.HTTPClient` 内部。SDK 只负责以 method 为
  `Operation`、在调用结束时恰好回灌一次带归一化 `Outcome` 的 `DoneFunc`。
- 直连模式没有 `DoneFunc`，也就没有 `ReplyMD` 回灌。旧的 `WithReplyMD` / `WithReplyMetadata` /
  `WithRPCFactory` 已删除：需要应答的元数据或属性时，用 `jsonrpc.WithResultInspector`（经各 SDK 的
  `WithJSONRPCOptions` 传入），它给出的 `Attrs` 与 `ReplyMD` 原样进入 `DoneInfo`。便捷模式已经预置了
  各链的空值治理检视器（`<chain>sdk.NewResultInspector()`：语义上可空的 `null` 只记 `OutcomeDataUnavailable`，
  不采样延迟也不罚分），传入自己的检视器会整体替换它，见 `docs/jsonrpc.md` §4.5 与 §8。
- 两条 gRPC Streaming SDK（`chain/solana/sdk/geyser/impl`、`chain/hyperliquid/sdk/streaming/impl`）同样是
  「直连 / 外部 selector」两种模式，但长连接的生命周期与回灌节奏不同，见 §5.6。

### 5.2 服务发现管道

```go
sel := (&selector.DefaultBuilder{
	Balancer: kratosselector.FromKratosBuilder(wrr.NewBuilder()),
}).Build()

// 阻塞到首轮节点就绪才返回；之后实例变更在后台持续推给 sel，watcher 失效时自动重建。
// ctx 的生命周期由应用决定：ctx 结束监听才结束。
if err := kratosselector.WatchDiscovery(ctx, discovery, "eth-rpc", sel,
	kratosselector.WithSchemes("http", "https"),
); err != nil {
	return err
}

cli, err := evmclient.NewClient(evm.Ethereum,
	evmclient.WithEndpoint("eth-rpc"), // 只是逻辑标识，真实节点来自 sel
	evmclient.WithSdkOptions(evmsdkimpl.WithSelector(sel)),
)
```

三段的分工：`WatchDiscovery` 负责「实例 → 节点」（scheme 过滤、`Node.ID()` 派生、空列表处理与自愈
重建，见 §8.3）；`DefaultSelector` 负责选项合并与过滤漏斗；`jsonrpc.HTTPClient` 负责以 method 为
`Operation` 选点、在调用结束时恰好回灌一次带归一化 `Outcome` 的 `DoneFunc`，SDK 只是把 selector 经
`WithSelector` 交给它。拓扑如何变化，SDK 毫无感知。

### 5.3 静态节点池

没有注册中心时，直接把配置里的节点 `Apply` 给 selector。节点 ID 用配置里的逻辑名，不要用可能带
API Key 的地址：

```go
var nodes []selector.Node
for _, n := range cfg.Nodes { // Name、URL 与 Archived 来自配置
	node, err := selector.NewNode(n.Name, "https", n.URL,
		selector.WithMetadata(map[string]string{"archive": strconv.FormatBool(n.Archived)}))
	if err != nil {
		return err
	}
	nodes = append(nodes, node)
}
sel := (&selector.DefaultBuilder{Balancer: kratosselector.FromKratosBuilder(p2c.NewBuilder())}).Build()
sel.Apply(nodes) // 只有节点增删或能力标签变化时才再次 Apply

// 能力路由：只有归档节点参与需要历史状态的调用。
ctx = selector.WithContextOptions(ctx, selector.WithFilter(selector.FilterFunc(func(n selector.Node) bool {
	return n.Metadata()["archive"] == "true"
})))
```

### 5.4 共享同一个 `Selector`

主动扫链与下游 RPC Proxy 需要同一份上游节点池与健康画像时，把同一个 `Selector` 实例交给两边。拓扑
只 `Apply` 一次，两边立刻生效；任何一边的调用结果都回灌到同一个 `Balancer`：

```go
scannerSDK, err := evmsdkimpl.NewEvmSdk(evm.Ethereum, "scanner", evmsdkimpl.WithSelector(sel))
proxySDK, err := evmsdkimpl.NewEvmSdk(evm.Ethereum, "proxy", evmsdkimpl.WithSelector(sel))
```

`DefaultSelector` 自身零协程，可以被任意多个调用方共享。带后台协程的自定义 `Balancer`（例如自己做
主动探活）由它的构造方管理生命周期；`DefaultSelector` 不提供 `Close()`，就是为了不让调用方误以为
选择器持有需要关闭的资源。

### 5.5 可选的中间层

「探活 / 能力过滤中间层」不是 `selector` 的内置概念，按需要用现成的契约拼出来：

- **静态能力过滤**：`NodeFilter`（§5.3），零成本，要求能力以 `Metadata` 标签的形式带在节点上；
- **带外探活**：探活协程经 `Reporter.Report(ctx, nodeID, op, selector.DoneInfo{Outcome: ...})` 回灌，
  不碰成员列表，适合 `Balancer` 自己实现了冷却或熔断的场合；
- **拓扑闸门**：一个包着 `Rebalancer` 的中间层，在 `Apply` 里只把探活通过的节点转发给下游，适合
  「没通过探活的节点根本不该进入候选集」的场合。它仍然是纯 `Apply` 驱动，探活协程归它自己管。

```go
// Gate 把探活通过的节点转发给下游，其余节点不进入候选集。它只做转发，不启动协程。
type Gate struct {
	downstream selector.Rebalancer
	healthy    func(selector.Node) bool
}

func (g *Gate) Apply(nodes []selector.Node) {
	passed := make([]selector.Node, 0, len(nodes))
	for _, node := range nodes {
		if g.healthy(node) {
			passed = append(passed, node)
		}
	}
	g.downstream.Apply(passed)
}

// WatchDiscovery(ctx, discovery, "eth-rpc", &Gate{downstream: sel, healthy: prober.IsHealthy}, ...)
```

### 5.6 gRPC Streaming SDK 与 hybrid 客户端

`chain/solana/sdk/geyser/impl` 与 `chain/hyperliquid/sdk/streaming/impl` 只有两种模式：不传 `WithSelector`
是直连（拨 `endpoint`），传入 `WithSelector(sel)` 后每次订阅以 gRPC 方法名作为 `Operation` 经它选点，
`endpoint` 只是逻辑标识。`WithSelector(nil)` 是构造期配置错误。SDK 自身零后台协程，**不再托管服务
发现**：旧的 `WithDiscovery` / `WithSelectorBuilder` 已删除，节点监听由调用方经 `kratosselector.WatchDiscovery`
在外部完成，scheme 过滤（`grpc` / `grpcs`）也随之交给调用方。

长连接与 HTTP 请求的差别在于回灌节奏：HTTP 请求只有一次 `done`，一条流则要经历握手、确认健康、运行期
水位与终止四个阶段。两条 Streaming SDK 按统一的两阶段生命周期回灌：

| 阶段 | 回灌 | 结论 |
| --- | --- | --- |
| 建流失败（拨号、NewStream、发送订阅请求报错） | 带内 `done` 恰好一次，`Duration` 为建流耗时 | 调用方 ctx 已结束 → `OutcomeCanceled`；`ResourceExhausted` → `OutcomeRateLimited`；`Unimplemented` → `OutcomeUnsupported`；其余 → `OutcomeNodeError` |
| 握手完成（订阅请求已发出） | 带内 `done` 恰好一次，`Duration` 为握手耗时，`Attrs` 带 `KeyStreamEvent=Opened` 与 `KeyStreamID` | `OutcomeObserved`：只更新自定义状态（活跃流数、握手耗时），不采样延迟也不罚分 |
| 首次确认健康（Geyser 收到首个区块或应答 Ping / Hyperliquid 收到首个有效数据或 Pong） | 带外 `Report(nodeID, method, …)`，`Attrs` 带 `Healthy` 与 `KeyStreamID` | `OutcomeSuccess`，每条流恰好一次 |
| 运行期高度前进 | 带外 `Report(nodeID, "", …)`，`Attrs` 带 `KeyStreamObservedHeight`，按 `WithHeightReportInterval`（默认 1s）节流 | `OutcomeObserved`（节点级，纯观测） |
| 流终止 | 带外 `Report`，`Attrs` 带 `Closed`、`KeyStreamID`、`KeyStreamAliveDuration` 与 `KeyStreamShortLived` | 优雅关闭或调用方 ctx 结束 → `OutcomeObserved`；`ResourceExhausted` → `OutcomeRateLimited`；`Unimplemented` → `OutcomeUnsupported`；短命异常断流 → 操作级 `OutcomeNodeError`，再补一次节点级 `OutcomeNodeError`；长命稳定流断开 → `OutcomeObserved` |

「稳定」由 `WithStableThreshold`（默认 10s）定义：流已确认健康且存活不短于它之后的断流才算长命稳定流，
不因一次服务端重启误熔断节点；小于等于 0 时只要确认过健康即视为稳定。带外回灌通道默认就是注入的
selector（它实现了 `Reporter` 时），`WithReporter` 可显式替换或传 nil 关闭。

```go
import (
    "github.com/AloneAtWar/oh-my-rpckit/selector"
    "github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
    kratosselector "github.com/AloneAtWar/oh-my-rpckit/selector/kratos"
    geyserimpl "github.com/AloneAtWar/oh-my-blockchain/chain/solana/sdk/geyser/impl"
    solanahybrid "github.com/AloneAtWar/oh-my-blockchain/chain/solana/client/hybrid"
)

// 流式 Profile：按活跃流数（Least-Connections）、短命断流率与握手耗时打分。
b := balancer.New(balancer.StreamOptions(balancer.StreamProfileConfig{})...)
sel := selector.NewDefaultSelector(b)

// 拓扑一律经 DrainNotifier 推送：它把拓扑原样转发给 sel，并把节点摘除翻译成下线通知。
drain := selector.NewDrainNotifier(sel)
if err := kratosselector.WatchDiscovery(ctx, discovery, "solana-geyser", drain,
    kratosselector.WithSchemes("grpc", "grpcs"), // scheme 过滤是调用方的事
); err != nil {
    return err
}

sub, err := geyserimpl.New("solana-geyser",
    geyserimpl.WithSelector(sel),
    geyserimpl.WithStableThreshold(10*time.Second),
    geyserimpl.WithHeightReportInterval(time.Second),
)

// hybrid 客户端每次订阅以独立的 Peer 读取命中节点；失败时经 WithExclude 避开它换点重连。
hybrid, err := solanahybrid.New(reader, sub,
    solanahybrid.WithDrainWatcher(drain),
    solanahybrid.WithDrainGrace(2*time.Second),
)
```

**hybrid 客户端的重连语义。** `chain/solana/client/hybrid` 与 `chain/hyperliquid/client/hybrid` 的重连
循环（各自的 `reconnect.go`）每次订阅都预注入一个新的 `Peer`，并经 `selector.WithContextOptions` 把本轮
排除集以 `WithExclude` 透传给 selector；只有订阅器把 selector 选出的节点写回 `Peer` 时才按「节点池」处置，
直连模式或自定义订阅器不写 `Peer` 时行为与以前一致（`InvalidArgument` / `FailedPrecondition` 立刻停止）。

| 场景 | 处置 |
| --- | --- |
| 命中节点建流失败或短命断流（未达 `WithReconnectStableAfter`） | 节点加入本轮排除集，下一次订阅避开它；`ReasonAllExcluded` 清空排除集从头再来 |
| 稳定运行过的流断开 | 清空排除集、重置退避（节点拒绝除外：它不会自愈） |
| selector 返回 `ReasonRateLimited` | 退避至少等到 `RetryAfter` |
| 节点拒绝（`Unauthenticated` / `PermissionDenied` / `Unimplemented`） | 节点池里只排除该节点继续换点；直连模式或整轮排除后剩下的只有拒绝时停止 |
| `InvalidArgument` / `FailedPrecondition` | 客户端自己的参数错误，立即停止 |

`WithDrainWatcher(drain)` 注入 `DrainNotifier`（或任何实现 `Drained` / `IsActive` 的窄接口）：命中节点被
拓扑摘除时，后台循环优雅关闭当前流并立即换点，不记录 `LastStreamError`、不排除节点、不叠加退避；
Hyperliquid 的每条订阅流从各自的下一个高度续订。摘除前已经稳定运行的流（同 `WithReconnectStableAfter`
的判定）顺带清空排除集、重置退避，数小时前的旧排除集与旧退避不会遗留到后续重连里。`WithDrainGrace`
（默认 0）给一个二次确认窗口：等待这么久后节点又回到拓扑里（`IsActive` 为真）说明只是瞬时的拓扑抖动，
忽略本次通知继续使用当前流；宽限期内流自己报错退出则按故障处理，不会被当成摘除。`Client.Close` 会等
这条流的下线监听退出后才返回，不留残留协程。

`DrainNotifier.Apply` 分三个阶段：先给新上线或回归的节点换上新 channel，再在锁外把拓扑转发给下游
selector，最后才关闭并摘除下线节点的 channel。下线通知因此一定晚于 selector 的拓扑切换——被通知
唤醒的重连随即重新选点，不会再命中刚摘除的节点；下游 `Apply` 期间反向查询 `Drained` / `IsActive`
不会死锁；并发的 `Apply` 被串行化，通知表与下游看到的拓扑保持同一顺序。

## 6. 软 Pin 与 `ErrPinnedNodeUnavailable`

`WithPin(nodeID)` 要求固定打到某个 `Node.ID()`。它是**软** Pin：被指定的节点仍然要经过 `Exclude`、
`NodeFilter` 与 `Balancer` 检查，任一环节拦截都返回包装 `ErrPinnedNodeUnavailable` 的错误，而不是
无视健康状态硬发过去。这样「同节点」与「换节点」两种需求都成立：节点健康时整段调用钉在同一节点上；
节点被冷却、熔断或已下线时立刻失败，由外层决定重开一轮。

| 情形 | 返回的错误 |
| --- | --- |
| 节点池为空 | 包装 `ErrPinnedNodeUnavailable` 与 `*UnavailableError{Reason: ReasonEmptyPool}` |
| 节点不在池中（已下线） | 包装 `ErrPinnedNodeUnavailable`，明细带节点 ID |
| 节点被本轮 `Exclude` 排除 | 包装 `ErrPinnedNodeUnavailable` 与 `*UnavailableError{Reason: ReasonAllExcluded}` |
| 节点被 `NodeFilter` 过滤 | 包装 `ErrPinnedNodeUnavailable` 与 `*UnavailableError{Reason: ReasonAllFiltered}` |
| `Balancer.Pick` 拒绝（冷却、熔断等） | 包装 `ErrPinnedNodeUnavailable` 与 `Balancer` 给出的原因 |

调用方统一用 `errors.Is(err, ErrPinnedNodeUnavailable)` 判定「是 Pin 被拦截」。除「节点不在池中」只带
这一个哨兵之外，其余拦截的错误链还保留底层的 `*UnavailableError`：`errors.As` 取出它的原因与
`RetryAfter`，`errors.Is(err, ErrNoAvailable)` 也成立。显式传入 `WithPin("")` 可以清除从 context
继承的 Pin。

### 6.1 固定会话：`jsonrpc.PinSession` 与 `DoPinned`

EVM SDK 的状态读取是这个契约的直接使用者，它把「同节点」的需求交给 `jsonrpc` 的固定会话实现（细节见
`docs/jsonrpc.md` §6）：

- `runStateRead` 以「固定到一个节点的会话」为单位执行一轮状态读取：`jsonrpc.PinSession` 懒绑定首次
  选中的节点，轮内的多次子请求（标签解析、`eth_call`、执行后确认）都经 `WithPin` 固定在它上面；
- 一轮失败后由 `jsonrpc.DoPinned` 重开一轮全新会话，并把上一轮失败的节点加入本轮的本地 `WithExclude`，
  让新会话尽量落到别的节点上：两节点池里滞后的节点在第二轮直接被跳过，不会因为内部重试被继续 Pin
  住（#57）。本地排除集只作用于传给这一轮的 ctx，调用方经 `WithContextOptions` 传入的 `Exclude` 在
  每一轮都严格保留；
- 被 Pin 的节点中途下线或被过滤时，错误以 `evmsdk.ErrStateReadUnstable` 包装并触发重开，与重试判定
  函数无关。

软 Pin 与跨节点策略的边界靠 `selector.WithPinGuard` 划分：`jsonrpc.WithPinSession` 在 ctx 上打上这个
守卫后，`selector/middleware` 的 `Failover` 与 `Hedge` 一律跳过（`selector.IsPinnedContext(ctx)` 为真），
原样调用 `next` 把真实错误交给外层的会话重试循环——否则换节点重试只会把「缺数据」「502」这类真实错误
换成 `ErrPinnedNodeUnavailable`。

Pin 命中时交给 `Balancer` 的候选集只有一个节点：有状态或轮询实现只做健康门禁与正常记账，绕开会污染
全局轮询权重的路径。

## 7. 并发安全的 `Peer`

`Peer` 保存当前调用分支命中的节点。`DefaultSelector` 在选点成功后调用 `SetNode`，读写都通过原子指针
完成，所以 Hedge 的多个并发分支同时读写同一个 `*Peer` 也没有数据竞争。

| 符号 | 行为 |
| --- | --- |
| `NewPeerContext(ctx, p)` | 返回携带 `p` 的 context，供选择器写入命中节点；`ctx` 为 nil 时回退到 `context.Background()` |
| `FromPeerContext(ctx)` | 返回 ctx 携带的 `*Peer`；未携带或携带的是 nil 时返回 `(nil, false)` |
| `(*Peer).SetNode(n)` | 原子替换当前节点，`n` 为 nil 时清空 |
| `(*Peer).Node()` | 当前命中的节点，尚未设置时返回 nil |

`Peer` 含有原子指针，零值可直接使用，但**必须以指针使用，不得复制**。用法是「调用前预注入、调用后
读取」：中间件在 `next` 返回之后才能读到命中节点，因为节点是在调用过程中由 selector 写入的。四条链
的 SDK 进入中间件链之前都会确保 ctx 携带 `Peer`，调用方预注入的 `Peer` 原样保留：

```go
peer := &selector.Peer{}
num, err := sdk.GetBlockNumber(selector.NewPeerContext(ctx, peer))
if node := peer.Node(); node != nil {
	log.Printf("served by %s", node.ID()) // 监控与日志一律用 Node.ID()，不要用可能含凭据的 Address()
}
```

`Transporter.Endpoint()` 始终是构造时传入的逻辑标识或直连配置；真实命中的节点只能经 `Peer` 读取。
两条 Streaming SDK 在 `WithSelector` 模式下同样把选中的节点写回调用方预注入的 `Peer`（直连模式是 ID 为
`"direct"` 的静态节点）；hybrid 客户端在订阅返回后读取它，据此决定失败时排除谁、下线时切换谁（§5.6）。
Hedge 的每个分支各持有自己的 `Peer`，外层据此读取在途分支的节点、经 `WithExclude` 让下一个分支
避开它。

## 8. `selector/kratos` 适配边界

`selector/kratos` 只做三件事：把 `registry.ServiceInstance` 转换成节点、把 Kratos 的 `Balancer` 接到
`selector.Balancer` 上、把 `registry.Discovery` 的实例变更推送给任意 `selector.Rebalancer`。它的非测试
代码只 import Go 标准库、顶层 `selector` 与 `go-kratos/kratos/v3`，不 import `chain`、`transport`、
`adapter` 等任何业务包：`.golangci.yml` 的 depguard 规则 `foundation-selector-kratos` 以 strict 白名单
强制，`boundary_test.go` 在 `go test` 中重复校验。顶层 `selector` 更窄，只允许 Go 标准库
（`foundation-selector`）。

### 8.1 实例到节点

`NewNodeFromInstance(scheme, address, ins)` 与 `WatchDiscovery` 共用同一套规则：

- `ins.ID` 去除首尾空白后非空时，唯一入选的 endpoint 直接透传 `ins.ID` 作为 `Node.ID()`；同一实例有
  多个 endpoint 入选时派生为「`ins.ID#短哈希`」，短哈希是 endpoint 的 sha256 前 6 字节；
- `ins.ID` 为空（注册中心漏填）时记一条 Warn，并以「URL 的 Host#短哈希」兜底，Host 天然剥离
  userinfo、路径与 query；
- `ins.Metadata` 在构造期克隆；`Metadata["weight"]` 是合法整数时成为 `InitialWeight`；
- `Node.Metadata()` 与 `Node.ID()` 会出现在日志和监控标签里，只能存放非敏感静态标签（`archive` /
  `debug` / `max_batch` / `vendor` 等），严禁放 API Key、Token 或鉴权 Header；带凭据的 URL 只能放在
  `Address()` 里。

### 8.2 Kratos Balancer 适配

| 符号 | 用途 |
| --- | --- |
| `FromKratosFilter(fn)` | 把 Kratos 的节点过滤器（如 `selector/filter.Version`）包成 `selector.NodeFilter`；`fn` 看不到 `PickRequest`，需要 `Operation` / `Exclude` 的过滤请直接实现 `selector.NodeFilter` |
| `FromKratosBuilder(b, opts...)` | 把 `wrr.NewBuilder()`、`p2c.NewBuilder()`、`random.NewBuilder()` 的返回值适配成 `selector.BalancerBuilder`，直接放进 `selector.DefaultBuilder` |
| `FromKratosBalancer(b, nb, opts...)` | 手里已经有 Kratos `Balancer` 与 `WeightedNodeBuilder` 时的细粒度入口 |
| `WithOutcomePenalty(fn)` | 替换默认的罚分判定 |

适配器做了三件 Kratos 自带 `selector.Default` 没做的事：

1. **增量 diff**：`Apply` 按 `Node.ID()` 缓存 Kratos `WeightedNode`，指纹未变的节点复用既有对象，
   保住 `ewma` 累积的延迟与成功率统计。指纹覆盖 ID、Scheme、Address、ServiceName、InitialWeight、
   Version 与 Metadata，任一变化才重建该节点。
2. **不撞 key**：Kratos 侧看到的节点是内部包装，`Address()` 返回 `Node.ID()`，避免 `wrr` 在「同一 URL
   的不同逻辑节点」之间撞平滑权重的 key。`Pick` 返回给调用方的始终是原始 `selector.Node`。
3. **不污染轮询**：候选只有一个时（含 Pin 命中）直接调用该节点的 `WeightedNode.Pick`，绕开
   `wrr.Pick()`，以免它因候选集变化清掉其他节点的平滑权重。

`Outcome` 在结束回调里被转译成 Kratos 的窄 `DoneInfo`：

| `selector.Outcome` | Kratos 侧看到的结果 |
| --- | --- |
| `OutcomeNodeError`、`OutcomeRateLimited` | 合成 `ServiceUnavailable` 错误，`ewma` 记错降权（默认罚分集合，可用 `WithOutcomePenalty` 替换） |
| `OutcomeSuccess`、`OutcomeCanceled`、`OutcomeDataUnavailable`、`OutcomeUnsupported`、`OutcomeObserved` | 成功，不罚分 |
| `OutcomeAuto` | 原样透传 `Err`；`Err` 是 `context.Canceled` 时按成功记，Hedge 取消慢分支不会误杀节点 |

限制同样来自 Kratos 的窄接口：适配出的 `Balancer` 不实现 `selector.Reporter`（没有带外回灌口），
`DoneInfo` 的 `Duration`、`RetryAfter` 与 `Attrs` 在转译时被丢弃，只有 `Err`、`Outcome` 与 `ReplyMD`
能传到 Kratos。需要带外回灌、按方法打分或 429 冷却时，实现 `selector` 的宽 `Balancer`。自定义的
Kratos `Selector`（不是 `selector.Default`）只能整体转发：不做增量 diff，也不改写 Kratos 侧的
`Address()`。

### 8.3 `WatchDiscovery` 的生命周期与自愈重建

`WatchDiscovery(ctx, d, serviceName, target, opts...)` 是纯 ctx 驱动的：没有 `Close`，不包装 Kratos
`transport.Server`，ctx 结束监听才结束。

| 事件 | 结果 |
| --- | --- |
| `ctx` 为 nil、`d` 或 `target` 为 nil、`ctx` 已经结束 | 立即返回错误，不调用 `d.Watch` |
| `d.Watch` 同步失败，或返回 nil watcher | 返回错误，不启动后台监听 |
| 首轮 `Next` 报错 | 停止 watcher 并返回该错误（首轮不自愈，由调用方决定是否重试） |
| 首轮等待期间 `ctx` 结束 | 停止 watcher，返回 `ctx.Err()` |
| 首份有效快照已完成 `Apply` | 返回 `nil`，监听转入后台 |
| 后台 `Next` 返回取消类错误（`context.Canceled` / `DeadlineExceeded`），`ctx` 仍存活 | 停止旧 watcher，**立即重建** |
| 后台 `Next` 返回普通错误 | 记 Error 日志，等 `retryInterval` 后重试**同一个** watcher；连续 3 次失败后重建 |
| 重建时 `d.Watch` 报错或返回 nil watcher | 记 Error 日志，按退避继续重试 |
| `ctx` 结束 | 立即停止当前 watcher，等待与阻塞中的 `Next` 都被立刻打断，不残留协程 |
| `ctx` 结束与重建中的 `Watch` 返回并发 | 晚到的 watcher 被立即停止，一次 `Next` 都不调用 |
| 节点列表为空 | 默认忽略并记 Warn，不调用 `Apply`；`WithAllowEmpty(true)` 时照常写回 |

重建的退避从 `WithRetryInterval` 起步（默认 1s），逐次翻倍，上限是 `max(30s, retryInterval)`，等待
可以被 `ctx` 立即打断。**退避只在新 watcher 成功交付一次快照之后才归零**：`d.Watch` 每次都成功、
新 watcher 却立刻失效时，等待继续增长，不会紧循环地反复建连。每个 watcher 的 `Stop` 至多被调用
一次：`Stop` 的「至多一次」保证绑定在 watcher 自己身上，而不是整段监听上，重建换掉 watcher 之后
新旧 watcher 互不影响；调用 `Stop` 时不持有任何锁。

只有调用方的 `ctx` 结束才会让监听彻底退出。注册中心重启、服务端超时这类让 `watcher.Next()` 自行返回
取消类错误的故障，不会再把节点快照永久冻结在最后一份上。

选项：`WithBlock(false)` 让首轮在后台完成、`WithSchemes` 限定接受的 endpoint 协议、`WithAllowEmpty`
接受空列表、`WithRetryInterval` 调整重试间隔与退避起步值、`WithLogger` 指定日志器。日志里只出现
`service`、实例数量、尝试次数、退避与错误，绝不打印原始 endpoint。

## 9. 谁来翻译 `Outcome`

`selector` 不解析任何协议错误码：`-32005`、HTTP 状态码、gRPC status 都由调用方翻译成 `Outcome` 后经
`DoneFunc` 或 `Reporter` 回灌，所以它才能同时服务 JSON-RPC、HTTP、gRPC 与 Streaming 而不掺杂协议语义。
JSON-RPC 这一半的翻译统一收在顶层 `jsonrpc` 的错误分类链里（`docs/jsonrpc.md` §4）：协议层规则由
`jsonrpc.DefaultClassifier` 给出，链专属的错误码由各链 SDK 主包导出的 `NewErrorClassifier()` 给出
（`btcsdk` / `evmsdk` / `solanasdk` / `hyperliquidsdk`），`jsonrpc.HTTPClient` 把结论回灌成 `Outcome`，
恒不为 `OutcomeAuto`。例如：

- Solana：`-32004` / `-32014` → `OutcomeDataUnavailable`（可重试），`-32007` / `-32009`（slot 被永久
  跳过）→ `OutcomeDataUnavailable` 且不重试、不罚分，`context.Canceled` → `OutcomeCanceled`；
- EVM：合约 revert / out of gas 与交易池对交易的确定性拒绝 → `OutcomeSuccess`（透传，不罚分），缺块 /
  缺历史状态 → `OutcomeDataUnavailable`，限流 → `OutcomeRateLimited`，不支持 method → `OutcomeUnsupported`；
- EVM SDK 的 TRON wallet HTTP 接口（`/wallet/*`，不经 `jsonrpc.Client`）：非 2xx 应答是带结论的
  `*jsonrpc.HTTPError`，由 `jsonrpc.DefaultClassifier()` 按状态码给出结论：429 → `OutcomeRateLimited`
  （`Retry-After` 经 `jsonrpc.ParseRetryAfter` 解析，支持延迟秒数与 HTTP-date），404 / 405 / 501 →
  `OutcomeUnsupported`，其余 5xx 与 401 / 403 → `OutcomeNodeError`，400 等其余 4xx → `OutcomeSuccess`
  （请求本身的问题，透传）。是否换节点由 `jsonrpc.IsRetryable` 回答：429、5xx、404 / 405 / 501、
  401 / 403 重试，其余 4xx 不重试。
- gRPC Streaming（两条 Streaming SDK）：建流阶段按 status 翻译——`ResourceExhausted` →
  `OutcomeRateLimited`、`Unimplemented` → `OutcomeUnsupported`、调用方 ctx 结束 → `OutcomeCanceled`、其余 →
  `OutcomeNodeError`；建流之后流进入两阶段生命周期，健康确认、运行期水位与终止按 §5.6 的表回灌。

自定义 `Balancer` 只依赖 `Outcome` 与 `DoneInfo`，不必了解任何一条链的错误文本。

## 10. 非目标

- 不内置主动探活协程，也不解析任何协议错误码（见 §5.5 与 §9）；
- 不内置重试、Failover 与 Hedge：它们属于外层 Kratos middleware 或应用组装处，经 `Peer` 读取本轮
  命中的节点、再以 `WithExclude` 发起下一次调用；
- 不暴露 `Nodes()`，不提供 `Close()`：带后台协程的自定义 `Balancer` 由其构造方管理生命周期；
- 不提供一次选出多个节点的 `SelectN` 或多级备份的 `TieredBalancer`。

## 11. 验证命令

```bash
go test -race -count=1 ./selector/...
go test -race -count=1 ./chain/btc/sdk/impl ./chain/evm/sdk/impl ./chain/solana/sdk/impl ./chain/hyperliquid/sdk/impl
go test -race -count=1 ./chain/solana/sdk/geyser/impl ./chain/hyperliquid/sdk/streaming/impl ./chain/solana/client/hybrid ./chain/hyperliquid/client/hybrid
make lint        # depguard 强制 selector 只 import 标准库，selector/kratos 只 import 标准库、selector 与 kratos/v3
```

修改 `WatchDiscovery` 的重建逻辑后必须运行 `-race`：`discovery_rebuild_test.go` 覆盖了取消类错误、
连续失败、`d.Watch` 报错、退避不归零、`ctx` 结束与重建并发等场景，并按调用栈核对没有协程残留。
Streaming SDK 与 hybrid 的测试里带有 `WatchDiscovery` 驱动的端到端用例与 bufconn 模拟服务端，
`selector/stream_test.go`、`selector/drain_test.go` 与 `selector/balancer/stream_test.go` 覆盖流事件、
下线通知代际与流式 Profile 的并发读写。
