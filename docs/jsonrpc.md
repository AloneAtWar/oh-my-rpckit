# JSON-RPC 客户端底座（`jsonrpc`）：四种调用、错误分类与固定会话

本文说明顶层包 `jsonrpc`：四条链的 HTTP JSON-RPC SDK（BTC、EVM、Solana、Hyperliquid）共用的一套出站
客户端契约。它自写线协议编解码，不依赖任何第三方 JSON-RPC 库；选点全部委托给 `selector`（见
`docs/selector.md`），自身只负责「把一个请求发到一个节点、把应答与错误无损地交回来、把结论回灌给
`Balancer`」。设计背景见 `docs/proposals/jsonrpc-client-unification.md`。默认关闭的可选子包
`jsonrpc/batcher` 在 `NodeTransport` 这一层把并发单请求攒成一批，见 §7。

## 1. 分层

```text
应用 / client / feature
   │  SDK 方法（GetBlocks / CallContract / …）
┌──▼─────────────────────────────────────────────────────────────────────────┐
│ chain/<chain>/sdk/impl     语义层：参数编码、结果解码、批量方法的并发 fan-out、   │
│                           SDK 中间件（WithMiddlewares）、会话级重试（DoPinned）│
├─────────────────────────────────────────────────────────────────────────────┤
│ jsonrpc                    通道层：Call / Batch、Call 中间件链、选点接入、      │
│                           节点级中间件、NodeTransport、错误分类、PinSession    │
├─────────────────────────────────────────────────────────────────────────────┤
│ selector                   选点：节点快照、三层选项、过滤漏斗、Peer、Outcome    │
├─────────────────────────────────────────────────────────────────────────────┤
│ selector/middleware        跨节点策略：Failover、Hedge                         │
└─────────────────────────────────────────────────────────────────────────────┘
```

依赖方向自上而下：`jsonrpc` 的非测试代码只 import Go 标准库、顶层 `selector` 与 `kratos/v3`
（`.golangci.yml` 的 depguard 规则 `foundation-jsonrpc` 强制），不认识任何一条链；链专属的规则
（Bitcoin Core 的 `-5`、EVM 的合约 revert、Solana 的 `-32007`）全部以 `ErrorClassifier` 的形式注入。
`jsonrpc` 自身零后台协程，没有 `Close`：连接池属于可共享的 `*http.Client`，由调用方管理生命周期。
可选子包 `jsonrpc/batcher` 同样零常驻协程、没有 `Close`，非测试代码只依赖标准库、顶层 `selector` 与顶层
`jsonrpc`（depguard 规则 `foundation-jsonrpc-batcher`，§7）。

## 2. 四种调用

`jsonrpc.Client` 是各链 SDK 唯一的通道接口，`NewClient(endpoint, opts...)` 返回它的实现
`*HTTPClient`：

| 方法 | 输入 | 输出 | 用在哪 |
| --- | --- | --- | --- |
| `CallRaw(ctx, method, params, opts...)` | `params` 是原始 JSON（`json.RawMessage`），空时按 `[]` 发送 | `RawResponse{Result, HasResult, Error}` | 需要 raw result 的语义层（EVM 的区块 / 回执 / trace 保留原始 JSON 再解码） |
| `BatchRaw(ctx, reqs, opts...)` | `[]RawRequest`，`Params` 原样嵌入请求体 | 与 `reqs` 等长的 `[]RawResponse`，按请求顺序 | 调用方自己显式成批的场合（微批攒包器 `jsonrpc/batcher` 不拆拼它，见 §7） |
| `Call(ctx, method, params, result, opts...)` | `params` 是 `any`：`nil` → `[]`，`json.RawMessage` 原样发送，其余值经 `json.Marshal` | `result` 解码目标 | 简单的类型化调用（`eth_blockNumber`、`bor_getAuthor`） |
| `Batch(ctx, elems, opts...)` | `[]BatchElem{Method, Params, Result}` | 单项结果与错误写回各自的 `BatchElem` | 类型化批次 |

两条不变量：

- **无损**：响应的 `result` 与错误对象的 `code` / `message` / `data` 原样保留，不解析成 `any` 也不
  重新序列化。
- **`"result": null` 与缺少 `result` 严格区分**：前者是合法应答（`RawResponse.IsNull()`），后者是
  协议问题，返回包装 `ErrNoResult` 的错误。

线上的请求形态由请求数量决定：一个请求是单个 JSON 对象，多个请求是数组。应答同样按形态校验，
`id` 与请求对不上时返回 `ErrIDMismatch`。2xx 应答体超过 `WithMaxResponseBytes`（默认 64 MiB）时
返回包装 `ErrResponseTooLarge` 的错误，而不是把整个应答体读进内存。

JSON-RPC 版本经 `WithVersion` 选择：`Version20`（默认）与 `Version10`（Bitcoin Core）。

## 3. 一次调用的生命周期

以 `CallRaw` 为例，一次逻辑调用依次经过：

```text
CallRaw
 └─ 确保 ctx 携带 Peer，注入 Transporter（KindJSONRPC）
     └─ Call 中间件链（jsonrpc.WithMiddlewares：Failover / Hedge / 日志 / 限流）
         └─ 选点：直连返回 "direct" 静态节点；WithSelector 模式以 JSON-RPC method 为 Operation 选点
             │   ctx 携带 PinSession 时固定到会话节点（§6）
             └─ 节点级中间件链（jsonrpc.WithNodeMiddlewares：超时 / 按节点鉴权头 / 路径改写）
                 └─ NodeTransport.Send（默认：对该节点发一次 HTTP POST；可选的 jsonrpc/batcher 在这一层攒包，见 §7）
                     └─ 解码：信封 → id 校验 → 错误对象 / 缺 result → ResultInspector
                         └─ 错误分类 → done(ctx, DoneInfo)（恰好一次）→ 把结论以 *ClassifiedError 交给调用方
```

- 选点之后无论成功还是失败，`done` 恰好回灌一次；选点失败发生在 `Pick` 之前，没有 `done`，
  `selector` 的结构化原因（`ErrNoAvailable`、`*UnavailableError`、`ErrPinnedNodeUnavailable`）原样
  保留在错误链里。
- `DoneInfo.Err` 是错误本身，`Outcome` 与 `RetryAfter` 来自分类结论；**结论恒不为 `OutcomeAuto`**。
- 单次调用内部不做重试、对冲与业务错误翻译。批次 `BatchRaw` 的单项错误留在各自的响应项里，回灌
  给 `Balancer` 的结论是各项结论按 `RateLimited > NodeError > Unsupported > DataUnavailable >
  Canceled > Observed > Success` 的优先级归并出来的那一个。

## 4. 错误分类

### 4.1 结论的字段

`ErrorClassifier` 把一个错误翻译成 `ErrorClassification`，它同时回答「怎么记账」与「要不要重试」：

| 字段 | 含义 |
| --- | --- |
| `Kind` | 协议级类别：`KindUnknown` / `KindTransient` / `KindRateLimited` / `KindDataUnavailable` / `KindMethodUnsupported` / `KindInvalidRequest` / `KindExecutionError` / `KindRangeExceeded` / `KindAuthError` / `KindCanceled` |
| `Outcome` | 回灌给 `Balancer` 的结论（`selector.Outcome`） |
| `Retryable` | 换节点或稍后重试是否有意义；`IsRetryable(err)` 直接读它 |
| `Passthrough` | 这是调用参数或业务执行的确定性结果：原样回传给调用方，不换节点重试，也不罚分 |
| `RetryAfter` | 服务端给出的建议等待时长；限流时作为冷却时长回灌 |

分类器只填 `Kind` 时，其余字段由 `DefaultClassification(kind)` 补齐。默认结论如下：

| `Kind` | `Outcome` | `Retryable` | `Passthrough` |
| --- | --- | --- | --- |
| `KindUnknown` | `OutcomeNodeError` | 否 | 否 |
| `KindTransient` | `OutcomeNodeError` | 是 | 否 |
| `KindRateLimited` | `OutcomeRateLimited` | 是（带 `RetryAfter`） | 否 |
| `KindDataUnavailable` | `OutcomeDataUnavailable` | 是 | 否 |
| `KindMethodUnsupported` | `OutcomeUnsupported` | 是 | 否 |
| `KindInvalidRequest` / `KindExecutionError` / `KindRangeExceeded` | `OutcomeSuccess` | 否 | 是 |
| `KindAuthError` | `OutcomeNodeError` | 是 | 否 |
| `KindCanceled` | `OutcomeCanceled` | 否 | 否 |

### 4.2 分类链与优先级

客户端持有一条分类链：`WithClassifier` 注入的链专属分类器排在 `DefaultClassifier()` 之前，第一个
识别错误的分类器给出结论。判定顺序里有三条结构性规则：

1. 错误链上已经带有 `*ClassifiedError` 时直接沿用它的结论——`ResultInspector` 的改判、调用方自己
   的判定不会被默认规则改写成节点故障；
2. 错误是 `*HTTPError` 时，HTTP 429 与 401 / 403 **以状态码为准**（链专属分类器只能给 429 补充
   `RetryAfter`，不能把响应体里的「缺块」文案认领成缺数据）；
3. 其余状态先问分类链内嵌的 `*RPCError`（Bitcoin Core 以 HTTP 500 内嵌 `-5`、标准的 `-32601` /
   `-32602` 都能据此准确判定），没识别再按 HTTP 状态码判定。

`DefaultClassifier()` 只认协议层规则：

| 信号 | 结论 |
| --- | --- |
| `context.Canceled` | `KindCanceled` |
| `context.DeadlineExceeded`、`net.Error`、`io.EOF`、`ErrResponseTooLarge` / `ErrNoResult` / `ErrIDMismatch` / `ErrMalformedResponse` / `ErrInvalidBatchResponse` | `KindTransient` |
| JSON-RPC `-32700` / `-32600` / `-32602` | `KindInvalidRequest` |
| JSON-RPC `-32601` | `KindMethodUnsupported` |
| JSON-RPC `-32603` | `KindTransient` |
| JSON-RPC `-32005` | `KindRateLimited` |
| HTTP 429 / 401 / 403 | `KindRateLimited` / `KindAuthError` |
| HTTP 404 / 405 / 501 | `KindMethodUnsupported` |
| HTTP 413 | `KindRangeExceeded` |
| 其余 5xx / 其余 4xx / 其他状态码 | `KindTransient` / `KindInvalidRequest` / `KindTransient` |

### 4.3 四条链的分类器

每个链的 SDK 主包导出 `NewErrorClassifier() jsonrpc.ErrorClassifier`，SDK 与下游 RPC Proxy 共用同一份
规则，且不必依赖 `sdk/impl`：

| 分类器 | 识别的错误 | 结论 |
| --- | --- | --- |
| `btcsdk.NewErrorClassifier()` | `getblock` / `getrawtransaction` 的 `-5`；`getblockhash` 上消息含 `out of range` 的 `-8`；查块方法上消息含 `block not found` / `block height out of range` | `KindDataUnavailable` |
| | 其余 `-8`（通用参数错误） | `KindInvalidRequest`，避免把配置错误吞成静默重试 |
| `evmsdk.NewErrorClassifier()` | `eth_sendRawTransaction` 上交易池的确定性拒绝（`already known`、`nonce too low`、`insufficient funds` …）；合约执行失败（revert、out of gas，见 `evmsdk.IsExecutionError`） | `KindExecutionError`，透传 |
| | `eth_getLogs` 等的范围 / 体积上限 | `KindRangeExceeded`，透传 |
| | 缺块、缺历史状态、按哈希查不到区块头（20 个节点文案标记） | `KindDataUnavailable` |
| | 限流文案、不支持 method 的文案、服务端暂时性故障文案 | `KindRateLimited` / `KindMethodUnsupported` / `KindTransient` |
| `solanasdk.NewErrorClassifier()` | `-32004` / `-32014`（节点给不出该 slot 的区块） | `KindDataUnavailable`，重试 |
| | `-32007` / `-32009`（slot 被永久跳过） | `KindDataUnavailable` 且 `Passthrough`：不罚分，也不重试——换多少节点结果都一样 |
| `hyperliquidsdk.NewErrorClassifier()` | 错误对象文案含 `no data found` / `not available` | `KindDataUnavailable` |

链专属分类器只对节点给出的错误对象（`*jsonrpc.RPCError`）匹配文本：错误经 `*HTTPError` 内嵌错误对象时只看
错误对象，状态行（如 `500 Internal Server Error`）与原始响应体里的文案不参与判定；不带错误对象的纯 HTTP
状态错误、HTTP 429 / 401 / 403 与调用方取消一律交给默认分类器，服务端的 `Retry-After` 与 `KindCanceled`
因此不会被文本规则改写。

它取代了此前散落在三处的文本规则：`call_revert.go` 的 `go-ethereum/rpc` 依赖、`impl/call_error.go`
与 `impl/retry.go`（后两者已删除）。`evmsdk.CallError` 仍然给错误带上出错的 method；
`IsExecutionReverted` / `IsExecutionError` 先认 `*jsonrpc.RPCError`，再退回任何实现
`ErrorCode() int` 的错误。

### 4.4 在 SDK 里怎么用

- 便捷模式（SDK 内部构造 `*HTTPClient`）已经预置该链的分类器；
- 外部注入 `jsonrpc.Client`（`WithJSONRPCClient`）时请接上
  `jsonrpc.WithClassifier(<chain>sdk.NewErrorClassifier())`。SDK 对**尚未分类**的错误会就地用链分类器
  判定并把结论挂回错误链（`*jsonrpc.ClassifiedError`）；对已有结论的错误，只有明确的协议结论才作数
  （HTTP 429 `KindRateLimited`、401 / 403 `KindAuthError`、`KindCanceled` 等一律不改判）。没有挂链分类器的
  通用 `jsonrpc.Client` 只能给出兜底结论——`KindUnknown`，以及 Bitcoin Core 的 HTTP 500 内嵌错误对象被判成的
  `KindTransient`——这时 SDK 同样回退用链分类器**补做语义错误包装**（BTC 的 `ErrBlockNotFound` /
  `ErrTransactionNotFound`、Hyperliquid 与 Solana 的 `ErrBlockNotAvailable` / `ErrSlotSkipped`、EVM 的
  `ErrStateReadUnstable`），并把补上的结论包在错误链最外层，`jsonrpc.ClassificationOf` /
  `jsonrpc.IsRetryable` 读到的就是它；
- 补判只发生在 SDK 这一层、也只影响交给调用方的错误：没有挂链分类器时，回灌给 `Balancer` 的 `Outcome` 与
  `Failover` / `Hedge` 的重试判定仍然基于通用 client 的兜底结论（例如缺块被记成节点故障）。所以仍强烈建议在
  client 上配置 `WithClassifier(<chain>sdk.NewErrorClassifier())`，让 `Balancer` 与 `Failover` 拿到准确 `Outcome`；
- `jsonrpc.IsRetryable(err)` 可以直接交给 `middleware.WithShouldRetry` 与
  `middleware.WithShouldHedgeOnError`：未分类的错误、选点失败、业务代码自己的错误都返回 `false`，
  确定性错误不会触发跨节点重试与对冲。

### 4.5 `ResultInspector`

`WithResultInspector` 挂一个应答检视器，它在解码成功之后、回灌之前运行，能看到 `method`、规范化后的
只读原始请求 `Params`（空参数为 `[]`，便于区分 `"latest"` 与历史高度等查询语义）、命中的 `Node` 与
原始响应，做下面三件事里的任意组合：

1. 产出 `Attrs`、`ReplyMD`（都回灌进 `DoneInfo`）；
2. 把这次应答**改判**为错误：`InspectResult.Err` 非 nil 时，单次调用返回这个错误（`Failover` 按它的
   分类换节点重试），回灌的 `Outcome` 也只来自它的分类；
3. **只覆写记账结论**：`Err` 为 nil、`Outcome` 不是零值 `OutcomeAuto` 时，应答原样交给调用方（单次
   调用 `err == nil`、`RawResponse` 完整，`Failover` 不介入），回灌给 `Balancer` 的是这个 `Outcome`。
   零值 `OutcomeAuto` 保持原有行为（成功应答回灌 `OutcomeSuccess`）。

```go
jsonrpc.WithResultInspector(jsonrpc.ResultInspectorFunc(
	func(c jsonrpc.InspectContext, resp jsonrpc.RawResponse) jsonrpc.InspectResult {
		switch {
		case c.Method == "eth_blockNumber" && resp.IsNull():
			// 必有值的 method 回了 null：改判为可重试的节点故障，Failover 换节点重试。
			return jsonrpc.InspectResult{Err: jsonrpc.NewClassifiedError(
				fmt.Errorf("eth_blockNumber: null result"),
				jsonrpc.DefaultClassification(jsonrpc.KindTransient))}
		case resp.IsNull():
			// 语义上可空的 null：不报错，但也不把这次应答记成成功。
			return jsonrpc.InspectResult{Outcome: selector.OutcomeDataUnavailable}
		}
		return jsonrpc.InspectResult{}
	}))
```

- **`Err` 优先**：`Err` 非 nil 时 `Outcome` 被忽略。
- **批次**：每个条目各检视一次。`Err` 非 nil 的条目照旧留在 `responses[i]` 里、不向调用方报错，回灌时
  它与各条目错误、其余条目覆写的 `Outcome` 一起归并成**一个** `DoneInfo`，按
  `RateLimited > NodeError > Unsupported > DataUnavailable > Canceled > Observed > Success` 取最重的一个（与条目
  错误的归并规则一致）；超出 `selector.Outcome` 已定义取值的 `Outcome` 被忽略。
- **`OutcomeFilter` 仍在之后运行**：被过滤成 `OutcomeCanceled` 时 `RetryAfter` 会被清掉。
- 每条裁决都要带回 `c.Attrs` 与 `c.ReplyMD`，否则批次里前面条目累计的回灌信息会丢。

**为什么要只覆写结论（Issue #73）**：HTTP 200 的 `result: null` 过去被当成一次成功——既写进延迟 EWMA，
又记为 100% 成功——于是秒回空值的坏节点 / 脏网关在 `Balancer` 里是「延迟最低、最健康」的节点，反向吸走
流量。语义上可空的 `null` 又不能一刀切报错（追链头批量探测未出块时会触发无意义重试、破坏前缀交付）。
只覆写成 `OutcomeDataUnavailable` 正好：`Balancer` 对它既不累计故障、也不采样延迟。

> `Balancer` 的打分不在检视器的控制范围内。只覆写结论的节点永远没有延迟样本，`selector/balancer` 让这样的节点
> 按同一次选点里已量出延迟的中位数（而不是写死的 50ms）参与比较，打平手时最久未被选中的优先，缺数据率再放大
> 它的分数（Issue #79，见 [selector.md](selector.md) §2.1）。于是它只会在入池初期被探测一次：不管它排在池首
> 还是池尾、健康节点是 20ms 还是 200ms，健康节点都会被探测并稳定承接流量。`client_balancer_test.go` 在真实
> `HTTPClient` + `balancer.Balancer` 上覆盖了这些组合。

四条链 SDK 的便捷模式都预置了各自的默认检视器（§8），传入自己的 `WithResultInspector` 会整体替换它；
检视器只能配置一个，重复传入以最后一次为准。它取代了旧的 `WithReplyMD` / `WithReplyMetadata` /
`WithRPCFactory` 回调：那些回调需要看到 `[]rpc.BatchElem` 才能读回填后的结果，而 `BatchElem` 属于被
替换掉的 go-ethereum 客户端。

## 5. 两层中间件与安全的鉴权头

| 层 | 挂载点 | 作用域 | 适合放什么 |
| --- | --- | --- | --- |
| Call 中间件 | `jsonrpc.WithMiddlewares(...)` | 一次 `CallRaw` / `BatchRaw` | Failover、Hedge、按请求的日志与指标 |
| 节点级中间件 | `jsonrpc.WithNodeMiddlewares(...)` | 选点之后、发送之前的**每一次节点尝试** | `AttemptTimeout`、`NodeHeadersFunc`、`PathRewrite` / `NodePathFunc` |
| SDK 中间件 | 各链 SDK 的 `WithMiddlewares(...)` | 一次逻辑 SDK 调用（其中的所有请求都在同一条链内） | 业务级日志、tracing、指标；TRON 的 `/wallet/*` 也走这一条链 |

SDK 中间件只在 EVM / Solana / Hyperliquid 三条链上包住**逻辑** SDK 调用：它们有 SDK 级的 `Transporter`（逻辑
操作名 + 线上 method），中间件经 `transport.FromServerContext` 取到它。单个请求级别的中间件（`Failover`、
`Hedge`、`AttemptTimeout` 等）属于 jsonrpc 层，在便捷模式下经 `WithJSONRPCOptions(jsonrpc.WithMiddlewares(...))`
追加。`btcsdkimpl` 没有独立的 SDK 级 `Transporter`：它的 `WithMiddlewares` 直接挂在内部 `jsonrpc.Client` 的
Call 中间件链上，每一次 JSON-RPC 调用各经过一次，并且只在便捷模式生效（注入 `WithJSONRPCClient` 后中间件由
调用方在自己的 client 上配置）。

节点级中间件看到的是 `NodeRequest`（可原地改写 `URL` 与 `Header`）与命中的 `Node`。鉴权必须按
`Node.ID()` 做：凭据由 `NodeHeadersFunc` 从调用方自己的配置里查出，`Node.Metadata` 里按约定不能存放
API Key、Token 或鉴权头，因为 `Node.ID()` 与 `Metadata` 会出现在日志与监控标签里：

```go
jsonrpc.WithNodeMiddlewares(jsonrpc.NodeHeadersFunc(func(n selector.Node) http.Header {
	key := keysByNodeID[n.ID()] // 按节点 ID 从调用方配置里取
	if key == "" {
		return nil
	}
	return http.Header{"Authorization": []string{"Bearer " + key}}
}))
```

带凭据的地址只能放在 `Node.Address()` 的 userinfo 里。默认传输在拨号前把它换成 `Authorization` 头
（已有 `Authorization` 时保留调用方的凭据），请求 URL 自身不再带凭据，所以 `net/http` 产生的错误
不会带出口令；`*HTTPError` 与 `*RPCError` 的错误文本同样只含状态码、等待时长、错误对象或响应体片段。
`WithHeaders` 的静态头与 `WithCallHeaders` 的单次调用头都会被拷贝，调用方之后修改入参不影响客户端。

## 6. `PinSession` 与 `DoPinned`，以及和 Failover / Hedge 的边界

状态读取这类逻辑调用由多次子 RPC 组成，只有落在同一节点上才能得到一致的视图。`PinSession` 把一段
调用绑定到一个节点：会话是**懒绑定**的，第一次选点之前没有节点，首次选点成功后记下 `Node.ID()`，之后
的子调用都经 `selector.WithPin` 固定到它。并发子调用同时进入首次选点时，只有一个真正选点，其余等锁后
读到已 Pin 的节点，所以首个网络操作即使是并发多请求，所有子调用也固定在同一节点上。

`DoPinned(ctx, opts, fn)` 以「固定到一个节点的会话」为单位执行 `fn`，失败后换节点重开一轮：

```go
value, err := jsonrpc.DoPinned(ctx, jsonrpc.PinRetryOptions{
	MaxAttempts: 3,
	Backoff:     func(int) time.Duration { return 300 * time.Millisecond },
	ShouldRetry: myShouldRetry, // nil 时用 IsRetryable
}, func(ctx context.Context, session *jsonrpc.PinSession) (T, error) {
	// 这里的每一次 CallRaw 都落在 session 绑定的那个节点上
})
```

| 一轮失败的原因 | 下一轮 |
| --- | --- |
| 被固定节点的中途下线、被冷却、熔断（`ErrPinnedNodeUnavailable`） | 换节点重开，与 `ShouldRetry` 无关 |
| 其余错误 | 由 `ShouldRetry` 决定（默认 `IsRetryable`） |
| 全部候选节点处于限流冷却或熔断 | 换节点或稍后重试 |
| 节点池为空，或没有节点满足过滤条件 | 立即返回 |

每一轮都新建会话，并把上一轮失败的节点加入**本轮的本地 `Exclude`**，让新会话尽量落到别的节点上：
两节点池里滞后的节点在第二轮直接被跳过，不会被再次 Pin 住。这个排除集只作用于传给 `fn` 的 ctx，
调用方经 `selector.WithContextOptions` 传入的选项不受影响；被排除的节点加上调用方自己的 `Exclude`
把节点池排空时（`ReasonAllExcluded`），本地排除过的节点会被清空并按同一次尝试补跑一轮——单节点池
因此仍能重试唯一的节点，而调用方的排除项在每一轮都严格保留。

与跨节点策略的边界：

| 场景 | 谁负责 |
| --- | --- |
| 一次逻辑调用内的多个子 RPC 要落在同一节点 | `PinSession`（`WithPinSession` / `DoPinned`） |
| 单个请求失败后换节点重试 | `selector/middleware` 的 `Failover` / `Hedge`，挂在 Call 中间件层 |
| 整轮固定会话失败后重开 | `DoPinned` 的重试循环 |

`WithPinSession` 同时打上 `selector.WithPinGuard`：固定会话内部即使还没选出具体节点，Failover 与
Hedge 也会跳过（`selector.IsPinnedContext`），原样调用 `next` 把真实错误交给外层的重试循环——否则
换节点重试只会把「缺数据」「502」这类真实错误换成 `ErrPinnedNodeUnavailable`。各链 SDK 的用法：

- EVM `runStateRead`：标签解析、`eth_call`、执行后确认固定在同一节点，重试判定为
  `errors.Is(err, evmsdk.ErrStateReadUnstable) || jsonrpc.IsRetryable(err)`，默认 3 轮、轮间 300ms
  （`WithStateReadRetry`）。这关闭了 #57：两节点池里滞后的节点经本地 `WithExclude` 被跳过。
- BTC `GetBlock`：`getblockhash` 与 `getblock` 两步固定在同一节点（`WithBlockRetry`）。
- EVM 拉块阶段的 `GetBlockBaseData`：见下节。

### 6.1 EVM 拉块阶段：`GetBlockBaseData` 的固定会话

`Dialect.GetBlocks` / `BasicDialect.GetBlockBaseData` 的「区块 + 回执」阶段与 `runStateRead` 一样经
`DoPinned` 执行（`chain/evm/client/dialect/block_fetch.go`）：同一轮里的 `eth_getBlockByNumber` 与
`eth_getBlockReceipts`（v0 策略是逐笔的 `eth_getTransactionReceipt`）固定在首次选中的节点上，区块与回执
因此来自同一个节点视图。v1 与 v0 策略共用这套流程，只是固定会话内取回执的方式不同。

| 一轮失败的原因 | 下一轮 |
| --- | --- |
| 区块与回执不是同一个视图（`dialect.ErrBlockDataMismatch`：高度、回执数、回执所属的区块或交易对不上，或**节点有这个区块却给不出它的回执**——整块回执 / 逐笔回执的 `result` 为 `null`） | 换节点重开，与 `WithRetryMissingBlock` 无关；并带外回灌该节点（`dialect.WithReporter`） |
| 可重试的节点错误（`jsonrpc.IsRetryable`：5xx、限流、方法不支持等） | 换节点重开 |
| 区块尚未生成（`dialect.ErrNoExistBlock`） | 默认**不重试**；`WithRetryMissingBlock(true)` 时才换节点重开 |
| 解码失败、`Payload` 契约违例、调用方取消 | 立即返回 |

- **缺块默认不重试**（Decision 3b-2）：追块轮询链头时「区块不存在」是常态，单节点池或各节点同步高度相近时，
  换节点只会把同一个注定失败的请求重复 `MaxAttempts` 次。多节点池里节点同步高度参差不齐时再开
  `WithRetryMissingBlock(true)`。
- **有块无回执不是缺块**（Issue #73）：回执与区块同属一个区块体，又是同一个固定节点给出的，有区块却没有
  回执只会是坏节点 / 脏网关的应答。它曾按 `ErrNoExistBlock` 处理，于是在前缀截断模式下被当成「追上了
  链头」悄悄截断，坏节点既不换节点也不被罚分；v1（按高度、按哈希）与 v0（逐笔）现在都按视图不一致处理。
- **重试可定制**：`WithPinBlockRetry(jsonrpc.PinRetryOptions{...})` 设置 `MaxAttempts` / `Backoff` /
  `ShouldRetry`；调用方给了自己的 `ShouldRetry` 时完全以它为准。
- **交付模式**：默认严格全量，任一失败都返回错误。`WithAllowPartialPrefix(true)` 时首块失败仍返回错误并
  触发上面的重试；非首块**缺块**只返回截断处之前的有效前缀、不报错，也就不换节点；非首块的视图不一致与
  节点故障照旧返回错误并换节点。
- **按哈希取回执**：`WithReceiptsByHash(true)` 先取区块，再用各区块的哈希调 `eth_getBlockReceipts`
  （`evmsdk.BlockHashReceiptReader`），回执一定是所取区块的。SDK 不支持、或方言用的是逐笔回执的 v0
  策略时，在任何请求发出之前返回 `ErrReceiptsByHashUnsupported`。
- **带外罚分**：`dialect.WithReporter(r selector.Reporter)`（通常就是节点池的 `*balancer.Balancer`，挂在
  EVM client 上时经 `client.WithDialectOptions(dialect.WithReporter(b))` 传入）让一轮以 `ErrBlockDataMismatch`
  失败后，把这一轮 Pin 住的节点以 `OutcomeNodeError` 回灌一次（Operation 是空串，即节点级反馈；回灌发生在
  `DoPinned` 决定是否重开一轮之前）。缺块与节点故障不在这里回灌。HTTP 200 的空值与对不上的回执在 JSON-RPC 层
  各自是成功或缺数据、不会被罚分，只有这一层回灌让 `Balancer` 知道这个节点的视图不可信。它在默认设置的
  `*balancer.Balancer` 上的效果见 `WithReporter` 的说明与 [selector.md](selector.md) §2.1：一次错配就跨
  Operation 降权（节点级罚分，按熔断时长半衰，单次偶发错配自然衰减），节点级连续故障数不被随后的单次成功
  清零，连续错配到默认阈值（5）就熔断，不需要再调 `balancer.WithCircuitThreshold`。

**trace 阶段默认不固定。** `debug_traceBlock*` / `trace_block` 需要 debug 或 archive 能力，Full 节点池常把
trace 拆到独立的 Debug 节点，所以 trace 在「区块 + 回执」的固定会话**之外**执行，请求按选择器过滤器自由
路由（例如 `selector.NewDefaultSelector` 的 `WithFilter` 按 `Operation` 把 trace 类操作只留给 Debug 节点）；
此时 dialect 层不对 trace 整轮重试，单请求换节点由调用方挂在 JSON-RPC 客户端上的 `Failover` 负责（没有被
PinGuard 屏蔽）。

`WithPinTrace(true)` 把「区块 + 回执 + trace」放进同一轮：三者固定在同一节点并作为一个整体重试。它适用于
全节点都支持 trace 的同构节点池，以及**按高度取 trace** 的规格（`trace_block` /
`debug_traceBlockByNumber`）：节点间高度相同不代表区块相同，链头附近遇到重组或节点间视图不一致时，只有与
区块同节点才能拿到同一视图的 trace，这类规格建议开启。拆分节点池里不要开 `WithPinTrace(true)`：被固定的
Full 节点被过滤器排除时，这一轮立即以 `selector.ErrPinnedNodeUnavailable` 结束，不会改投 Debug 节点。

trace 规格经 `WithTraceSpec(evmsdk.CallTracerSpec / PrestateTracerSpec / TraceBlockSpec …)` 给出，由
`evmsdk.BatchTraceReader.GetTraces` 一次批量读取，实际使用的规格（已 `Normalize`）回填到
`BlockBaseData.TraceSpec`。`GetTraces` 对整批是**原子**的：任一区块的 trace 失败，整次调用返回错误，不做
前缀截断（与 `GetBlockByNumber` / `GetReceiptsByNumber` 对整批的处理一致）。非零规格要求 SDK 实现
`BatchTraceReader`，否则在任何请求发出之前返回 `ErrBatchTraceUnsupported`，不会悄悄忽略调用方指定的
`prestateTracer` / `trace_block`；零值规格在 SDK 不支持时退回逐块的 `GetTraceByBlockHash`（保留前缀截断）。

**可选能力经 `evmsdk.As` 探测，不被装饰器遮蔽。** `BlockHashReceiptReader`、`BatchTraceReader` 与报告轻量模式
的 `LightweightModeChecker` 都不在 `evmsdk.EvmSDK` 主接口里，dialect 一律用 `evmsdk.As[T](sdk)` 探测：先看
最外层，不满足时沿 `Unwrapper` 链逐层向内（最多 16 层包装）。只嵌入 `EvmSDK` 的装饰器（日志、指标、限流）
会遮蔽底层的这些可选能力——被遮蔽的 `LightweightModeChecker` 会让完整区块解析把轻量解码器当成完整解码器，
组装出字段全是零值的业务区块——所以包装 SDK 的装饰器应实现 `Unwrapper`（`Unwrap() evmsdk.EvmSDK`）；
装饰器自己实现了某个窄接口时以最外层为准。client 的 `GetBlockHeadByTag`（`BlockHeadReader`）与 TRON 的
`TronRPCSDK` 校验同样经 `As` 探测。

### 6.2 轻量解码器与 `evmraw` 的零反序列化管线

只需要节点的原始 JSON 时（按交易哈希建索引、自己解析链特定字段），用 `codec.LightweightDecoder`
（`evmsdkimpl.WithDecoder`）配 `adapter/evmraw`，跳过整笔交易、回执日志与调用帧的解码和重新编码：

1. 轻量解码器只解码对齐校验需要的最小字段：区块头标量与每笔交易的 `hash`、每笔回执的 `blockHash` /
   `transactionHash` / `transactionIndex`，trace 只校验是合法数组。`Payload.Raw` 仍是节点返回的完整
   原始 result，SDK 以 `evmsdk.LightweightModeChecker.IsLightweightDecoder() == true` 报告这一模式。
2. `BasicDialect.GetBlockBaseData` + `ParseBlockHead` 只依赖这些字段，视图校验、固定会话与重试照常工作。
3. `evmraw.RawClient.GetBlockData` 产出 `RawBlock`，`GetRawBlockData()` 只返回
   `RawBlockData{Block, Receipts, Trace, TraceSpec}`：包块只拷贝字段，不解析交易与回执的 JSON。按 txHash
   拆分交易与回执属于特定 KV 索引模型的加工，改为在 `RawBlock` 上按需提取，不用的消费者零额外 CPU、
   零额外字节拷贝：
   - `TxHashes()`：只要交易哈希时用，直接读已解码的 `Block.Value`，返回小写 `0x` 交易哈希（按区块交易
     顺序），不解析 JSON；
   - `ExtractIndex() (BlockIndex, error)`：返回 `BlockIndex{TxHashes, TxRaws, ReceiptRaws}`。调用时才对区块
     JSON 做一次顶层解码取出 `TxRaws`（每笔交易的字节原样保留），再对回执数组做一次顶层解码，按回执的
     `transactionHash` 把 `ReceiptRaws` 对齐到交易顺序（节点乱序返回回执时也严格 1:1），Kava 缺失回执的
     占位处为 `nil`。没有逐字段解析，也没有 `json.Marshal`。结果不按实例缓存：每次调用返回一份全新分配的
     值，并发安全，调用方之间不共享切片；需要多次使用时由调用方持有返回值。`ToCacheBlock()` 仍只交出
     块头。
4. `evmraw.WithRawGetBlocksOptions(...)` 把任意 `dialect.GetBlocksOption`（`WithTraceSpec`、
   `WithPinTrace`、`WithReceiptsByHash`、`WithRetryMissingBlock`、`WithPinBlockRetry` …）原样转发给
   `GetBlockBaseData`，与 `WithRawInternals` 混用时按出现顺序应用、后出现者生效。

完整区块解析 `Dialect.GetBlocks` 在轻量解码器下于入口直接返回 `dialect.ErrLightweightDecoderUnsupported`，
不会把零值字段（交易的 from / to / value、回执的 logs）组装成残缺的业务区块。原始 JSON 畸形时
`RawClient.GetBlockData` 不再失败：块头解析得出来就交出块，原始字节原样透传；畸形要到 `ExtractIndex()`
才报错（返回带区块高度的 error，而不是 panic 或残缺的索引），由真正需要索引的 consumer 决定如何处理——
在 `Consume` 里返回这个 error 即可让 chainscanner 走 retry，与原先 `GetBlockData` 直接报错的行为一致。

## 7. 自定义传输与微批攒包器 `jsonrpc/batcher`

### 7.1 两个扩展缝：`NodeRequest` 与 `WithTransportWrapper`

`NodeTransport` 只负责一个节点上的一次往返，不选点、不重试、不解析响应内容：

```go
type NodeTransport interface {
	Send(ctx context.Context, req *NodeRequest) (*NodeResponse, error)
}
```

`NodeRequest` 同时携带编码好的 `Body` 与结构化的 `Requests`（已绑定 ID，按发送顺序），另有三个字段供
自定义传输使用：

| 字段 | 谁填写 | 用途 |
| --- | --- | --- |
| `NoBatch` | 客户端，来自 `WithNoBatch` | 调用方要求这一次调用不参与攒包（微批攒包器据此零等待透传；默认传输不使用它） |
| `Version` | 客户端，来自 `WithVersion` | 本次尝试的 JSON-RPC 版本，自定义传输不必反解析 `Body` 就能隔离 1.0 与 2.0 的请求 |
| `OutcomeFilter func(selector.Outcome) selector.Outcome` | 自定义传输，在 `Send` 返回前挂到这一次尝试的 `req` 上 | 只改写回灌给 `Balancer` 的 `DoneInfo.Outcome`：改写为 `OutcomeCanceled` 时同时清零 `RetryAfter`。**绝不修改**返回给调用方与外层 `Failover` 的 `*ClassifiedError` |

`WithNodeTransport(t)` 整体替换传输；`WithTransportWrapper(wrap)` 把插件依次包在客户端最终使用的传输
外层——无论它是 `WithNodeTransport` 注入的还是默认的直接 HTTP 传输，也无论这些选项谁写在前后。第一个
`wrap` 直接包住底层传输，后传入的在外层；`wrap` 为 nil 或返回 nil 时忽略。微批攒包器
`batcher.WithMicroBatcher` 就是从这里接入的。

其余约定不变：自定义传输必须并发安全、尊重 ctx 的取消与超时，应答出错时直接返回 `error`（如
`*HTTPError`）而不是带非 2xx 状态码的 `NodeResponse`。测试里经 `WithNodeTransport` 注入桩传输，可以在
完全不建立 HTTP 服务的情况下驱动客户端。

### 7.2 微批攒包器：默认关闭的可选子包

`jsonrpc/batcher` 是一个 `NodeTransport`：把发往**同一节点、同一 JSON-RPC 版本、同一隔离通道、同一目标
（URL 与请求头）**的并发单请求攒成一个 JSON 数组，交给底层传输发一次，再把应答无损地拆回给各个调用方。
它默认关闭、零破坏性：不挂载时没有任何代码路径经过它；各链 SDK 的批量方法仍逐项发出单个请求，聚合
对它们是透明的。

一行接入（`jsonrpc.NewClient` 与各链 SDK 的 `WithJSONRPCOptions` 用法相同）：

```go
client, err := jsonrpc.NewClient(endpoint,
	jsonrpc.WithSelector(sel),
	batcher.WithMicroBatcher(
		batcher.WithMaxSize(25),                  // 单批最多 25 条
		batcher.WithMaxBytes(512<<10),            // 单批请求体上限 512 KiB
		batcher.WithMaxWait(3*time.Millisecond),  // 首条入队后最多等 3ms 凑批
		batcher.WithBypassMethods("eth_sendRawTransaction"),
		batcher.WithBypassMethodPrefixes("debug_", "trace_"),
	),
)
```

`WithMicroBatcher` 内部就是 `jsonrpc.WithTransportWrapper`，所以攒包器包在 SDK 配置好的传输外层，保留
Solana 的 5 分钟超时、BTC 的 JSON-RPC 1.0、`WithMaxResponseBytes` 与测试桩 `WithNodeTransport`。它的
非测试代码只依赖 Go 标准库、顶层 `selector` 与顶层 `jsonrpc`，连 `kratos/v3` 都不依赖（depguard 规则
`foundation-jsonrpc-batcher`，`boundary_test.go` 在 `go test` 中重复校验）。

`Transport.Send` 的处理过程：

1. 先看 `ctx.Err()`：已经结束直接返回，不碰分桶；
2. 依次判断绕过条件，满足任一即零等待直接透传给底层传输：`WithNoBatch`；不是单请求（调用方显式发出的
   `BatchRaw` 不二次拆拼）；节点策略说不攒包，或生效的条数上限不大于 1；命中方法策略的绕过规则；单条
   请求的载荷已经超过字节上限；
3. 其余请求按**分桶键**入队：`Node.ID()` × JSON-RPC 版本（未填写按 2.0）× 隔离通道 `Lane` × 「URL 与全部
   请求头」的 SHA-256 摘要。分桶键只保存摘要，不驻留明文 URL 口令或鉴权头；
4. 按**条数、字节数、等待时长**三个维度刷出：凑满条数；载荷达到字节上限（新请求会让旧队列超限时先把旧
   队列整批刷出，自己成为下一批的首项）；等待到时（后来者的时限更早时顺手收紧定时器）；
5. 只剩 1 条时原样单发——单个 JSON 对象，不改写 ID；多条时批内 ID 重新分配为 `1..K`（各个请求的原始 ID
   可能来自不同的 `HTTPClient` 或重试而重复，不能直接上线），每条请求的原始 `Params` 与协议版本原样嵌入；
6. 应答按批内 ID（数字 `1` 与字符串 `"1"` 都接受）对回各请求，只把 `id` 换回调用方的原始 ID，
   `result` / `error` / `jsonrpc` 与未知字段逐字节保留：不解析 `result`，`"result": null` 与缺少 `result`
   严格区分，HTML 字符不被转义。

### 7.3 五项护栏

**节点策略**（护栏 1）。未传 `WithNodePolicy` 时，每个节点的策略是「默认策略 + 节点 Metadata 静态标签
覆盖」（`ResolveNodePolicyFromMetadata`）。推荐默认值是 `DefaultMaxSize = 25`、`DefaultMaxBytes = 512 KiB`、
`DefaultMaxWait = 3ms`：

| Metadata 键 | 取值 | 含义 |
| --- | --- | --- |
| `supports_batch` | `strconv.ParseBool`，如 `"false"`、`"0"` | 关闭该节点的攒包 |
| `batch_max_size` | 非负整数；`"0"`、`"1"` 等效关闭 | 单批条数上限 |
| `max_batch` | 同上 | `batch_max_size` 的别名（与 `docs/selector.md` 的示例对齐），只在前者未设置时读取 |
| `batch_max_bytes` | 正整数，单位字节 | 单批请求体上限 |
| `batch_max_wait` | `time.ParseDuration`，如 `"2ms"`、`"5ms"` | 凑批等待时长 |

缺失或非法的值静默忽略、回退到默认值，绝不 panic。`WithNodePolicy(fn)` 则完全交给调用方按节点决定（`fn`
里也可以调用 `ResolveNodePolicyFromMetadata`）；`fn` 的返回值按原值生效，数值字段留空等效关闭攒包，所以请从
`DefaultNodePolicy()` 起步。默认值本身用 `WithDefaults` 整体替换（不为正数的数值字段取推荐值），或用
`WithMaxSize` / `WithMaxBytes` / `WithMaxWait` 逐项覆盖（`WithMaxSize(1)` 等效全局关闭）。

**方法策略与重方法防 HOL 阻塞**（护栏 2）。`WithBypassMethods` / `WithBypassMethodPrefixes` 让重方法零等待
透传；`WithMethodPolicy` 按 method 或 `Params` 给出更细的策略：

```go
batcher.WithMethodPolicy(func(req *jsonrpc.NodeRequest) batcher.MethodPolicy {
	switch req.Requests[0].Method {
	case "debug_traceTransaction", "trace_block":
		return batcher.MethodPolicy{Bypass: true} // 重方法永远单独发
	case "eth_getBlockByNumber":
		if bytes.Contains(req.Requests[0].Params, []byte("true")) { // fullTx = true
			return batcher.MethodPolicy{Lane: "full_block", MaxSize: 4, MaxWait: time.Millisecond}
		}
	}
	return batcher.MethodPolicy{}
})
```

`Lane` 参与分桶键：不同通道的请求绝不进同一个物理批次，重方法再慢也拖不住 `eth_call`、`eth_blockNumber`
这类轻量方法（没有这层隔离时，同批的快请求只能陪着慢请求等）。`MaxSize` / `MaxBytes` / `MaxWait` 大于 0 时
与节点策略取较小值，条数结果不大于 1 等效 `Bypass`。上限对**整批**生效：队列按批内各请求上限里最紧的那个
切分，声明了小上限的请求所在的批次绝不会超出它的上限，哪怕同一通道里别的方法上限更宽松——它入队时旧队列
装不下，旧队列就整批先发，它成为下一批的首项。

**单请求取消隔离**（护栏 3）。每个调用方只等自己的 ctx：ctx 结束立即返回 `ctx.Err()`——请求还没发出就把自己
从队列里摘掉（全员在刷出前取消时不发任何 HTTP 请求）；已经在途则只让自己离开，**批内全部等待者都离开时
底层请求立即中止**。单个分支取消（如 `Hedge` 的慢分支、`AttemptTimeout`）绝不连坐同批其他请求。发送批次的
协程不属于任何等待者，所以触发刷出的那条请求也照常按自己的 ctx 返回。`PinSession` 里的并发子调用落在同一
节点上，透明地合成一批。

**错误防放大**（护栏 4）。`K` 条请求合成的一次物理往返失败时，交给调用方的 `*ClassifiedError` 保持真实
`Kind` 与 `Retryable`，外层 `Failover` 照常换节点；但回灌给 `Balancer` 的结论经 `OutcomeFilter` 去重：
`OutcomeNodeError` 与 `OutcomeRateLimited` 各只放行一次，其余改记为 `OutcomeCanceled`（不罚分、不带
`RetryAfter`）。25 个请求合成一批遇到 HTTP 503、HTTP 429、批内全员 `-32005` 或全员 `-32603` 时，`Balancer`
只记 1 次故障或 1 次冷却：熔断阈值 5 不跳闸，冷却时长是 1× base 而不是 25 倍的指数放大，`Inflight` 严格
归零，`DoneFunc` 仍然每个调用方恰好一次，25 个请求全部经 `Failover` 换节点成功。同批里只有个别请求失败
（如一条 `-32005`）时，只有那一条失败并重试，其余各归各位。

**零常驻生命周期**（护栏 5）。`*Transport` 只暴露 `Send`，没有 `Close`，没有后台清理协程与残留定时器：
发送批次的协程只在该批次在途期间存在，定时器只在有请求排队时存在，分桶在队列排空且没有在途批次时立即
回收。节点从拓扑下线后零内存、零协程残留（`bucketCount() == 0`，`runtime.NumGoroutine()` 回归基线）。

### 7.4 观测与注意事项

- `WithHooks(batcher.Hooks{OnFlush: ...})`：每个批次离开队列时在锁外回调
  `FlushEvent{NodeID, Lane, Size, Bytes, Wait, Reason}`，`Reason` 是 `FlushBySize` / `FlushByBytes` /
  `FlushByTimer`。`NodeID` 是 `Node.ID()`，不会带出地址或凭据；回调在发送批次的协程上同步执行，不要在
  其中阻塞；未配置时零开销。回调里的 panic 被隔离在回调内：批次照常发送，调用方无感，出错的只是这一次
  观测数据。
- **发送协程里的 panic 不会冲垮进程**：发送批次的协程不属于任何调用方，调用方的 recovery 中间件接不到它。
  底层传输在入队触发与等待到时两条刷出路径上 panic 时，批内每个调用方拿到的都是带 panic 值与堆栈的错误
  （`batcher: node transport panicked: ...`），批次照常收尾、分桶照常回收。
- **`maxResponseBytes` 按整批计**：一个批次的应答体是 `K` 条应答之和，`WithMaxResponseBytes`（默认 64 MiB）
  限制的是整个数组。攒包会把大结果方法的应答叠在一起，请按「单条上限 × 批内条数」留出余量，或把这些方法
  用 `Bypass`、独立 `Lane` 加更小的 `MaxSize` 隔离。
- **不支持批次的节点必须关闭攒包**：JSON-RPC 规定服务端对整批失败以单个响应对象应答，此时整批请求都会
  拿到那个错误对象（如 `-32600 Invalid Request`），默认分类为 `KindInvalidRequest`、不重试。请在节点
  Metadata 上设置 `supports_batch=false`，确认节点支持 JSON-RPC batch 之后再挂载。
- **在途批次不继承调用方的截止时间**：批次的 ctx 不来自任何单个调用方，由「全部等待者离开」或底层
  `*http.Client` 的超时兜底；等待者各自的 `AttemptTimeout` / ctx 只决定自己等多久。
- **低流量下每次调用多付约 `MaxWait`**：同一时刻只有一个请求在途时，攒包器等满等待时长后才刷出。对时延
  敏感而并发不高的场景请把 `WithMaxWait` 调到 1ms，或不挂载攒包器。

### 7.5 压测参考数据

`go test -bench=. -benchmem -benchtime=500ms ./jsonrpc/batcher`，AMD Ryzen 9 7940H（16 逻辑核）、Windows、
Go 1.26.12。模拟节点对**每个 HTTP 请求**固定睡一个 RTT，与批次大小无关；客户端并发不受限。

`BenchmarkDirectVsMicroBatcher`（RTT = 5ms，`MaxSize` 取并发数、`MaxWait` = 3ms）：

| 方式 | 并发 | ns/op | `http_reqs/op` | ops/s | B/op | allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| 直接单发 | 32 | 183,535 | 1.000 | 5,449 | 25,083 | 161 |
| 微批攒包 | 32 | 206,249 | 0.0322 | 4,849 | 7,012 | 103 |
| 直接单发 | 64 | 93,014 | 1.000 | 10,751 | 12,701 | 154 |
| 微批攒包 | 64 | 116,913 | 0.0158 | 8,553 | 6,662 | 101 |

`BenchmarkLowTrafficLatency`（RTT = 2ms，同一时刻只有一个请求在途）：

| 方式 | ns/op | `http_reqs/op` | B/op | allocs/op |
| --- | --- | --- | --- | --- |
| 直接单发 | 2,701,896 | 1.000 | 13,087 | 155 |
| 微批攒包，`MaxWait` = 1ms | 4,290,845 | 1.000 | 14,867 | 179 |
| 微批攒包，`MaxWait` = 3ms（默认） | 6,299,490 | 1.000 | 16,133 | 180 |

怎么读这些数字：

- **HTTP 请求数**降到约 1/31（32 并发）与 1/63（64 并发），即少 97% 与 98%，平均每批 31.1 条与 63.4 条。这是
  攒包的直接收益：按请求数计费的节点配额、网关与服务端的每请求开销都按这个比例下降。
- **客户端开销**下降：allocs/op 少 36% / 34%，B/op 少 72% / 48%。
- **吞吐没有提升，反而低 11%（32 并发）与 20%（64 并发）**。在这个模型里两种方式的上限都是「并发 ÷ RTT」，
  而攒包每一轮还要等上一批的全部调用方重新入队、再统一唤醒。也就是说：当节点是纯时延驱动、客户端并发又
  不受限时，攒包换来的是请求数与客户端开销，不是 ops/s。同一台机器连续跑三次，`http_reqs/op`、B/op 与
  allocs/op 三次完全一致，吞吐差在 10%~11%（32 并发）与 19%~21%（64 并发）之间波动——结论不随单次抖动改变。
- **低流量下每次调用多付约 `MaxWait`**：实测比直接单发多 1.6ms（`MaxWait` = 1ms）与 3.6ms（3ms），多出的
  约 0.6ms 是 Windows 的定时器粒度与一次协程交接，Linux 上更小。并发越高，凑批越快，等待时长越少被付到。
- 换成「节点对每个 HTTP 请求另收固定处理开销」或「客户端连接受限」的模型时，攒包的吞吐优势才会显现；
  上面的基准刻意不假设这些，只报告在本机上可复现的数字。

## 8. 四条链 SDK 的接入

四个 SDK 的契约一致：每个包导出 `NewErrorClassifier()`，并提供两种构造模式。

| 模式 | 触发条件 | 语义 |
| --- | --- | --- |
| 外部通道 | `WithJSONRPCClient(c jsonrpc.Client)` | 每个请求原样交给 `c`；`nil` 是构造期配置错误。selector、Failover、Hedge、分类器与 ResultInspector 全部由调用方在 `c` 上配置，SDK 不追加任何配置，也不做任何传输级重试 |
| 便捷模式 | 省略上者 | SDK 内部构造 `*jsonrpc.HTTPClient`：预置该链分类器、该链的默认 ResultInspector（下表）、`WithHTTPClient`、`WithSelector` / 直连 endpoint、`WithHeaders`、路径改写、单次尝试超时，再叠加 `WithJSONRPCOptions` |

共同规则：

- 直连模式下 endpoint 为空或不合法在**构造期**报错（`jsonrpc.ErrEmptyEndpoint` 等），不再推迟到第一次
  调用；`WithSelector` 模式下 endpoint 只是逻辑标识，可以为空。`WithSelector(nil)` 同样是构造期配置错误。
  构造期错误不回显地址，EVM / Solana / Hyperliquid 经 SDK `Transporter.Endpoint()` 暴露给中间件与日志的
  endpoint 也恒为脱敏后的形式（userinfo 换成 `redacted`）：它们都可能进日志与监控标签。
- SDK 自身零后台协程，没有 `Close`；批量方法只是按并发上限把输入项逐个发出（保持输入顺序、尊重 ctx
  取消），**不做任何传输级重试**。需要重试时挂 `WithJSONRPCOptions(jsonrpc.WithMiddlewares(
  middleware.Failover(middleware.WithShouldRetry(jsonrpc.IsRetryable))))`。
- 未传 `WithHTTPClient` 时各链用调优过的默认 HTTP 客户端（每主机 64 个空闲连接，`http.DefaultTransport`
  只有 2 个；Solana 的总超时是 5 分钟，不短于它的单次尝试超时）。传入后 JSON-RPC（及 TRON 的 `/wallet/*`）
  共用传入的那一个。
- `WithMiddlewares` 包住每个**逻辑** SDK 调用（一次 `GetBlocks` / `CallContract` 里的所有请求都在同一条
  链内）；单个请求级别的中间件属于 jsonrpc 层，经 `WithJSONRPCOptions` 追加。例外是 `btcsdkimpl`：它没有
  SDK 级 `Transporter`，`WithMiddlewares` 直接挂在内部 `jsonrpc.Client` 的 Call 中间件链上（仅便捷模式生效），
  见 §5。

| SDK | 便捷模式预置 | 特有选项 |
| --- | --- | --- |
| `btcsdkimpl`（`chain/btc/sdk/impl`） | JSON-RPC 1.0、BTC 分类器、默认 ResultInspector、`AttemptTimeout` | `WithEndpoint`、`WithRPCAuth`、`WithTimeout`、`WithHeaders`、`WithBlockRetry`（`GetBlock` 的会话级重试） |
| `hyperliquidsdk`（`chain/hyperliquid/sdk/impl`） | 分类器、默认 ResultInspector、`PathRewrite(WithRPCPath)`（默认 `/hypercore`）、静态头 | `WithRPCPath`、`WithHeaders`；每个 info 流是一次独立请求（errgroup fan-out） |
| `solanasdk`（`chain/solana/sdk/impl`） | 分类器、`AttemptTimeout`、默认 ResultInspector（含 `getBlock` null 改判） | `WithHeaders`、`WithBlockConcurrency`；`solanaJSONRPCAdapter` 把 `jsonrpc.Client` 适配成 solana-go 的 `rpc.JSONRPCClient`，继续使用 solana-go 的类型化解码 |
| `evmsdkimpl`（`chain/evm/sdk/impl`） | 分类器、默认 ResultInspector、`PathRewrite(WithPath)`、共用的 HTTP 客户端 | `WithHeaders`、`WithConcurrency` / `WithMethodConcurrency`、`WithStateReadRetry`、`WithBatcher`、`WithLatestStateReads`、`WithDecoder` / `WithDecoderWrap`、`WithTraceWithLog` |

**默认 `ResultInspector`（Issue #73）。** 四个 SDK 包各导出 `NewResultInspector()`，便捷模式把它预置在调用方
的 `WithJSONRPCOptions` 之前；它只看 method 与 result，把 HTTP 200 的空值 / 畸形应答分成两类（§4.5）：

- **A 类（协议上非法的空值）** 改判为可重试的节点故障（`KindTransient`：`OutcomeNodeError`，罚分，外层
  `Failover` 换节点重试）。错误包装 `jsonrpc.ErrNoResult`，EVM / Solana SDK 对「没有结果」的既有语义不变；
- **B 类（语义上可空的 `null`）** 只把记账结论覆写成 `OutcomeDataUnavailable`，调用方看到的结果不变；
  `selector/balancer` 对它不采样延迟、不累计故障，只按缺数据率软降权（§4.5）。

| SDK | A 类：必有值 method 上的 `null` | A 类：空字符串 `""` | B 类：只覆写结论的 `null` | 保持成功 |
| --- | --- | --- | --- | --- |
| `evmsdk` | `eth_blockNumber`、`eth_chainId`、`eth_gasPrice`、`eth_maxPriorityFeePerGas`、`eth_feeHistory`、`eth_getBalance`、`eth_getCode`、`eth_getTransactionCount`、`eth_call`、`eth_estimateGas`、`net_version` | 任何 method（例外：Sei 的 `sei_getSeiAddress` / `sei_getEVMAddress` 以空串表示「没有对应的地址」） | `eth_getBlockByNumber`、`eth_getBlockByHash`、`eth_getBlockReceipts`、`eth_getTransactionByHash`、`eth_getTransactionReceipt`、`eth_getLogs`、`debug_traceBlockByHash`、`debug_traceBlockByNumber`、`trace_block`，以及没有登记为必有值的 method（`bor_*`、`sei_*`、经 `RawCaller` 发出的链专属 method） | `eth_call` / `eth_getCode` 的 `"0x"`；`eth_getLogs` / `eth_getBlockReceipts` / trace 的 `[]` |
| `solanasdk` | `getSlot`、`getBlockHeight`、`getHealth`、`getLatestBlockhash`、`getVersion`、`getEpochInfo`、`getEpochSchedule`、`getGenesisHash`、`getMinimumBalanceForRentExemption`、`getFirstAvailableBlock`、`getInflationGovernor`、`getInflationRate` | 任何 method | `getAccountInfo`、`getMultipleAccounts`、`getTransaction`、`getSignatureStatuses` 等其余 method（`getBlock` 除外，见下） | `{"context":…,"value":null}` 形态的 `getAccountInfo` / `getMultipleAccounts`（result 是对象、不是 `null`，solana-go 自己映射成 `rpc.ErrNotFound`，SDK 语义不变） |
| `btcsdk` | 任何 method（Core 以 `-5` / `-8` 错误对象表达缺数据，从不回裸 `null`） | 任何 method | 无 | 正常结果 |
| Hyperliquid `sdk` | `hl_getLatestBlockNumber` | 任何 method | `hl_getBatchBlocks` 与其余 method | `{"blocks":[]}` |

- Solana 的 `getBlock` 保持原有契约：`null` 改判为包装 `rpc.ErrNotConfirmed` 的 `KindDataUnavailable` 错误
  （SDK 包成 `ErrBlockNotAvailable`，`Failover` 换节点），不属于 B 类。
- 外部注入 client（`WithJSONRPCClient`）时预置不生效：自建 client 请接上
  `jsonrpc.WithClassifier(<chain>sdk.NewErrorClassifier())` 与
  `jsonrpc.WithResultInspector(<chain>sdk.NewResultInspector())`。用自己的检视器替换预置时，需要保留空值
  治理就先委托 `<chain>sdk.NewResultInspector().InspectResult`。
- EVM 拉块阶段在检视器之上再做一层同节点校验：同一个固定节点给出了区块却给不出回执，是视图不一致
  `dialect.ErrBlockDataMismatch`（换节点重开，并经 `dialect.WithReporter` 带外罚分），见 §6.1。

EVM 另外删除了 `WithBatchConfig` / `WithMethodConfig` / `WithMethodBatching` / `WithReplyMD`：批量方法不再
切分批次，每个输入项是一次单独的 JSON-RPC 请求，旧的 `batchSize × concurrency` 折算成方法的并发上限
（默认值见 `defaultConcurrency`，统一封顶 64）。`chain/evm/internal/processor` 已删除，跨链复用的
`AggregateExec` / `DedupAggregateExec` 迁到 `chain/evm/internal/callexec`。

EVM SDK 的通用读取一律用标准的 `eth_*` method，不按链改写：`GetBlockNumberByTag` 与 `GetBlockByNumber` 是
`eth_getBlockByNumber`，`GetBlockByHash` 是 `eth_getBlockByHash`，回执是 `eth_getBlockReceipts`，单笔交易是
`eth_getTransactionByHash`，日志是 `eth_getLogs`（Kaia 的 `kaia_*` 与 Sei 的 `sei2_*` / `sei_*` 改写已移除）。
`evmsdk.BlockNumber` 是 `chain/evm/sdk` 自有的类型（`int64`，标签常量 `LatestBlockNumber` 等，JSON 线协议与
go-ethereum 的 `rpc.BlockNumber` 一致：`"latest"` 或 `"0x…"`)，整个仓库不再 import `go-ethereum/rpc`。

EVM SDK 把「节点不一定支持、调用方按需使用」的能力放在 `EvmSDK` 之外的窄接口里，调用方经 `evmsdk.As` 探测，
`evmsdkimpl` 的实现（各链 SDK 经嵌入获得）全部都实现了：

| 窄接口 | 方法 | 说明 |
| --- | --- | --- |
| `BlockHeadReader` | `GetBlockHeadByTag` | 把标签解析为区块头的高度与哈希 |
| `BatchTraceReader` | `GetTraces` | 按一批区块头批量读取 trace（§6.1） |
| `BlockHashReceiptReader` | `GetReceiptsByBlockHash` | 按一批区块哈希读取整块回执（§6.1） |
| `BlockHashReader` | `GetBlockByHash` | 按一批区块哈希读取完整区块（`eth_getBlockByHash`，`fullTx=true`） |
| `TransactionReader` | `GetTransactionByHash` | 按一批交易哈希读取交易（`eth_getTransactionByHash`），结果缺失（`null`）是 `Missing` 的 `Payload` |
| `LogReader` | `GetLogs` | `eth_getLogs`，参数是 `evmsdk.LogFilter`（见下） |
| `RawCaller` | `CallRaw` / `BatchRaw` | 原始 JSON-RPC 透传（见下） |
| `LightweightModeChecker` | `IsLightweightDecoder` | 报告 SDK 是否在用轻量解码器（§6.2） |

链专属接口（`PolygonRPCSDK`、`TronRPCSDK`、`SeiRPCSDK`）同样不在 `EvmSDK` 里，同理经 `As` 探测。

`LogFilter{BlockHash, FromBlock, ToBlock, Addresses, Topics}` 先经 `Validate()`：`BlockHash` 不能与
`FromBlock` / `ToBlock` 同时给出（EIP-234），高度不能是区块标签之外的负数，`FromBlock` 不能大于 `ToBlock`，否则
返回 `evmsdk.ErrInvalidLogFilter`，不发请求。上线时按 EIP-234 编码：`Address` 一个时是字符串、多个时是数组；
`Topics` 的每个位置是没有主题时为 `null`（通配）、一个主题是字符串、多个是数组，整个 `Topics` 为空时省略该字段。

`RawCaller` 用于 SDK 没有类型化封装的方法与参数形态：链专属 method（`kaia_*`、`sei2_*`、`bor_*` …），或同一
方法的其他参数（`eth_getBlockByNumber(height, false)` 只取区块头）。两个方法复用标准库 `json.RawMessage` 与顶层
`jsonrpc` 的 `RawRequest` / `RawResponse` / `CallOption` 类型：method 与 params 原样交给 `jsonrpc.Client`
（params 不重新序列化，只压缩 token 之间的空白；为空时按 `[]` 发送），result 不解析。它们与其他 SDK 方法走
同一条管线——`WithMiddlewares`、选点、节点级中间件与错误分类全部生效，operation 为 `evmsdk.CallRaw` /
`evmsdk.BatchRaw`，Transporter 的 method 是本次调用的 method（批次是 `jsonrpc.OperationBatch`），错误经
`evmsdk.CallError` 包装且归一化结论无损。`CallRaw` 在 method 为空白时直接返回 `KindInvalidRequest`，不进入
中间件链；`BatchRaw` 只返回整批的错误，单项错误留在各响应项里，空输入返回 `(nil, nil)`。

TRON 的 `/wallet/*` 不是 JSON-RPC：它不经 `jsonrpc.Client`，直接用与 JSON-RPC 通道共用的 `selector` 与
`*http.Client` 向选中节点发 POST（注入的 client 是 `*jsonrpc.HTTPClient` 时取它的 `Selector()` 与
`HTTPClient()`）。非 2xx 应答是带结论的 `*jsonrpc.HTTPError`（`Retry-After` 经 `jsonrpc.ParseRetryAfter`
解析，结论由 `jsonrpc.DefaultClassifier()` 按状态码给出），所以 `jsonrpc.IsRetryable` 与挂在 SDK 中间件
链上的 `Failover` 对 `/wallet/*` 同样生效。节点 base 由选中节点地址去掉 JSON-RPC 路径（`/jsonrpc`）
还原。请求头与凭据的处理和 JSON-RPC 路径一致：便捷模式带 `WithHeaders` 的静态头（如 TronGrid 的
`TRON-PRO-API-KEY` 两个入口都要携带），地址里的 userinfo 在拨号前换算成 `Authorization` 头并从请求 URL
剥离，拨号失败的错误文本里不会出现口令。

## 9. 边界与非目标

- 不解析任何链专属错误码：链规则经 `WithClassifier` 注入（§4）；
- 不内置重试、Failover 与 Hedge：单次调用内部至多一个节点尝试；整轮重开只发生在 `DoPinned`，跨节点
  策略属于 `selector/middleware`；
- 顶层 `jsonrpc` 自身不做请求聚合：攒包是可选子包 `jsonrpc/batcher`，经 `WithTransportWrapper` 包在
  `NodeTransport` 外层，默认关闭（§7）；
- 不暴露 `Close()`，也不持有后台协程。

## 10. 验证命令

```bash
go test -race -count=1 ./jsonrpc/... ./selector/...
go test -race -count=1 ./chain/btc/... ./chain/evm/... ./chain/solana/... ./chain/hyperliquid/... ./adapter/evmraw/...
go test -bench=. -benchmem -benchtime=500ms ./jsonrpc/batcher   # 直接单发与微批攒包的对比，见 §7.5
go test -bench=. -benchmem ./adapter/evmraw                     # 默认热路径与按需 ExtractIndex 路径的对比，见 §6.2
make lint        # depguard 强制 jsonrpc 只 import 标准库、selector 与 kratos/v3，
                 # jsonrpc/batcher 只 import 标准库、selector 与 jsonrpc
```

`jsonrpc` 的测试经 `WithNodeTransport` 注入桩传输覆盖选点、分类、PinSession 与中间件；各链 SDK 的测试
用 `httptest` 服务回放单对象 / 数组两种线上形态。修改分类规则后同时运行四个 SDK 的 `error_classifier_test.go`。
`jsonrpc/batcher` 的测试用记录式桩传输验证分桶、三维度刷出、ID 关联、取消隔离与零残留，并用真实的
`HTTPClient` + `balancer.Balancer` + `Failover` / `Hedge` / `PinSession` 做端到端验证，全部在 `-race` 下运行。
