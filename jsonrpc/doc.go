// Package jsonrpc 提供跨链共享的 HTTP JSON-RPC 1.0 / 2.0 客户端底座：自写的轻量线协议编解码、
// 无损的错误分类、绑定单节点的 PinSession，以及与 selector 回灌打通的两层中间件。
//
// 职责：HTTPClient 实现四种调用——CallRaw / BatchRaw 返回无损的原始响应，Call / Batch 把 result
// 解码进调用方给定的目标。一次逻辑调用依次经过 Call 中间件链（Kratos middleware）、选点、
// 节点级中间件链与 NodeTransport，结束时恰好回灌一次 DoneFunc，Outcome 由错误分类链给出，
// 或由 ResultInspector 的裁决改写。
//
// 应答检视：WithResultInspector 挂的检视器在解码成功之后、回灌之前运行，可以产出 Attrs / ReplyMD、把
// 这次应答改判为错误（Failover 按它的分类换节点重试），或只覆写回灌的 Outcome 而不动调用方拿到的结果
// （如把语义上可空的 "result": null 记成 OutcomeDataUnavailable——既不采样延迟也不罚分，秒回空值的
// 节点不会再被 Balancer 当成延迟最低的首选节点）。链 SDK 预置的检视器规则见 docs/jsonrpc.md §4.5 与 §8。
//
// 无损：响应的 result 与错误对象的 code / message / data 原样保留，不解析成 any 也不重新序列化；
// "result": null 与缺少 result 字段严格区分（RawResponse.HasResult 与 IsNull）。非 2xx 应答以
// *HTTPError 承载，并解析其中内嵌的 JSON-RPC 错误对象，对同一个错误 errors.As 取 *HTTPError 与
// *RPCError 同时成立。
//
// 错误分类：ErrorClassifier 把错误翻译成 ErrorClassification（Kind、Outcome、Retryable、
// Passthrough、RetryAfter）。DefaultClassifier 只认协议层规则（context、网络、HTTP 状态码、标准
// JSON-RPC 错误码），链专属的业务错误码经 WithClassifier 注入并排在默认规则之前；本包不认识
// 任何一条链。IsRetryable 可以直接交给 middleware.WithShouldRetry 与 WithShouldHedgeOnError。
//
// 边界：本包的非测试代码只依赖 Go 标准库、顶层 selector 与 kratos/v3（由 depguard 的
// foundation-jsonrpc 规则强制），不 import chain、transport、adapter 等业务包，也不依赖任何第三方
// JSON-RPC 库。自身零后台协程，没有 Close：连接池属于可共享的 *http.Client，由调用方管理生命周期。
// 单次调用内部不做重试、对冲与业务错误翻译，那些属于 selector/middleware 与经 WithClassifier 注入的
// 链专属分类器；DoPinned 只以固定会话为单位决定要不要换节点重开一轮。
//
// 入口：NewClient 构造客户端；WithSelector 切换到外部 selector 模式；WithHTTPClient / WithHeaders /
// WithVersion / WithMaxResponseBytes 配置传输；WithMiddlewares 与 WithNodeMiddlewares 挂两层中间件；
// WithNodeTransport 替换传输，WithTransportWrapper 把插件依次包在最终传输的外层（微批攒包器
// batcher.WithMicroBatcher 由此接入）；WithClassifier 与 WithResultInspector 接入链专属的错误翻译与
// 应答检视。需要多次子 RPC 落在同一节点时用 DoPinned 与 PinSession。
// 相似实现见 chain/hyperliquid/sdk/impl 与 chain/evm/sdk/impl 的 HTTP SDK。
//
// 传输扩展缝：NodeRequest 携带本次尝试的 Version 与结构化的 Requests，自定义 NodeTransport 据此改写或
// 聚合请求；它可以在 Send 返回前为这一次尝试挂上 OutcomeFilter，只改写回灌给 Balancer 的 Outcome
// （如把合成一次物理往返的多条请求的重复故障改记为 OutcomeCanceled），不影响返回给调用方的分类。
// 默认关闭的可选微批攒包器见子包 jsonrpc/batcher。
//
// 安全：Node.Address() 可能携带 userinfo 凭据。默认传输在拨号前把它换成 Authorization 头，错误
// 文本里只出现脱敏后的地址，绝不出现口令与 Authorization 头；静态头与单次调用头都会被拷贝。
//
// 规则：线协议类型与编解码只放 wire.go，错误载体与哨兵只放 errors.go，HTTP 传输只放
// http_transport.go，错误分类只放 classify.go 与 classify_default.go，分类结论的载体只放
// classified_error.go，节点级传输与中间件只放 node_transport.go 与 node_middleware.go，应答检视只放
// inspector.go，配置只放 options.go，客户端只放 client.go、client_call.go 与 transport.go，
// Pin 会话只放 pin_session.go；文件名使用 snake_case，导出声明的文档注释使用中文。
// 修改后运行 go test -race ./jsonrpc 与 golangci-lint run ./...。
package jsonrpc
