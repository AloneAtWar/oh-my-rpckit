// Package batcher 提供可选的每节点微批攒包器（Issue #63，Phase 2C）：把发往同一节点、同一 JSON-RPC
// 版本、同一隔离通道、同一目标（URL 与请求头）的并发单请求合成一次物理 HTTP POST，再把应答无损地
// 拆回给各个调用方。
//
// 定位：Transport 是一个 jsonrpc.NodeTransport，经 jsonrpc.WithTransportWrapper（便捷入口
// WithMicroBatcher）包在客户端最终使用的传输外层。它默认关闭、按需挂载、零破坏性：不挂载时没有
// 任何代码路径经过本包；挂载后保留底层传输的超时、协议版本与应答上限，各链 SDK 经
// WithJSONRPCOptions(batcher.WithMicroBatcher(...)) 一行接入。
//
// 五项护栏：
//   - 节点策略：默认按节点 Metadata 的非敏感静态标签决定是否攒包与三个上限（supports_batch、
//     batch_max_size / max_batch、batch_max_bytes、batch_max_wait），也可经 WithNodePolicy 完全自定义；
//   - 方法策略：重方法经 WithBypassMethods / WithBypassMethodPrefixes / WithMethodPolicy 零等待透传，
//     或以独立 Lane 隔离，绝不和轻量方法混进同一物理批次（防 HOL 阻塞）；
//   - 取消隔离：单个调用方取消只摘掉自己那一条，批内全部等待者都离开才中止底层 HTTP 请求；
//   - 错误防放大：K 条请求合成的一次物理故障，对 Balancer 只按一次节点故障 / 一次限流记账，其余
//     改记为 OutcomeCanceled；交给调用方的 *ClassifiedError 保持真实结论，外层 Failover 照常换节点；
//   - 零常驻生命周期：没有 Close、没有后台清理协程；发送批次的协程只在该批次在途期间存在，定时器只在
//     有请求排队时存在，分桶在队列排空、批次结束后立即回收。
//
// 边界：本包的非测试代码只依赖 Go 标准库、顶层 selector 与顶层 jsonrpc，不依赖 kratos/v3
// （.golangci.yml 的 depguard 规则 foundation-jsonrpc-batcher 强制）。分桶键只保存 URL 与请求头的
// SHA-256 摘要，map key 中不驻留明文凭据；OnFlush 钩子里只出现 Node.ID()。
//
// 规则：节点与方法策略、Metadata 键名、刷出事件与钩子只放 policy.go，选项与 WithMicroBatcher 只放
// options.go，Transport 与分桶的入口只放 transport.go，分桶、在途批次与罚分闸门只放 bucket.go，
// 批内 ID 重分配与应答拆分只放 wire.go；文件名使用 snake_case，导出声明的文档注释使用中文。
// 修改后运行 go test -race ./jsonrpc/batcher 与 golangci-lint run ./...。
package batcher
