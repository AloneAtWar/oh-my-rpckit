// Package kratos 在 Kratos 生态与顶层 selector 节点选择底座之间做适配：把 registry.ServiceInstance
// 转换成带稳定 Node.ID() 的 selector.Node，把 Kratos 的 Balancer 与 WeightedNodeBuilder 接到
// selector 的宽 Balancer 契约上，并用 WatchDiscovery 把 registry.Discovery 的实例变更推送给任意
// selector.Rebalancer。它是各链 SDK 共用的服务发现桥接层，本身不含任何链或协议语义。
//
// 职责：本包只做三件事。NewNodeFromInstance 负责「实例 → 节点」：解析 endpoint、克隆 Metadata 并按
// 下述规则派生 Node.ID()。FromKratosFilter / FromKratosBalancer / FromKratosBuilder 负责
// 「Kratos 窄接口 → selector 宽契约」：wrr、p2c、random 等均衡算法因此可以直接用在 DefaultSelector
// 之下，并享受 Exclude、NodeFilter、软 Pin 与结构化 Outcome。WatchDiscovery 负责「服务发现 → 节点
// 拓扑」：替代各 SDK 手写的 resolver 循环，把实例变更展开成节点后 Apply 给目标，并在 watcher 失效时
// 自愈重建。各链 SDK 只经 WithSelector 接入这里的 selector，自己不监听拓扑。
//
// 边界：非测试代码只 import Go 标准库、本仓库的 selector 与 go-kratos/kratos/v3，不 import chain、
// transport、adapter 等任何业务包（由 depguard 的 foundation-selector-kratos 规则与
// boundary_test.go 共同核对）。WeightedNode、NodeFilter 等 Kratos
// 概念只在适配器内部流转：Pick 返回给调用方的始终是原始 selector.Node，Address() 是真实拨号地址；
// Kratos 侧看到的 Address() 是 Node.ID()，避免 wrr 在「同一 URL 的不同逻辑节点」之间撞 key。
//
// 限制：FromKratosBalancer 与 FromKratosBuilder 适配出的 Balancer 不实现 selector.Reporter。
// Kratos 窄接口没有带外回灌口，ewma 的成功率与延迟统计又依赖 WeightedNode.Pick 到 Done 之间的
// 墙钟计时，脱离一次 Pick 的 Report 无法表达；需要带外回灌的调用方应使用 selector 的宽
// Balancer 实现。同理，DoneInfo 的 Duration、RetryAfter 与 Attrs 在转译时被丢弃，只有 Err、
// Outcome 与 ReplyMD 能传到 Kratos。自定义 Kratos Selector 只能整体转发（FromKratosBuilder 的
// 兼容路径），不做增量 diff。
//
// Node.ID() 派生规则：ins.ID 去除首尾空白后非空时，唯一匹配的 endpoint 直接透传 ins.ID；同一实例
// 有多个 endpoint 入选时派生为「ins.ID#短哈希」，短哈希是 endpoint 的 sha256 前 6 字节的 12 位
// 小写 hex。ins.ID 为空（注册中心漏填）时记一条 Warn 日志，并以「URL 的 Host#短哈希」兜底，
// Host 只含主机名与端口，天然剥离 userinfo、路径与 query；拿不到有效 Host 时退回纯短哈希。
// Warn 日志只带 service 与派生后的 node_id，绝不打印原始 endpoint，以免 URL 中的 API Key 随日志泄露。
//
// 安全约定：Node.Metadata() 返回的 map 调用方只读不写。NewNodeFromInstance 在构造期克隆
// ins.Metadata，之后修改实例不影响已构造的节点。Metadata 与 Node.ID() 会出现在日志和监控标签中，
// 其中只能存放非敏感静态标签（archive / debug / max_batch / vendor 等），严禁存放 API Key、
// Token、鉴权 Header 等敏感凭据；带凭据的 URL 只能放在 Address() 里。WatchDiscovery 的日志只出现
// service、实例数量、尝试次数、退避与错误，同样不打印原始 endpoint。
//
// WatchDiscovery 契约：它同步调用 discovery.Watch，建连失败直接返回错误。默认阻塞到首轮就绪：
// 拿到第一份有效快照并完成 target.Apply 之后才返回 nil；首轮等待期间 ctx 结束就立即停止 watcher
// 并返回 ctx.Err()，首轮 Next 报错也停止 watcher 并返回该错误。WithBlock(false) 则立即返回，
// 首轮与其后的更新都在后台完成。返回 nil 之后监听在后台持续，纯靠 ctx 驱动退出，没有 Close，
// 也只有 ctx 结束才会彻底退出：ctx 结束时立即停止当前 watcher（每个 watcher 的 Stop 最多调用一次），
// 重试等待与阻塞中的 Next 都会立刻被打断，不残留任何协程。
//
// 自愈重建：后台 watcher 失效时节点快照不会被永久冻结。取消类错误说明 watcher 自己已经终止，立即
// 重建；普通错误先按 WithRetryInterval 重试同一个 watcher，连续 3 次失败后同样重建。重建先停止旧
// watcher，再重新调用 discovery.Watch，首次立即尝试，之后从 WithRetryInterval 起步逐次翻倍、上限为
// max(30s, WithRetryInterval)，等待可被 ctx 立即打断；Watch 报错或返回 nil watcher 只记日志并继续
// 重试，退避只在新 watcher 成功交付一次快照后才归零。ctx 结束与重建并发时，晚到的 watcher 会被
// 立即停止，不会泄漏。首轮不做自愈：失败原样返回给调用方，由调用方决定是否重试。
//
// 默认忽略瞬态空节点列表（不调用 Apply，只记 Warn），可用 WithAllowEmpty 打开。
//
// 规则：包级文档只放 doc.go；节点构造与 Node.ID() 派生只放 node.go，Kratos 过滤器适配只放
// filter.go，Kratos Balancer / Builder 适配与 Outcome 转译只放 balancer.go，自定义 Kratos Selector
// 的兼容适配只放 balancer_fallback.go，服务发现监听（含 watcher 自愈重建）只放 discovery.go；文件名使用
// snake_case，导出声明的文档注释使用中文，单个源码文件不超过 500 行。测试与包一一对应，
// boundary_test.go 核对依赖方向。
// 修改后运行 go test -race ./selector/...、golangci-lint run ./selector/...、
// go run ./tools/structurelint 与 go run ./tools/commentlint。
package kratos
