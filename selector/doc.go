// Package selector 为异构节点池提供通用的节点选择底座：维护不可变的节点快照，把「全局默认 <
// Context 透传 < 显式传入」三层选项合并成一次选点意图，经 Exclude 与 NodeFilter 漏斗后交给
// Balancer 选点，并把命中节点原子写入当前调用分支的 Peer。
//
// 职责：DefaultSelector 只做三件事。Apply 原子切换节点快照，并同步转发给实现了 Rebalancer 的
// Balancer；Select 合并选项、执行过滤漏斗后调用 Balancer.Pick；Report 向实现了 Reporter 的
// Balancer 薄透传带外观测。均衡算法、健康画像、限流冷却与熔断全部属于 Balancer 实现。
//
// 边界：本包的非测试代码只依赖 Go 标准库，不 import 仓库内任何其他包与第三方包（由 depguard
// 的 foundation-selector 规则强制）。Selector 不暴露 Nodes()，业务代码只能经 Select 取得节点，
// 不能绕过过滤与限流策略；DefaultSelector 不提供 Close()，它自身零协程，带后台协程的自定义
// Balancer 由其构造方管理生命周期。本包不内置主动探活协程，也不解析任何协议错误码：探活属于
// 上层中间层，-32005、gRPC status 等由调用方翻译成 Outcome 后经 DoneFunc 或 Reporter 回灌。
//
// 入口：NewDefaultSelector 与 DefaultBuilder 构造选择器；Select 发起一次选点并返回 DoneFunc。
// WithOperation / WithPin / WithExclude / WithFilter / WithAttr / WithAttrs 表达请求意图，
// WithContextOptions 把它们挂到 context 上向下透传。WithPin 是软 Pin：被指定的节点仍要经过
// Exclude、NodeFilter 与 Balancer 检查，任一环节拦截都返回包装 ErrPinnedNodeUnavailable 的错误。
// ContextPinNodeID 与 IsPinnedContext 读取 context 上生效的 Pin，WithPinGuard 把尚未选出节点的
// 懒 Pin 会话标记为单节点调用，供外层中间件跳过跨节点的 Failover 与 Hedge。
// FilterFunc / PreferFilter / RebalancerFunc 是零依赖组合件，NewNode 构造静态节点。
//
// DoneFunc 契约：Select 返回 err == nil 时 selected 与 done 均非 nil，调用方必须在本次调用结束后
// 恰好调用一次 done。DefaultSelector 对 done 零包装：不做 sync.Once、不自动计时、不做 nil 兜底，
// 保持选点热路径零额外分配；幂等与状态保护由有状态 Balancer 在内部自行处理。
//
// 安全约定：Node.Metadata() 返回的 map 调用方只读不写，其中只能存放非敏感静态标签
// （archive / debug / max_batch / vendor 等），严禁存放 API Key、Token、鉴权 Header 等敏感凭据，
// 以免随日志与监控泄露。监控、Pin 与 Exclude 一律使用 Node.ID()，不要使用可能含凭据的 Address()。
//
// 规则：契约、Outcome 与回调类型只放 selector.go，请求意图与选项只放 options.go，哨兵错误与
// 不可用原因只放 errors.go，类型安全属性只放 attrs.go，节点与静态构造器只放 node.go，Peer 与
// context 透传函数只放 peer.go，过滤器只放 filter.go，默认实现只放 default_selector.go；
// 文件名使用 snake_case，导出声明的文档注释使用中文。
// 修改后运行 go test -race ./selector/... 与 golangci-lint run ./...。
package selector
