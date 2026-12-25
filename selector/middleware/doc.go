// Package middleware 提供 selector 与 Kratos middleware 的薄适配。
//
// 职责：Failover 依据结构化不可用原因重试并透传排除选项，Hedge 为幂等请求启动延迟对冲。
//
// 边界：本包只依赖标准库、顶层 selector 与 Kratos middleware，不实现业务错误翻译，
// 不创建后台协程。每个分支使用独立 Peer，完成时将胜者写回外层 Peer。
//
// Pin 会话：ctx 绑定到单个节点（selector.IsPinnedContext）时，Failover 与 Hedge 都直接调用 next，
// 把真实错误原样交回外层会话的重试循环，因为换节点只会得到 ErrPinnedNodeUnavailable。Hedge 另可经
// WithShouldHedgeOnError 让确定性错误（如合约 revert）立即终止对冲；分支选不出节点只按「没有备用
// 节点」处理，不会取消仍在途的分支。
//
// 入口：Failover、Hedge 及其 With* 选项，文件 failover.go 与 hedge.go 分别实现两类中间件。
//
// 验证：go test -race ./selector/middleware、go run ./tools/structurelint、
// go run ./tools/commentlint。
package middleware
