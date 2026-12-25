// Package balancer 提供零第三方依赖的有状态节点均衡器。
//
// 职责：Balancer 按节点与操作维护延迟、错误率、缺数据率、并发、冷却、熔断及能力黑名单，并维护
// 不属于任何 Operation 的节点级罚分；TieredBalancer 在健康感知的分层节点池上复用任意
// selector.Balancer。
//
// 边界：本包只依赖标准库与顶层 selector 契约，不拥有后台协程，不修改传入节点切片或
// Metadata，也不记录 Node.Address。所有时间状态通过注入或惰性检查结算。
//
// 入口：New、NewBuilder、NewTiered、NewTieredBuilder、NewWatermarkGate、ChainCandidateGates，
// 以及 With* 选项。watermark.go 提供候选集水位门禁，gate.go 提供多门禁串联组合器，balancer.go 与
// config.go 管理运行期状态与配置，score.go 负责选点打分（无样本节点的探索基线与平手轮转），
// node_penalty.go 负责 Report 传入空 Operation 时的节点级反馈，tiered.go 管理分层委托。
//
// 验证：go test -race ./selector/balancer、go run ./tools/structurelint、
// go run ./tools/commentlint。
package balancer
