package jsonrpc

import (
	"encoding/json"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// InspectContext 是 ResultInspector 检视一次成功应答时能看到的上下文。Attrs 与 ReplyMD 是到目前为止
// 已累计的回灌信息：单次调用时为空，批次里各项依次检视，每项都能看到前面各项的裁决。
type InspectContext struct {
	// Method 是该应答对应的 JSON-RPC method。
	Method string
	// Params 是该请求对应的原始 JSON 参数（规范化后的线上形式，空参数为 []）；调用方不得原地修改。
	Params json.RawMessage
	// Node 是给出这次应答的节点；直连模式是 ID 为 "direct" 的静态节点。
	Node selector.Node
	// Attrs 是到目前为止已累计的观测，尚未累计时为零值。
	Attrs selector.Attrs
	// ReplyMD 是到目前为止已累计的回复元数据，尚未累计时为 nil。
	ReplyMD selector.ReplyMD
}

// InspectResult 是 ResultInspector 的裁决。Attrs 与 ReplyMD 是本次裁决之后完整的一组回灌信息，
// 会原样放进回灌给 Balancer 的 DoneInfo；Err 非 nil 时把这次成功应答改判为错误，它的分类由客户端的
// 分类链给出。Err 为 nil 时可以只用 Outcome 覆写回灌的结论而改判为错误之外什么都不做：应答原样交给
// 调用方（RawResponse 不变、err == nil，外层 Failover 不重试），只有回灌给 Balancer 的 Outcome 变了。
type InspectResult struct {
	// Attrs 是本次裁决之后完整的观测集合：原样返回 InspectContext.Attrs 表示不变，
	// 在它之上 Merge 新属性表示追加（selector.Attrs 不可变，只能在已有集合上 Merge）。
	Attrs selector.Attrs
	// ReplyMD 是本次裁决之后完整的回复元数据；为 nil 表示保持 InspectContext.ReplyMD。
	ReplyMD selector.ReplyMD
	// Err 非 nil 表示把这次应答改判为错误。想指定结论就用 NewClassifiedError 配合
	// DefaultClassification，例如把 result: null 改判为可重试的 KindDataUnavailable。
	// Err 非 nil 时 Outcome 被忽略，结论只来自 Err 的分类。
	Err error
	// Outcome 是只覆写记账结论的可选字段，只在 Err 为 nil 时生效：零值 OutcomeAuto 保持现有行为
	// （回灌 OutcomeSuccess），其余取值原样回灌给 Balancer。它用来处理「应答合法但不该按成功记账」的
	// 情况，如语义上可空的 result: null 记 OutcomeDataUnavailable：既不罚分，也不把它的耗时写进
	// Balancer 的延迟 EWMA，秒回空值的节点因此不会变成「延迟最低」的首选节点。超出
	// selector.Outcome 已定义取值的 Outcome 会被忽略，按 OutcomeAuto 处理。
	Outcome selector.Outcome
}

// ResultInspector 在成功应答回灌 done 之前检视它：单次调用对每个成功应答执行一次，批次对每个
// 没有错误的响应项各执行一次。它不做 I/O，也不应修改 RawResponse。
//
// 它解决三件 DoneInfo 之外无处安放的事：一是把应答里观测到的被动水位等属性喂给 Balancer
// （如 balancer.NewWatermarkGate 读取的区块高度）；二是把语义上为空或滞后的应答（如 result: null）
// 改判为带结论的错误，让 done 记下 OutcomeDataUnavailable、外层 Failover 换节点重试；三是只覆写
// 回灌的 Outcome 而不报错（InspectResult.Outcome），让合法但为空的应答不按成功记进延迟 EWMA，
// 同时不打扰调用方与前缀交付（各链 SDK 预置的空值治理见 docs/jsonrpc.md §4.5）。
type ResultInspector interface {
	// InspectResult 检视 resp 并返回裁决。
	InspectResult(c InspectContext, resp RawResponse) InspectResult
}

// ResultInspectorFunc 把函数适配成 ResultInspector。
type ResultInspectorFunc func(InspectContext, RawResponse) InspectResult

// InspectResult 调用 f 本身；f 为 nil 时返回空裁决。
func (f ResultInspectorFunc) InspectResult(c InspectContext, resp RawResponse) InspectResult {
	if f == nil {
		return InspectResult{}
	}
	return f(c, resp)
}
