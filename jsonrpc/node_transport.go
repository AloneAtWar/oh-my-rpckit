package jsonrpc

import (
	"context"
	"net/http"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// NodeRequest 是 NodeTransport 的一次发送输入，由客户端在选点之后、NodeMiddleware 之前构造，
// 每次节点尝试各有一份，中间件可以原地改写 URL 与 Header。
type NodeRequest struct {
	// Node 是本次尝试的目标节点；直连模式是 ID 为 "direct" 的静态节点。
	Node selector.Node
	// URL 是最终拨号地址：Node.Address() 经 NodeMiddleware 改写后的结果。它可能携带 userinfo 凭据，
	// 默认传输会在拨号前把它换成 Authorization 头。
	URL string
	// Header 是静态头与单次调用头合并后的请求头；NodeMiddleware 可以追加或覆盖。
	Header http.Header
	// Body 是编码好的 JSON-RPC 请求体：Requests 只有一个时是对象，多个时是数组。
	Body []byte
	// Requests 是 Body 对应的结构化请求（已绑定 ID），按发送顺序排列，供微批次等传输实现拆分重组。
	Requests []WireRequest
	// Operation 是本次尝试的操作名：单个请求为 JSON-RPC method，批次为 OperationBatch。
	Operation string
	// NoBatch 为 true 表示调用方要求这个请求不参与批次聚合（见 WithNoBatch）。
	NoBatch bool
	// Version 是本次尝试使用的 JSON-RPC 版本（Version20 或 Version10），由客户端从 WithVersion 填充。
	// 自定义传输（如微批攒包器）据此隔离不同版本的请求，不必反解析 Body。
	Version Version
	// OutcomeFilter 是可选的按次尝试回灌过滤器。自定义传输可以在 Send 返回前为这一次尝试的 req 挂上它
	// （如经 WithTransportWrapper 接入的微批攒包器，把多个请求合成一次物理往返后避免同一故障被重复
	// 罚分）：客户端回灌给 Balancer 前用它转换 DoneInfo.Outcome，被改写为 OutcomeCanceled 时同时清零
	// RetryAfter。它只影响回灌的结论，绝不修改返回给调用方和外层 Failover 的分类。
	OutcomeFilter func(selector.Outcome) selector.Outcome
}

// NodeResponse 是 NodeTransport 的输出。自定义传输必须遵守与 NodeRequest.Requests 的对应关系：
// 一个请求时 Body 是单个响应对象，多个请求时 Body 是响应数组；关联与校验由客户端完成。
// 应答出错时不要返回带非 2xx 状态码的 NodeResponse，直接返回 error（如 *HTTPError）。
type NodeResponse struct {
	// StatusCode 是 HTTP 状态码或等价的状态；不是 2xx 时客户端按 HTTP 错误处理。
	StatusCode int
	// Header 是应答头，可能为 nil。
	Header http.Header
	// Body 是 JSON-RPC 应答体。
	Body []byte
}

// NodeTransport 把一次节点级请求发出去。它只负责一个节点上的一次往返：不选点、不重试、不解析
// 响应内容。WithNodeTransport 可以替换它，WithTransportWrapper 可以把插件包在它外层；微批攒包器
// （jsonrpc/batcher）就在这一层把多个单请求合成批次。
// 实现必须并发安全，并尊重 ctx 的取消与超时。
type NodeTransport interface {
	// Send 发送 req 并返回应答。req 的 Body 与 Requests 描述同一批请求，收到的应答必须与之一一对应。
	Send(ctx context.Context, req *NodeRequest) (*NodeResponse, error)
}
