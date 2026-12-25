package jsonrpc

import (
	"context"

	kratosTransport "github.com/go-kratos/kratos/v3/transport"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

const (
	// KindJSONRPC 是 JSON-RPC 客户端 Transporter 的 Kind。
	KindJSONRPC kratosTransport.Kind = "jsonrpc"
	// headerMethod 是写入 RequestHeader 的键，承载本次调用的 JSON-RPC method（批次为 OperationBatch），
	// 让中间件不必做类型断言就能经 header 约定读取它。
	headerMethod = "x-method"
)

// Transporter 承载一次逻辑调用的元数据，并经 kratosTransport.NewServerContext 注入 ctx，让 Call
// 中间件链能用 transport.FromServerContext 取到本次调用的上下文。与三条链的 SDK Transporter 一样，
// Endpoint 始终是构造时传入的逻辑标识（已脱敏），真实命中的节点只能经 selector.Peer 读取。
type Transporter struct {
	endpoint    string
	operation   string
	method      string
	reqHeader   headerCarrier
	replyHeader headerCarrier
	parent      kratosTransport.Transporter
}

var _ kratosTransport.Transporter = (*Transporter)(nil)

// Kind 标识这是 JSON-RPC 客户端的传输。
func (*Transporter) Kind() kratosTransport.Kind { return KindJSONRPC }

// Endpoint 返回构造时传入的逻辑 endpoint，可能为空；它不随实际命中的节点变化。
func (t *Transporter) Endpoint() string { return t.endpoint }

// Operation 返回操作名：单个请求是 JSON-RPC method，批次是 OperationBatch。
func (t *Transporter) Operation() string { return t.operation }

// RequestHeader 暴露本次调用的请求头元数据，其中的 x-method 键是 JSON-RPC method。
func (t *Transporter) RequestHeader() kratosTransport.Header { return t.reqHeader }

// ReplyHeader 暴露可写的应答元数据，供中间件回填。
func (t *Transporter) ReplyHeader() kratosTransport.Header { return t.replyHeader }

// Method 返回线协议上的 JSON-RPC method；批次为 OperationBatch。
func (t *Transporter) Method() string { return t.method }

// Parent 返回调用开始时处于活动状态的 transport（如 chainscanner 的 Transporter），没有时为 nil。
func (t *Transporter) Parent() kratosTransport.Transporter { return t.parent }

// newTransporter 构造 Transporter 并经 kratosTransport.NewServerContext 注入 ctx。父 transport 优先
// 取自 server context，其次取自 client context。
func (c *HTTPClient) newTransporter(ctx context.Context, operation, method string) context.Context {
	parent, _ := kratosTransport.FromServerContext(ctx)
	if parent == nil {
		parent, _ = kratosTransport.FromClientContext(ctx)
	}
	if method == "" {
		// 批次没有单一的线协议 method，Method 与 x-method 统一记为操作名 OperationBatch。
		method = operation
	}
	tr := &Transporter{
		endpoint:    c.endpoint,
		operation:   operation,
		method:      method,
		reqHeader:   headerCarrier{},
		replyHeader: headerCarrier{},
		parent:      parent,
	}
	tr.reqHeader.Set(headerMethod, method)
	return kratosTransport.NewServerContext(ctx, tr)
}

// withPeer 确保 ctx 携带 Peer：调用方预注入的原样保留，否则挂一个新的，供选择器写入本次命中的节点。
func withPeer(ctx context.Context) context.Context {
	if _, ok := selector.FromPeerContext(ctx); ok {
		return ctx
	}
	return selector.NewPeerContext(ctx, &selector.Peer{})
}

// headerCarrier 实现 kratos transport.Header，基于 map[string][]string。http.Header 没有 Keys 方法，
// 不能直接满足该接口；与三条链的 SDK 各自独立实现，避免反向依赖。
type headerCarrier map[string][]string

// Get 返回键的第一个值，没有时返回空串。
func (h headerCarrier) Get(key string) string {
	if values := h[key]; len(values) > 0 {
		return values[0]
	}
	return ""
}

// Set 把键的值替换为 value。
func (h headerCarrier) Set(key, value string) { h[key] = []string{value} }

// Add 向键追加一个值。
func (h headerCarrier) Add(key, value string) { h[key] = append(h[key], value) }

// Keys 返回全部键组成的新切片。
func (h headerCarrier) Keys() []string {
	keys := make([]string, 0, len(h))
	for key := range h {
		keys = append(keys, key)
	}
	return keys
}

// Values 返回键的全部值。
func (h headerCarrier) Values(key string) []string { return h[key] }
