package jsonrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// directNodeID 是直连模式下静态节点的 ID。
const directNodeID = "direct"

// Client 是 JSON-RPC 客户端的公共契约，实现必须并发安全，自身不持有需要关闭的资源。
//
// CallRaw 与 BatchRaw 返回无损的原始响应，Call 与 Batch 在此之上把 result 解码进调用方给定的目标。
// 传输失败、协议错误与单次应答里的 JSON-RPC 错误对象都以 error 返回，并带上结构化分类
// （见 ClassificationOf）；只有 BatchRaw / Batch 的单项错误留在响应项或 BatchElem.Error 里。
type Client interface {
	// CallRaw 发送单个请求并返回原始响应。params 为空时按 [] 发送，非空时原样嵌入请求体。
	// 响应携带 JSON-RPC 错误对象、缺少 result、id 不匹配或传输失败时返回错误。
	CallRaw(ctx context.Context, method string, params json.RawMessage, opts ...CallOption) (RawResponse, error)
	// BatchRaw 发送一批请求并按请求顺序返回与 reqs 等长的响应。响应以任意顺序返回都按 id 对回
	// 请求顺序；没有得到应答、或应答里既没有 result 也没有 error 的请求，在该下标得到 Error 解包到
	// ErrNoResult 的响应项。
	// 只有整批失败（传输错误、非 2xx、应答不是合法的响应数组）才返回 error，单项错误留在响应项里。
	// reqs 为空时返回 (nil, nil)，不发生网络 I/O。
	BatchRaw(ctx context.Context, reqs []RawRequest, opts ...CallOption) ([]RawResponse, error)
	// Call 发送单个请求并把 result 解码进 result；result 为 nil 时丢弃 result。响应为 JSON null 时
	// 按 encoding/json 的规则处理：指针、切片、map、接口置为零值，其他类型保持原值，不报错。
	Call(ctx context.Context, method string, params any, result any, opts ...CallOption) error
	// Batch 发送一批请求。它只返回整批的错误；单项的 JSON-RPC 错误、缺失应答与结果解码失败
	// 写进对应 BatchElem.Error，并带有结构化分类。elems 为空时直接返回 nil。
	Batch(ctx context.Context, elems []BatchElem, opts ...CallOption) error
}

// BatchElem 是 Batch 的一个元素。调用前填写 Method、Params 与可选的 Result，调用后从 Result 与
// Error 读取结果。elems 可以在重试之间复用：每次调用开始时都会清掉上一轮留下的 Error。
type BatchElem struct {
	// Method 是 JSON-RPC 方法名，不得为空。
	Method string
	// Params 是参数：nil 编码为 []，json.RawMessage 原样发送，其余值经 json.Marshal。
	Params any
	// Result 是 result 的解码目标；为 nil 时丢弃 result。
	Result any
	// Error 是该项的错误：服务端的 JSON-RPC 错误对象、批次中缺失的应答、既没有 result 也没有 error
	// 的应答、ResultInspector 的改判，或结果解码失败；成功时为 nil。
	Error error
}

// CallInfo 是经 Call 中间件链传递的请求描述（Handler 的 req），供日志、限流等中间件读取，只读。
type CallInfo struct {
	// Operation 是操作名：单个请求为 JSON-RPC method，批次为 OperationBatch。
	Operation string
	// Method 是单个请求的 JSON-RPC method；批次为空串。
	Method string
	// Params 是单个请求的线上参数；批次为 nil。
	Params json.RawMessage
	// Requests 是批次中尚未绑定 ID 的请求；单个请求为 nil。
	Requests []RawRequest
}

// HTTPClient 是 Client 的默认实现：自写 HTTP JSON-RPC 1.0 / 2.0 线协议，不依赖任何第三方 JSON-RPC 库。
//
// 两种节点模式，都零后台协程、没有 Close：
//   - 直连：没有传入 WithSelector，每次调用都拨 endpoint，命中节点是 ID 为 "direct" 的静态节点；
//   - 外部 selector：传入 WithSelector(sel)，每次调用经 sel 选点，以 JSON-RPC method 作为 Operation，
//     选点之后无论成功还是失败都恰好回灌一次 DoneFunc。
//
// 每次逻辑调用依次经过 Call 中间件链、选点、节点级中间件链与 NodeTransport；错误经分类链归一化为
// *ClassifiedError 后返回。
type HTTPClient struct {
	endpoint         string
	sel              selector.Selector
	directNode       selector.Node
	httpClient       *http.Client
	version          Version
	maxResponseBytes int64
	headers          http.Header
	middlewares      []kratos.Middleware
	nodeMiddlewares  []NodeMiddleware
	transport        NodeTransport
	classifier       ErrorClassifier
	inspector        ResultInspector
	nextID           atomic.Int64
}

var (
	_ Client        = (*HTTPClient)(nil)
	_ NodeTransport = (*httpNodeTransport)(nil)
)

// NewClient 构造直连或 WithSelector 模式的客户端。传入 WithSelector 时 endpoint 只作为逻辑标识，
// 可以为空；不传时直连 endpoint，endpoint 为空返回 ErrEmptyEndpoint，地址非法则在调用时报错。
// WithSelector(nil) 与不支持的 WithVersion 都是构造期配置错误。
func NewClient(endpoint string, opts ...Option) (*HTTPClient, error) {
	cfg := defaultClientConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	switch {
	case cfg.selectorSet && cfg.selector == nil:
		return nil, ErrNilSelector
	case cfg.version != Version20 && cfg.version != Version10:
		return nil, fmt.Errorf("%w: %q", ErrInvalidVersion, cfg.version)
	case !cfg.selectorSet && strings.TrimSpace(endpoint) == "":
		return nil, ErrEmptyEndpoint
	}
	client := &HTTPClient{
		// Transporter.Endpoint 会出现在日志与中间件里，只保留脱敏后的形式。
		endpoint:         redactURL(endpoint),
		sel:              cfg.selector,
		httpClient:       cfg.httpClient,
		version:          cfg.version,
		maxResponseBytes: cfg.maxResponseBytes,
		headers:          cfg.headers,
		middlewares:      cfg.middlewares,
		nodeMiddlewares:  cfg.nodeMiddlewares,
		transport:        cfg.transport,
		inspector:        cfg.inspector,
		classifier:       ChainClassifiers(cfg.classifier, DefaultClassifier()),
	}
	if client.httpClient == nil {
		client.httpClient = defaultHTTPClient()
	}
	if client.transport == nil {
		client.transport = &httpNodeTransport{client: client.httpClient, maxResponseBytes: client.maxResponseBytes}
	}
	// 底层传输确定之后才依次包裹：插件拿到的永远是客户端最终使用的那个传输。
	for _, wrap := range cfg.transportWrappers {
		if wrapped := wrap(client.transport); wrapped != nil {
			client.transport = wrapped
		}
	}
	if !cfg.selectorSet {
		// NewNode 只在 id 或 address 为空时报错，这里 address 已非空。
		client.directNode, _ = selector.NewNode(directNodeID, directScheme(endpoint), endpoint)
	}
	return client, nil
}

// CallRaw 实现 Client.CallRaw。
func (c *HTTPClient) CallRaw(ctx context.Context, method string, params json.RawMessage, opts ...CallOption) (RawResponse, error) {
	call := newCallOptions(opts)
	wire, err := c.bindRequests([]RawRequest{{Method: method, Params: params}})
	if err != nil {
		return RawResponse{}, invalidParam(err)
	}
	info := &CallInfo{Operation: method, Method: method, Params: wire[0].Params}
	value, err := c.roundTrip(ctx, info, wire, call, c.decodeSingle)
	if err != nil {
		return RawResponse{}, err
	}
	response, ok := value.(RawResponse)
	if !ok {
		return RawResponse{}, errNoMiddlewareResult
	}
	return response, nil
}

// BatchRaw 实现 Client.BatchRaw。
func (c *HTTPClient) BatchRaw(ctx context.Context, reqs []RawRequest, opts ...CallOption) ([]RawResponse, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	call := newCallOptions(opts)
	wire, err := c.bindRequests(reqs)
	if err != nil {
		return nil, invalidParam(err)
	}
	info := &CallInfo{Operation: OperationBatch, Requests: reqs}
	value, err := c.roundTrip(ctx, info, wire, call, c.decodeBatch)
	if err != nil {
		return nil, err
	}
	responses, ok := value.([]RawResponse)
	if !ok {
		return nil, errNoMiddlewareResult
	}
	return responses, nil
}

// Call 实现 Client.Call。
func (c *HTTPClient) Call(ctx context.Context, method string, params any, result any, opts ...CallOption) error {
	raw, err := encodeParams(method, params)
	if err != nil {
		return invalidParam(err)
	}
	response, err := c.CallRaw(ctx, method, raw, opts...)
	if err != nil {
		return err
	}
	if err := decodeResult(response.Result, result); err != nil {
		return NewClassifiedError(fmt.Errorf("jsonrpc: decode result of %s: %w", method, err), DefaultClassification(KindInvalidRequest))
	}
	return nil
}

// Batch 实现 Client.Batch。单项错误的分类带上它的 method 与实际应答的节点，和回灌给 Balancer 的结论
// 出自同一个分类器、同一份上下文。elems 上残留的上一轮错误在开始时全部清掉：调用方可以在重试之间
// 复用同一个切片。
func (c *HTTPClient) Batch(ctx context.Context, elems []BatchElem, opts ...CallOption) error {
	if len(elems) == 0 {
		return nil
	}
	clearErrors(elems)
	reqs := make([]RawRequest, len(elems))
	for i := range elems {
		params, err := encodeParams(elems[i].Method, elems[i].Params)
		if err != nil {
			return invalidParam(err)
		}
		reqs[i] = RawRequest{Method: elems[i].Method, Params: params}
	}
	// 中间件链把实际应答的节点写进 ctx 携带的 Peer：复用调用方预注入的，否则挂一个本地的。
	peer, ok := selector.FromPeerContext(ctx)
	if !ok {
		peer = &selector.Peer{}
		ctx = selector.NewPeerContext(ctx, peer)
	}
	responses, err := c.BatchRaw(ctx, reqs, opts...)
	if err != nil {
		return err
	}
	node := peer.Node()
	for i := range elems {
		if responses[i].Error != nil {
			elems[i].Error = NewClassifiedError(responses[i].Error, c.classifyIn(elems[i].Method, node, responses[i].Error))
			continue
		}
		if err := decodeResult(responses[i].Result, elems[i].Result); err != nil {
			elems[i].Error = NewClassifiedError(fmt.Errorf("jsonrpc: decode result of %s: %w", elems[i].Method, err), DefaultClassification(KindInvalidRequest))
		}
	}
	return nil
}

// clearErrors 清掉 elems 上每一项的 Error。
func clearErrors(elems []BatchElem) {
	for i := range elems {
		elems[i].Error = nil
	}
}

// Classify 用客户端的分类链判定 err 并返回归一化后的结论；err 为 nil 时返回成功的结论。
// 调用不带 method 与节点（分别是空串与 nil），依赖它们的链专属分类器在这里只能按未知处理：
// 需要带完整上下文的单项结论时用 Batch，它把结论写进 BatchElem.Error。
func (c *HTTPClient) Classify(err error) ErrorClassification {
	if err == nil {
		return ErrorClassification{Outcome: selector.OutcomeSuccess}
	}
	return c.classifyIn("", nil, err)
}

// Selector 返回 WithSelector 注入的 selector；直连模式返回 nil。
func (c *HTTPClient) Selector() selector.Selector { return c.sel }

// HTTPClient 返回实际使用的 *http.Client；侧路调用（如 TRON 的 /wallet/*）可以用它共享同一个连接池。
func (c *HTTPClient) HTTPClient() *http.Client { return c.httpClient }

// Endpoint 返回构造时传入的逻辑 endpoint（已脱敏），可能为空；它不随实际命中的节点变化。
func (c *HTTPClient) Endpoint() string { return c.endpoint }

// bindRequests 校验 reqs 并为每个请求分配客户端级单调递增的 ID（从 1 起，同一个客户端内不重复）。
func (c *HTTPClient) bindRequests(reqs []RawRequest) ([]WireRequest, error) {
	wire := make([]WireRequest, len(reqs))
	for i, req := range reqs {
		if req.Method == "" {
			return nil, fmt.Errorf("jsonrpc: method of request %d is empty", i)
		}
		params, err := encodeParams(req.Method, req.Params)
		if err != nil {
			return nil, err
		}
		wire[i] = WireRequest{ID: c.nextID.Add(1), Method: req.Method, Params: params}
	}
	return wire, nil
}

// roundTrip 编码请求并经 Call 中间件链发出。
func (c *HTTPClient) roundTrip(ctx context.Context, info *CallInfo, wire []WireRequest, call *callOptions, decode decodeFunc) (any, error) {
	body, err := encodeRequests(c.version, wire)
	if err != nil {
		return nil, invalidParam(err)
	}
	return c.invoke(ctx, info, body, wire, call, decode)
}

// invalidParam 把调用方的入参错误包成确定性结论：KindInvalidRequest，不罚分、不重试。
func invalidParam(err error) error {
	return NewClassifiedError(err, DefaultClassification(KindInvalidRequest))
}

// directScheme 解析直连 endpoint 的协议，解析失败时返回空串。
func directScheme(endpoint string) string {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}
	return parsed.Scheme
}

// decodeResult 把 raw 解码进 result；result 为 nil 时丢弃 raw。它与 encoding/json 的规则一致，
// JSON null 解码进非指针类型不报错。
func decodeResult(raw json.RawMessage, result any) error {
	if result == nil {
		return nil
	}
	return json.Unmarshal(raw, result)
}
