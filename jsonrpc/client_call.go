package jsonrpc

import (
	"context"
	"errors"
	"fmt"
	"slices"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// decodeFunc 把一次节点应答解码成对外结果。wire 是本次发送的请求，node 是给出应答的节点。
type decodeFunc func(ctx context.Context, node selector.Node, resp *NodeResponse, wire []WireRequest) attemptResult

// batchItemError 是批次中一项的错误连同它的 method：归并结论时分类器要看到出错的 method，而不是
// 整批的操作名。
type batchItemError struct {
	method string
	err    error
}

// attemptResult 汇总一次节点尝试的结果，供 done 回灌与对外返回。
type attemptResult struct {
	// value 是对外返回的值：RawResponse 或 []RawResponse；整次调用出错时为 nil。
	value any
	// err 是整次调用的错误：传输错误、协议错误，或单次应答里的错误对象。
	err error
	// classification 是 err 的结论，由 callNode 在回灌前算好：回灌给 Balancer 的结论与返回给调用方的
	// *ClassifiedError 共用这一份，依赖 method 或节点的分类器在两处看到的是同一个上下文。
	classification ErrorClassification
	// itemErrs 是批次中各项的错误（服务端错误对象、缺失应答、ResultInspector 的改判），用于归并结论。
	itemErrs []batchItemError
	// overrides 是 ResultInspector 只覆写记账结论的裁决（InspectResult.Outcome，Err 为 nil 且 Outcome
	// 不为 OutcomeAuto 的合法取值）：单次调用至多一项，批次里每个这样的响应项一项。它们只参与回灌结论
	// 的归并，不影响对外返回的 value 与 err。
	overrides []selector.Outcome
	// attrs 与 replyMD 是 ResultInspector 附加的回灌信息。
	attrs   selector.Attrs
	replyMD selector.ReplyMD
}

// invoke 先确保 ctx 携带 Peer（不覆盖调用方预注入的），注入 Transporter，再运行 Call 中间件链。
// 中间件链返回的错误在这里统一归一化为 *ClassifiedError。
func (c *HTTPClient) invoke(ctx context.Context, info *CallInfo, body []byte, wire []WireRequest,
	call *callOptions, decode decodeFunc,
) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = withPeer(ctx)
	ctx = c.newTransporter(ctx, info.Operation, info.Method)
	terminal := kratos.Handler(func(ctx context.Context, _ any) (any, error) {
		return c.callNode(ctx, info.Operation, body, wire, call, decode)
	})
	handler := terminal
	for i := len(c.middlewares) - 1; i >= 0; i-- {
		handler = c.middlewares[i](handler)
	}
	value, err := handler(ctx, info)
	switch {
	case err != nil:
		return nil, c.ensureClassified(info.Operation, err)
	case value == nil:
		return nil, errNoMiddlewareResult
	}
	return value, nil
}

// callNode 是中间件链的终点：Select → NodeMiddleware → NodeTransport.Send → 解码 → done。
// 选点之后无论成功还是失败，done 都恰好回灌一次；选点失败时没有 done，selector 的结构化原因原样保留。
func (c *HTTPClient) callNode(ctx context.Context, operation string, body []byte, wire []WireRequest,
	call *callOptions, decode decodeFunc,
) (any, error) {
	node, done, err := c.selectNode(ctx, operation, call.selects)
	if err != nil {
		return nil, fmt.Errorf("jsonrpc: select node for %s: %w", operation, err)
	}
	req := c.newNodeRequest(node, operation, body, wire, call)
	result := c.attempt(ctx, node, req, wire, decode)
	// 错误只分类一次：回灌给 Balancer 的结论与交给外层中间件、调用方的 *ClassifiedError 是同一份。
	if result.err != nil {
		result.classification = c.classifyIn(operation, node, result.err)
	}
	c.report(ctx, node, done, req, result)
	if result.err != nil {
		return nil, withClassification(result.err, result.classification)
	}
	return result.value, nil
}

// attempt 在 node 上完成一次发送与解码。
func (c *HTTPClient) attempt(ctx context.Context, node selector.Node, req *NodeRequest,
	wire []WireRequest, decode decodeFunc,
) attemptResult {
	resp, err := c.send(ctx, req)
	if err == nil {
		resp, err = acceptableResponse(resp)
	}
	if err != nil {
		return attemptResult{err: err}
	}
	return decode(ctx, node, resp, wire)
}

// report 把一次尝试的结果回灌给 Balancer：单次调用的错误按 callNode 已经算好的结论记账；批次按
// 各项错误归并出一个结论（见 reduceClassifications），每一项都以它自己的 method 分类；没有错误记成功。
// ResultInspector 只覆写记账结论的裁决（InspectResult.Outcome）在这里与各项错误、彼此之间按同一套优先级
// 归并（见 reduceOutcomes）：一个所有项都只覆写为 OutcomeDataUnavailable 的批次回灌 OutcomeDataUnavailable，
// 另一项有更严重错误的批次（节点错误、限流）以更严重的结论为准。ResultInspector 附加的 Attrs 与
// ReplyMD 在任何情况下都带上。
//
// req 携带 OutcomeFilter 时（自定义传输在 Send 返回前挂上的按次尝试过滤器），回灌前用它转换
// info.Outcome，被改写为 OutcomeCanceled 时同时清零 RetryAfter。过滤器只作用于这份 DoneInfo：
// result.err 与 result.classification 原样不动，返回给调用方和外层 Failover 的 *ClassifiedError 不受影响。
func (c *HTTPClient) report(ctx context.Context, node selector.Node, done selector.DoneFunc, req *NodeRequest, result attemptResult) {
	if done == nil {
		return
	}
	info := selector.DoneInfo{Attrs: result.attrs, ReplyMD: result.replyMD}
	switch {
	case result.err != nil:
		info.Err, info.Outcome, info.RetryAfter = result.err, result.classification.Outcome, result.classification.RetryAfter
	case len(result.itemErrs) > 0:
		errs := make([]error, 0, len(result.itemErrs))
		classes := make([]ErrorClassification, 0, len(result.itemErrs))
		for _, item := range result.itemErrs {
			errs = append(errs, item.err)
			classes = append(classes, c.classifyIn(item.method, node, item.err))
		}
		reduced := reduceClassifications(classes)
		info.Err, info.Outcome, info.RetryAfter = errors.Join(errs...), reduceOutcomes(reduced.Outcome, result.overrides), reduced.RetryAfter
	default:
		info.Outcome = reduceOutcomes(selector.OutcomeSuccess, result.overrides)
	}
	if req != nil && req.OutcomeFilter != nil {
		if filtered := req.OutcomeFilter(info.Outcome); filtered != info.Outcome {
			info.Outcome = filtered
			if filtered == selector.OutcomeCanceled {
				info.RetryAfter = 0
			}
		}
	}
	done(ctx, info)
}

// ensureClassified 保证 err 链上带有归一化的分类：已经分类过的原样返回（callNode 已经带着 method 与
// 节点分过类）；中间件自己返回的错误在这里按 operation 分类。选点失败（包装 selector.ErrNoAvailable
// 或 ErrPinnedNodeUnavailable）保留 selector 的结构化原因，不做分类。
func (c *HTTPClient) ensureClassified(operation string, err error) error {
	if err == nil {
		return nil
	}
	var classified *ClassifiedError
	if errors.As(err, &classified) {
		return err
	}
	return withClassification(err, c.classifyIn(operation, nil, err))
}

// withClassification 用 classification 包装 err。选点类的错误（包装 selector.ErrNoAvailable 或
// ErrPinnedNodeUnavailable）保留 selector 的结构化原因，不归一化为 *ClassifiedError。
func withClassification(err error, classification ErrorClassification) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, selector.ErrNoAvailable) || errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		return err
	}
	return NewClassifiedError(err, classification)
}

// classifyIn 用客户端的分类链判定 err。err 里的 *HTTPError 所带的状态码与应答头由 classifyError
// 自己取出来交给分类器。
func (c *HTTPClient) classifyIn(method string, node selector.Node, err error) ErrorClassification {
	classification, _ := classifyError(c.classifier, ClassifyContext{Method: method, Node: node}, err)
	return classification
}

// decodeSingle 解码单次应答：响应 id 必须属于本次请求，携带错误对象或缺少 result 都作为本次调用的
// 错误返回；成功应答最后交给 ResultInspector 检视。
func (c *HTTPClient) decodeSingle(_ context.Context, node selector.Node, resp *NodeResponse, wire []WireRequest) attemptResult {
	req := wire[0]
	parsed, err := decodeEnvelope(resp.Body)
	if err != nil {
		return attemptResult{err: err}
	}
	if !parsed.matchesRequest(req.ID) {
		return attemptResult{err: fmt.Errorf("%w: response for %s carries a foreign id", ErrIDMismatch, req.Method)}
	}
	switch {
	case parsed.response.Error != nil:
		return attemptResult{err: parsed.response.Error}
	case !parsed.response.HasResult:
		return attemptResult{err: fmt.Errorf("%w: response for %s has no result field", ErrNoResult, req.Method)}
	}
	result := attemptResult{value: parsed.response}
	verdict := c.inspect(InspectContext{Method: req.Method, Params: req.Params, Node: node}, parsed.response)
	result.attrs, result.replyMD = verdict.Attrs, verdict.ReplyMD
	switch {
	case verdict.Err != nil:
		result.value, result.err = nil, verdict.Err
	case verdict.Outcome != selector.OutcomeAuto:
		// 只覆写记账结论：应答原样交给调用方，不报错，外层 Failover 也不会重试。
		result.overrides = append(result.overrides, verdict.Outcome)
	}
	return result
}

// decodeBatch 解码批次应答并按请求顺序对回：单项错误留在响应项里，成功项逐个交给 ResultInspector，
// 改判的项变成错误项，只覆写记账结论的项（InspectResult.Outcome）原样保留、结论记下来随整批归并；
// 只有整批失败才是本次调用的错误。ResultInspector 以折叠方式工作：每个成功项都能看到前面各项累计的
// Attrs 与 ReplyMD，并返回完整的一组，裁决里的 nil ReplyMD 表示保持不变。
func (c *HTTPClient) decodeBatch(_ context.Context, node selector.Node, resp *NodeResponse, wire []WireRequest) attemptResult {
	responses, err := decodeBatch(resp.Body, wire)
	if err != nil {
		return attemptResult{err: err}
	}
	result := attemptResult{value: responses}
	for i := range responses {
		if responses[i].Error != nil {
			result.itemErrs = append(result.itemErrs, batchItemError{method: wire[i].Method, err: responses[i].Error})
			continue
		}
		verdict := c.inspect(InspectContext{
			Method:  wire[i].Method,
			Params:  wire[i].Params,
			Node:    node,
			Attrs:   result.attrs,
			ReplyMD: result.replyMD,
		}, responses[i])
		result.attrs = verdict.Attrs
		if verdict.ReplyMD != nil {
			result.replyMD = verdict.ReplyMD
		}
		switch {
		case verdict.Err != nil:
			responses[i] = RawResponse{Error: &RPCError{
				Message: fmt.Sprintf("result of %s rejected by the result inspector", wire[i].Method),
				cause:   verdict.Err,
			}}
			result.itemErrs = append(result.itemErrs, batchItemError{method: wire[i].Method, err: responses[i].Error})
		case verdict.Outcome != selector.OutcomeAuto:
			// 与单次调用同一口径：响应项不动，只把结论记下来随整批归并。
			result.overrides = append(result.overrides, verdict.Outcome)
		}
	}
	return result
}

// inspect 在配置了 ResultInspector 时检视一个成功应答；没有配置时原样返回上下文里已累计的信息。
func (c *HTTPClient) inspect(cxt InspectContext, resp RawResponse) InspectResult {
	if c.inspector == nil {
		return InspectResult{Attrs: cxt.Attrs, ReplyMD: cxt.ReplyMD}
	}
	return c.inspector.InspectResult(cxt, resp)
}

// selectNode 为一次尝试选出节点。直连模式返回 ID 为 "direct" 的静态节点并写入 Peer，没有 done；
// WithSelector 模式以 operation 作为 Operation 选点，命中节点由 selector 写入 Peer。
// ctx 携带 PinSession 时整段会话固定在首次选中的节点上（见 selectPinned）；callOpts 最后应用。
func (c *HTTPClient) selectNode(ctx context.Context, operation string, callOpts []selector.SelectOption) (selector.Node, selector.DoneFunc, error) {
	if c.sel == nil {
		if peer, ok := selector.FromPeerContext(ctx); ok {
			peer.SetNode(c.directNode)
		}
		if session, ok := PinSessionFromContext(ctx); ok {
			session.setNodeID(c.directNode.ID())
		}
		return c.directNode, nil, nil
	}
	opts := make([]selector.SelectOption, 0, len(callOpts)+2)
	opts = append(opts, selector.WithOperation(operation))
	if session, ok := PinSessionFromContext(ctx); ok {
		return c.selectPinned(ctx, session, opts, callOpts)
	}
	return c.sel.Select(ctx, append(opts, callOpts...)...)
}

// selectPinned 让 PinSession 固定在同一个节点上：
//   - 快速路径（已 Pin）：带 selector.WithPin 直接选点，不进锁；
//   - 首次选点路径（尚未 Pin）：session.mu 只包裹内存级 Select，绝不跨网络 I/O。拿到锁后先
//     double-check，等锁期间已有并发子调用完成 Pin 就沿用它的节点；否则选点成功后记录 Node.ID()
//     再释放锁，因此首个网络操作即使是并发多批次，所有子调用也固定在同一节点上。
//
// 被 Pin 的节点已不在池中、被冷却或被 Exclude 时，selector 返回包装 selector.ErrPinnedNodeUnavailable
// 的错误，原样保留在错误链中，由 DoPinned 或调用方重开一轮。
func (c *HTTPClient) selectPinned(ctx context.Context, session *PinSession, opts, callOpts []selector.SelectOption) (selector.Node, selector.DoneFunc, error) {
	if id := session.NodeID(); id != "" {
		return c.sel.Select(ctx, pinnedOptions(opts, id, callOpts)...)
	}
	session.mu.Lock()
	if id := session.NodeID(); id != "" {
		session.mu.Unlock()
		return c.sel.Select(ctx, pinnedOptions(opts, id, callOpts)...)
	}
	node, done, err := c.sel.Select(ctx, append(opts, callOpts...)...)
	if err == nil {
		session.setNodeID(node.ID())
	}
	session.mu.Unlock()
	return node, done, err
}

// newNodeRequest 为一次节点尝试构造 NodeRequest：地址取 Node.Address()，请求头是静态头叠加单次调用头，
// Version 取客户端的协议版本供自定义传输读取。
func (c *HTTPClient) newNodeRequest(node selector.Node, operation string, body []byte, wire []WireRequest, call *callOptions) *NodeRequest {
	header := cloneHeader(c.headers)
	mergeHeader(header, call.headers)
	return &NodeRequest{
		Node:      node,
		URL:       node.Address(),
		Header:    header,
		Body:      body,
		Requests:  wire,
		Operation: operation,
		NoBatch:   call.noBatch,
		Version:   c.version,
	}
}

// send 依次经过节点级中间件与 NodeTransport；传输在没有错误时返回 nil 应答视为契约违反。
func (c *HTTPClient) send(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
	resp, err := chainNodeMiddleware(c.nodeMiddlewares, c.transport.Send)(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, errNilNodeResponse
	}
	return resp, nil
}

// acceptableResponse 校验自定义传输返回的应答：不是 2xx 的应答转成 *HTTPError，避免绕过 HTTP 错误处理。
func acceptableResponse(resp *NodeResponse) (*NodeResponse, error) {
	if resp == nil {
		return nil, errNilNodeResponse
	}
	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		return resp, nil
	}
	return nil, newHTTPErrorFromBody(resp.StatusCode, resp.Header, resp.Body, now())
}

// pinnedOptions 在基础选项之后依次追加 WithPin 与单次调用的显式选项。
func pinnedOptions(opts []selector.SelectOption, id string, callOpts []selector.SelectOption) []selector.SelectOption {
	pinned := append(slices.Clone(opts), selector.WithPin(id))
	return append(pinned, callOpts...)
}
