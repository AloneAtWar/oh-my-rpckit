package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// capturedRequest 是测试服务端从请求体解码出的单个线上请求。
type capturedRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// seenRequest 是测试服务端记录的一次 HTTP 请求。
type seenRequest struct {
	method string
	path   string
	header http.Header
	body   []byte
}

// requestRecorder 并发安全地记录测试服务端收到的请求。
type requestRecorder struct {
	mu       sync.Mutex
	requests []seenRequest
}

// record 读取并保存 r，返回解码后的线上请求供 handler 使用：单个请求是对象，批次是数组。
// 读请求体或解码失败时返回错误。
func (rec *requestRecorder) record(r *http.Request) ([]capturedRequest, error) {
	body, err := io.ReadAll(r.Body)
	rec.mu.Lock()
	rec.requests = append(rec.requests, seenRequest{method: r.Method, path: r.URL.Path, header: r.Header.Clone(), body: body})
	rec.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return decodeCapturedRequests(body)
}

// snapshot 返回至今收到的请求副本。
func (rec *requestRecorder) snapshot() []seenRequest {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return slices.Clone(rec.requests)
}

// count 返回至今收到的请求数。
func (rec *requestRecorder) count() int {
	return len(rec.snapshot())
}

// decodeCapturedRequests 解码请求体：单个请求是对象，批次是数组；两种情况都按数组返回。
func decodeCapturedRequests(body []byte) ([]capturedRequest, error) {
	body = bytes.TrimSpace(body)
	if len(body) > 0 && body[0] == '[' {
		var batch []capturedRequest
		return batch, json.Unmarshal(body, &batch)
	}
	var single capturedRequest
	if err := json.Unmarshal(body, &single); err != nil {
		return nil, err
	}
	return []capturedRequest{single}, nil
}

// writeJSON 以 status 写出 v 的 JSON 编码；关闭 HTML 转义，嵌入的原始 JSON 片段原样输出。
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(v)
}

// withRequestID 把 body 里的 %s 换成请求 id；没有占位符时原样返回。
func withRequestID(body string, id json.RawMessage) string {
	if !strings.Contains(body, "%s") {
		return body
	}
	return fmt.Sprintf(body, string(id))
}

// writeResult 以 status 写出 result 为 result 的 2.0 应答；id 是回显的原始 JSON（如 "7" 或 null）。
func writeResult(w http.ResponseWriter, status int, id, result string) {
	writeJSON(w, status, map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "result": json.RawMessage(result)})
}

// writeError 写出携带 JSON-RPC 错误对象与可选 data 的应答；id 是回显的原始 JSON。
func writeError(w http.ResponseWriter, status int, id string, code int, message string, data string) {
	object := map[string]any{"code": code, "message": message}
	if data != "" {
		object["data"] = json.RawMessage(data)
	}
	writeJSON(w, status, map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "error": object})
}

// mustClient 构造直连 srv 的客户端，共用 srv 的 HTTP 客户端；失败时终止测试。
func mustClient(t *testing.T, srv *httptest.Server, opts ...Option) *HTTPClient {
	t.Helper()
	client, err := NewClient(srv.URL, append([]Option{WithHTTPClient(srv.Client())}, opts...)...)
	if err != nil {
		t.Fatalf("NewClient(%s): %v", srv.URL, err)
	}
	return client
}

// mustSelectorClient 构造使用 sel 的客户端；失败时终止测试。
func mustSelectorClient(t *testing.T, sel selector.Selector, opts ...Option) *HTTPClient {
	t.Helper()
	client, err := NewClient("logical", append([]Option{WithSelector(sel)}, opts...)...)
	if err != nil {
		t.Fatalf("NewClient with selector: %v", err)
	}
	return client
}

// testNode 构造一个 http 静态节点，ID 为 id，带上 opts 这些节点选项；失败时终止测试。
func testNode(t *testing.T, id, address string, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	node, err := selector.NewNode(id, "http", address, opts...)
	if err != nil {
		t.Fatalf("NewNode(%q, %q): %v", id, address, err)
	}
	return node
}

// classificationOf 取出 err 的分类结论，没有分类过时终止测试。
func classificationOf(t *testing.T, err error) ErrorClassification {
	t.Helper()
	classification, ok := ClassificationOf(err)
	if !ok {
		t.Fatalf("ClassificationOf(%v) = false, want the error to be classified", err)
	}
	return classification
}

// transportFunc 把函数适配成 NodeTransport，测试用它记录 NodeRequest 或模拟应答。
type transportFunc func(ctx context.Context, req *NodeRequest) (*NodeResponse, error)

// Send 调用 f 本身。
func (f transportFunc) Send(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
	return f(ctx, req)
}

// okResponse 用应答体构造一个 200 的 NodeResponse。
func okResponse(body string) *NodeResponse {
	return &NodeResponse{StatusCode: http.StatusOK, Header: http.Header{}, Body: []byte(body)}
}

// newEchoServer 启动把每个请求回显为 result = params 的 2.0 测试服务端，批次按逆序应答，
// 用来验证按 id 关联。返回的服务端在测试结束时自动关闭。
func newEchoServer(t *testing.T) (*httptest.Server, *requestRecorder) {
	t.Helper()
	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests, err := rec.record(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for i := len(requests) - 1; i >= 0; i-- {
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": requests[i].ID, "result": requests[i].Params})
		}
		// 与请求同形：单个请求应答对象，批次应答逆序数组。
		if len(responses) == 1 {
			writeJSON(w, http.StatusOK, responses[0])
			return
		}
		writeJSON(w, http.StatusOK, responses)
	}))
	t.Cleanup(server.Close)
	return server, rec
}

// decodeRequest 读取并解码请求体；读不出合法请求时返回 nil。
func decodeRequest(r *http.Request) []capturedRequest {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil
	}
	requests, err := decodeCapturedRequests(body)
	if err != nil {
		return nil
	}
	return requests
}

// callRawErr 返回 CallRaw 的错误，用于只关心错误的断言。
func callRawErr(ctx context.Context, client *HTTPClient, method string, params json.RawMessage) error {
	_, err := client.CallRaw(ctx, method, params)
	return err
}

// batchRawErr 返回 BatchRaw 的错误，用于只关心错误的断言。
func batchRawErr(ctx context.Context, client *HTTPClient, reqs []RawRequest) error {
	_, err := client.BatchRaw(ctx, reqs)
	return err
}

// isEmptyResponse 报告 resp 是否是失败路径返回的零值响应。RawResponse 含切片字段不能直接比较。
func isEmptyResponse(resp RawResponse) bool {
	return resp.Result == nil && !resp.HasResult && resp.Error == nil
}

// pickFirstBalancer 总是选第一个候选节点的 Balancer：选点结果完全由 Exclude 与节点顺序决定，
// 让测试可以精确断言「选到了谁」。fail 非 nil 时 Pick 直接返回它，用来模拟选点失败。
type pickFirstBalancer struct{ fail error }

// Pick 返回第一个候选节点，并给出一个什么都不做的 done。
func (b pickFirstBalancer) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	switch {
	case b.fail != nil:
		return nil, nil, b.fail
	case len(nodes) == 0:
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonEmptyPool}
	}
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

// doneRecorder 把每次 Pick 的请求意图与每次 done 的 DoneInfo 记下来的 Balancer，选点委托给 inner。
type doneRecorder struct {
	inner selector.Balancer
	mu    sync.Mutex
	picks []selector.PickRequest
	dones []selector.DoneInfo
}

// Pick 记录请求意图后委托给 inner，并把 done 包一层以记录回灌。
func (d *doneRecorder) Pick(ctx context.Context, req selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	d.mu.Lock()
	d.picks = append(d.picks, req)
	d.mu.Unlock()
	node, done, err := d.inner.Pick(ctx, req, nodes)
	if err != nil {
		return nil, nil, err
	}
	return node, func(ctx context.Context, info selector.DoneInfo) {
		d.mu.Lock()
		d.dones = append(d.dones, info)
		d.mu.Unlock()
		done(ctx, info)
	}, nil
}

// pickList 返回至今每次 Pick 收到的请求意图副本。
func (d *doneRecorder) pickList() []selector.PickRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.picks)
}

// doneList 返回至今每次回灌的 DoneInfo 副本。
func (d *doneRecorder) doneList() []selector.DoneInfo {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.dones)
}

// newRecordingSelector 构造用 pickFirstBalancer 选点并记录 DoneInfo 的选择器，并发布 nodes。
func newRecordingSelector(t *testing.T, nodes ...selector.Node) (*selector.DefaultSelector, *doneRecorder) {
	t.Helper()
	rec := &doneRecorder{inner: pickFirstBalancer{}}
	sel := selector.NewDefaultSelector(rec)
	sel.Apply(nodes)
	return sel, rec
}

// newNodeServer 启动 handler 作为测试服务端，返回地址指向它的节点（带上 opts 这些节点选项）；
// 服务端在测试结束时关闭。
func newNodeServer(t *testing.T, id string, handler http.HandlerFunc, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return testNode(t, id, server.URL, opts...)
}

// staticNode 启动一个对每个请求都回显 id、result 固定为 result 的节点服务端，
// 返回节点与它的请求计数。
func staticNode(t *testing.T, id, result string) (selector.Node, *atomic.Int32) {
	t.Helper()
	return scriptedNode(t, id, 0, result)
}

// scriptedNode 启动按脚本应答的节点服务端：前 failures 个请求回 502，之后的请求 result 固定为
// result；返回节点与它的请求计数。
func scriptedNode(t *testing.T, id string, failures int32, result string) (selector.Node, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	node := newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		if hits.Load() <= failures {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for i := len(requests) - 1; i >= 0; i-- {
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": requests[i].ID, "result": json.RawMessage(result)})
		}
		if len(responses) == 1 {
			writeJSON(w, http.StatusOK, responses[0])
			return
		}
		writeJSON(w, http.StatusOK, responses)
	})
	return node, &hits
}

// strconvItoa 是测试里把请求 ID 写进应答体的简写。
func strconvItoa(id int64) string { return strconv.FormatInt(id, 10) }
