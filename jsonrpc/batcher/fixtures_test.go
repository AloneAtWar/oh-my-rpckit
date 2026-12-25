package batcher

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
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// wireCall 是测试服务端或桩传输看到的一个线上请求。
type wireCall struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// decodeWire 解码请求体或应答体：单个请求是对象，批次是数组；两种情况都按数组返回。
func decodeWire(body []byte) ([]wireCall, error) {
	body = bytes.TrimSpace(body)
	if len(body) > 0 && body[0] == '[' {
		var batch []wireCall
		return batch, json.Unmarshal(body, &batch)
	}
	var single wireCall
	if err := json.Unmarshal(body, &single); err != nil {
		return nil, err
	}
	return []wireCall{single}, nil
}

// readWire 读取并解码 r 的请求体；读不出合法请求时返回 nil。
func readWire(r *http.Request) []wireCall {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil
	}
	calls, err := decodeWire(body)
	if err != nil {
		return nil
	}
	return calls
}

// writeJSON 以 status 写出 v 的 JSON 编码；关闭 HTML 转义，嵌入的原始 JSON 片段原样输出。
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(v)
}

// echoElements 为 calls 构造回显应答：result 是 "<method>|<params>"，id 原样回显；reverse 时按逆序应答，
// 用来验证按 id 关联而不是按下标。
func echoElements(calls []wireCall, reverse bool) []map[string]any {
	elements := make([]map[string]any, 0, len(calls))
	for i := len(calls) - 1; i >= 0; i-- {
		at := i
		if !reverse {
			at = len(calls) - 1 - i
		}
		elements = append(elements, map[string]any{
			"jsonrpc": "2.0",
			"id":      calls[at].ID,
			"result":  calls[at].Method + "|" + string(calls[at].Params),
		})
	}
	return elements
}

// writeResponse 以 status 写出应答：一个元素时应答对象，多个元素时应答数组。
func writeResponse(w http.ResponseWriter, status int, elements []map[string]any) {
	if len(elements) == 1 {
		writeJSON(w, status, elements[0])
		return
	}
	writeJSON(w, status, elements)
}

// nodeServer 是测试用的节点服务端：记录每个 HTTP 请求里的线上请求，并维护它的节点与命中数。
type nodeServer struct {
	node    selector.Node
	server  *httptest.Server
	hits    atomic.Int32
	mu      sync.Mutex
	batches [][]wireCall
}

// record 记下 r 里的线上请求，返回解码结果供 handler 使用。
func (s *nodeServer) record(r *http.Request) []wireCall {
	s.hits.Add(1)
	calls := readWire(r)
	s.mu.Lock()
	s.batches = append(s.batches, calls)
	s.mu.Unlock()
	return calls
}

// batchSizes 返回至今每个 HTTP 请求携带的请求数，按到达顺序。
func (s *nodeServer) batchSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	sizes := make([]int, len(s.batches))
	for i, batch := range s.batches {
		sizes[i] = len(batch)
	}
	return sizes
}

// newNodeServer 启动 handler 作为 ID 为 id 的节点服务端，节点带上 opts；服务端在测试结束时关闭。
func newNodeServer(t *testing.T, id string, handler http.HandlerFunc, opts ...selector.NodeOption) *nodeServer {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	node, err := selector.NewNode(id, "http", server.URL, opts...)
	if err != nil {
		t.Fatalf("NewNode(%q): %v", id, err)
	}
	return &nodeServer{node: node, server: server}
}

// echoNode 启动回显节点：每个请求的 result 是 "<method>|<params>"，批次按逆序应答。
func echoNode(t *testing.T, id string, opts ...selector.NodeOption) *nodeServer {
	t.Helper()
	var s *nodeServer
	s = newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		if calls := s.record(r); calls != nil {
			writeResponse(w, http.StatusOK, echoElements(calls, true))
		}
	}, opts...)
	return s
}

// statusNode 启动对每个请求都回 status 的节点服务端。
func statusNode(t *testing.T, id string, status int, opts ...selector.NodeOption) *nodeServer {
	t.Helper()
	var s *nodeServer
	s = newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		s.record(r)
		w.WriteHeader(status)
	}, opts...)
	return s
}

// rpcErrorNode 启动对每个请求都回给定 JSON-RPC 错误码的节点服务端。
func rpcErrorNode(t *testing.T, id string, code int, opts ...selector.NodeOption) *nodeServer {
	t.Helper()
	var s *nodeServer
	s = newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		calls := s.record(r)
		if calls == nil {
			return
		}
		elements := make([]map[string]any, 0, len(calls))
		for _, call := range calls {
			elements = append(elements, map[string]any{
				"jsonrpc": "2.0",
				"id":      call.ID,
				"error":   map[string]any{"code": code, "message": "injected by test"},
			})
		}
		writeResponse(w, http.StatusOK, elements)
	}, opts...)
	return s
}

// recorded 是桩传输记下的一次发送。
type recorded struct {
	URL       string
	Header    http.Header
	Body      []byte
	Requests  []jsonrpc.WireRequest
	Version   jsonrpc.Version
	Operation string
	// wire 是 Body 解码后的线上请求。
	wire []wireCall
	// Ctx 是底层传输收到的 context。
	Ctx context.Context
}

// recorder 是记录每次发送的桩传输：respond 非 nil 时由它决定应答，否则按回显规则应答。
type recorder struct {
	mu      sync.Mutex
	calls   []*recorded
	respond func(index int, call *recorded) (*jsonrpc.NodeResponse, error)
}

// Send 记下 req 后交由 respond 应答。
func (r *recorder) Send(ctx context.Context, req *jsonrpc.NodeRequest) (*jsonrpc.NodeResponse, error) {
	call := &recorded{
		URL:       req.URL,
		Header:    req.Header.Clone(),
		Body:      bytes.Clone(req.Body),
		Requests:  slices.Clone(req.Requests),
		Version:   req.Version,
		Operation: req.Operation,
		Ctx:       ctx,
	}
	call.wire, _ = decodeWire(call.Body)
	r.mu.Lock()
	r.calls = append(r.calls, call)
	index, respond := len(r.calls)-1, r.respond
	r.mu.Unlock()
	if respond != nil {
		return respond(index, call)
	}
	return echoResponse(call), nil
}

// snapshot 返回至今每次发送的副本。
func (r *recorder) snapshot() []*recorded {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// echoResponse 为 call 构造回显应答，批次按逆序应答。
func echoResponse(call *recorded) *jsonrpc.NodeResponse {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	elements := echoElements(call.wire, true)
	if len(elements) == 1 {
		_ = encoder.Encode(elements[0])
	} else {
		_ = encoder.Encode(elements)
	}
	return &jsonrpc.NodeResponse{StatusCode: http.StatusOK, Header: http.Header{}, Body: bytes.TrimRight(buf.Bytes(), "\n")}
}

// okResponse 用应答体构造一个 200 的 NodeResponse。
func okResponse(body string) *jsonrpc.NodeResponse {
	return &jsonrpc.NodeResponse{StatusCode: http.StatusOK, Header: http.Header{}, Body: []byte(body)}
}

// testNode 构造一个地址为 http://<id> 的静态节点，带上 opts；失败时终止测试。
func testNode(t *testing.T, id string, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	node, err := selector.NewNode(id, "http", "http://"+id, opts...)
	if err != nil {
		t.Fatalf("NewNode(%q): %v", id, err)
	}
	return node
}

// newRequest 为 node 构造一次单请求尝试：ID 为 id，线上体是与 jsonrpc 客户端同形的单个 JSON 对象。
func newRequest(node selector.Node, id int64, method, params string) *jsonrpc.NodeRequest {
	wire := []jsonrpc.WireRequest{{ID: id, Method: method, Params: json.RawMessage(params)}}
	body, _ := encodeJSON(newBatchElement(&jsonrpc.NodeRequest{Requests: wire, Version: jsonrpc.Version20}, id))
	return &jsonrpc.NodeRequest{
		Node:      node,
		URL:       node.Address(),
		Header:    http.Header{},
		Body:      body,
		Requests:  wire,
		Operation: method,
		Version:   jsonrpc.Version20,
	}
}

// outcome 是一次 Send 的结果连同它的耗时。
type outcome struct {
	resp    *jsonrpc.NodeResponse
	err     error
	elapsed time.Duration
}

// sendAll 用独立的协程并发发送 reqs（每个都有自己的 context），按下标返回结果。
func sendAll(transport jsonrpc.NodeTransport, reqs ...*jsonrpc.NodeRequest) []outcome {
	return sendWithContext(context.Background(), transport, reqs)
}

// sendAllWithTimeout 并发发送 reqs，每个请求的 context 在 timeout 后结束，按下标返回结果。
func sendAllWithTimeout(transport jsonrpc.NodeTransport, timeout time.Duration, reqs ...*jsonrpc.NodeRequest) []outcome {
	results := make([]outcome, len(reqs))
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			resp, err := transport.Send(ctx, req)
			results[i] = outcome{resp: resp, err: err}
		}()
	}
	wg.Wait()
	return results
}

// sendWithContext 以 parent 为每个请求的 context 并发发送 reqs，按下标返回结果与各自的耗时。
func sendWithContext(parent context.Context, transport jsonrpc.NodeTransport, reqs []*jsonrpc.NodeRequest) []outcome {
	results := make([]outcome, len(reqs))
	var wg sync.WaitGroup
	start := time.Now()
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := transport.Send(parent, req)
			results[i] = outcome{resp: resp, err: err, elapsed: time.Since(start)}
		}()
	}
	wg.Wait()
	return results
}

// requestsOf 把 "method|params" 文本变成发给 node 的请求，第 i 个请求的 ID 是 100+i。
func requestsOf(node selector.Node, texts []string) []*jsonrpc.NodeRequest {
	reqs := make([]*jsonrpc.NodeRequest, 0, len(texts))
	for i, text := range texts {
		method, params, _ := strings.Cut(text, "|")
		reqs = append(reqs, newRequest(node, int64(100+i), method, params))
	}
	return reqs
}

// sentDirectly 报告 call 是不是一次「原样单发」：Body 是单个 JSON 对象，且只有一个 ID 为 id 的请求。
func sentDirectly(call *recorded, id int64) bool {
	return len(call.wire) == 1 && len(call.Body) > 0 && call.Body[0] == '{' &&
		string(call.wire[0].ID) == strconv.FormatInt(id, 10)
}

// resultOf 解码 oc 的应答体并返回 result 的原始 JSON；出错或没有 result 时终止测试。
func resultOf(t *testing.T, oc outcome) json.RawMessage {
	t.Helper()
	if oc.err != nil {
		t.Fatalf("Send: %v", oc.err)
	}
	var fields struct {
		ID     json.RawMessage `json:"id"`
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(oc.resp.Body, &fields); err != nil {
		t.Fatalf("response %s is not a JSON object: %v", oc.resp.Body, err)
	}
	return fields.Result
}

// waitUntil 轮询直到 condition 返回 true；超过 timeout 终止测试。
func waitUntil(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s", timeout)
		}
		time.Sleep(time.Millisecond)
	}
}

// pendingCount 返回 transport 全部分桶里排队的请求总数。
func pendingCount(transport *Transport) int {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	total := 0
	for _, b := range transport.buckets {
		b.mu.Lock()
		total += len(b.pending)
		b.mu.Unlock()
	}
	return total
}

// flushRecorder 并发安全地记录 OnFlush 事件。
type flushRecorder struct {
	mu     sync.Mutex
	events []FlushEvent
}

// hook 返回把事件记进 f 的 Hooks。
func (f *flushRecorder) hook() Hooks {
	return Hooks{OnFlush: func(event FlushEvent) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.events = append(f.events, event)
	}}
}

// list 返回至今的事件副本。
func (f *flushRecorder) list() []FlushEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events)
}

// echoOf 返回回显应答里期望的 result 文本。
func echoOf(req *jsonrpc.NodeRequest) string {
	return fmt.Sprintf("%q", req.Requests[0].Method+"|"+string(req.Requests[0].Params))
}

// wireIDs 返回 call 里各个线上请求的 id 文本。
func wireIDs(call *recorded) []string {
	ids := make([]string, 0, len(call.wire))
	for _, w := range call.wire {
		ids = append(ids, strings.TrimSpace(string(w.ID)))
	}
	return ids
}

// newObserved 构造包在 rec 外、带刷出记录的攒包器；失败时终止测试。
func newObserved(t *testing.T, rec *recorder, hooks *flushRecorder, opts ...Option) *Transport {
	t.Helper()
	transport, err := New(rec, append(opts, WithHooks(hooks.hook()))...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return transport
}

// startSends 以 ctx 在后台并发发送 reqs，返回「等待全部结束并取回结果」的函数，结果按下标排列，
// elapsed 是各自请求从发出到返回的耗时。
func startSends(ctx context.Context, transport jsonrpc.NodeTransport, reqs ...*jsonrpc.NodeRequest) func() []outcome {
	results := make([]outcome, len(reqs))
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			started := time.Now()
			resp, err := transport.Send(ctx, req)
			results[i] = outcome{resp: resp, err: err, elapsed: time.Since(started)}
		}()
	}
	return func() []outcome {
		wg.Wait()
		return results
	}
}

// sendInOrder 依次把 reqs 送进 transport 的队列：前一条入队之后才发下一条，保证入队顺序与 reqs 一致；
// 最后一条照常发出，它触发的刷出不受等待影响。返回「等待全部结束并取回结果」的函数。
func sendInOrder(t *testing.T, transport *Transport, reqs ...*jsonrpc.NodeRequest) func() []outcome {
	t.Helper()
	joins := make([]func() []outcome, 0, len(reqs))
	for i, req := range reqs {
		joins = append(joins, startSends(context.Background(), transport, req))
		if i < len(reqs)-1 {
			waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == i+1 })
		}
	}
	return func() []outcome {
		results := make([]outcome, 0, len(reqs))
		for _, join := range joins {
			results = append(results, join()...)
		}
		return results
	}
}

// timedContext 返回 timeout 后结束的 context 及其取消函数。
func timedContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), timeout)
}
