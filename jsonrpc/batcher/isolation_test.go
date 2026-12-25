package batcher

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// stage 依次把两组请求送进攒包器：第一组入队后先等第一组刷出，再发第二组。
// 它返回两组的结果；ctx 超时让「迟迟不刷出」表现为失败而不是挂死。
func stage(t *testing.T, transport *Transport, rec *recorder, first, second []*jsonrpc.NodeRequest) ([]outcome, []outcome) {
	t.Helper()
	ctx, cancel := timedContext(10 * time.Second)
	defer cancel()
	joinFirst := startSends(ctx, transport, first...)
	waitUntil(t, 5*time.Second, func() bool { return len(rec.snapshot()) >= 1 })
	joinSecond := startSends(ctx, transport, second...)
	return mustSucceed(t, "first group", joinFirst()), mustSucceed(t, "second group", joinSecond())
}

func TestKeepsJSONRPCVersionsApart(t *testing.T) {
	rec := &recorder{}
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(2), WithMaxWait(time.Hour))
	node := testNode(t, "n")
	versioned := func(version jsonrpc.Version, method string) *jsonrpc.NodeRequest {
		req := newRequest(node, 1, method, "[]")
		req.Version = version
		return req
	}
	// 两个 1.0 请求、两个 2.0 请求；第三条的版本未填写，按 2.0 处理。
	first := []*jsonrpc.NodeRequest{versioned(jsonrpc.Version10, "a"), versioned(jsonrpc.Version10, "b")}
	second := []*jsonrpc.NodeRequest{versioned(jsonrpc.Version20, "c"), versioned("", "d")}

	a, b := stage(t, transport, rec, first, second)
	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("the underlying transport got %d sends, want one batch per version", len(calls))
	}
	// 1.0 与 2.0 各自成批：批内每个元素都带着自己版本的 jsonrpc 字段，批次请求声明的版本也一致。
	wantVersions := []jsonrpc.Version{jsonrpc.Version10, jsonrpc.Version20}
	for i, call := range calls {
		field := `"jsonrpc":"` + string(wantVersions[i]) + `"`
		if bytes.Count(call.Body, []byte(`"jsonrpc"`)) != 2 || !bytes.Contains(call.Body, []byte(field)) {
			t.Errorf("batch %d = %s, want two %s requests", i, call.Body, wantVersions[i])
		}
		if call.Version != wantVersions[i] {
			t.Errorf("batch %d declares version %q, want %q", i, call.Version, wantVersions[i])
		}
	}
	assertEchoed(t, "json-rpc 1.0", first, a)
	assertEchoed(t, "json-rpc 2.0", second, b)
}

func TestKeepsTargetsApart(t *testing.T) {
	tests := []struct {
		name    string
		variant func(req *jsonrpc.NodeRequest)
	}{
		{"url path", func(req *jsonrpc.NodeRequest) { req.URL += "/v2" }},
		{"request header", func(req *jsonrpc.NodeRequest) { req.Header.Set("X-Api-Key", "another-tenant") }},
		{"node", func(req *jsonrpc.NodeRequest) {
			other := testNode(t, "other")
			req.Node, req.URL = other, other.Address()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recorder{}
			transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(2), WithMaxWait(time.Hour))
			plain := requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]"})
			varied := requestsOf(plain[0].Node, []string{"c|[]", "d|[]"})
			for _, req := range varied {
				tt.variant(req)
			}

			stage(t, transport, rec, plain, varied)
			calls := rec.snapshot()
			if len(calls) != 2 || len(calls[0].wire) != 2 || len(calls[1].wire) != 2 {
				t.Fatalf("sends = %d, want two separate batches of two", len(calls))
			}
			// 不同目标（URL、请求头或节点）的请求绝不进同一个物理 POST：每个批次恰好属于一组
			//（组内两条请求并发入队，先后顺序不定，所以按成员而不是按下标判断）。
			holdsOnly := func(call *recorded, group []*jsonrpc.NodeRequest) bool {
				if len(call.wire) != len(group) || call.URL != group[0].URL ||
					call.Header.Get("X-Api-Key") != group[0].Header.Get("X-Api-Key") {
					return false
				}
				for _, w := range call.wire {
					if w.Method != group[0].Requests[0].Method && w.Method != group[1].Requests[0].Method {
						return false
					}
				}
				return true
			}
			groups := map[string][]*jsonrpc.NodeRequest{"plain": plain, "varied": varied}
			seen := make(map[string]bool, len(groups))
			for i, call := range calls {
				owner := ""
				for name, group := range groups {
					if holdsOnly(call, group) {
						owner = name
					}
				}
				if owner == "" || seen[owner] {
					t.Errorf("batch %d does not hold exactly one target group: url %s header %q methods %+v", i, call.URL, call.Header, call.wire)
				}
				seen[owner] = true
			}
		})
	}
}

// tagged 构造带一个 Metadata 标签的节点。
func tagged(key, value string) func(*testing.T) selector.Node {
	return func(t *testing.T) selector.Node {
		return testNode(t, "n", selector.WithMetadata(map[string]string{key: value}))
	}
}

// twin 返回与 req 内容相同的一份请求（请求头各持一份）。
func twin(req *jsonrpc.NodeRequest) *jsonrpc.NodeRequest {
	clone := *req
	clone.Header = req.Header.Clone()
	return &clone
}

func TestPassesUnbatchableRequestsStraightThrough(t *testing.T) {
	plain := func(t *testing.T) selector.Node { return testNode(t, "n") }
	single := func(node selector.Node) *jsonrpc.NodeRequest { return newRequest(node, 5, "a", "[]") }
	// 调用方显式发出的 BatchRaw：已经是数组，不再二次拆拼。
	batchShaped := func(node selector.Node) *jsonrpc.NodeRequest {
		return &jsonrpc.NodeRequest{
			Node: node, URL: node.Address(), Header: http.Header{},
			Requests: []jsonrpc.WireRequest{
				{ID: 1, Method: "a", Params: json.RawMessage("[]")},
				{ID: 2, Method: "b", Params: json.RawMessage("[]")},
			},
			Body:      []byte(`[{"jsonrpc":"2.0","id":1,"method":"a","params":[]},{"jsonrpc":"2.0","id":2,"method":"b","params":[]}]`),
			Operation: jsonrpc.OperationBatch, Version: jsonrpc.Version20,
		}
	}
	tests := []struct {
		name    string
		opts    []Option
		node    func(*testing.T) selector.Node
		request func(selector.Node) *jsonrpc.NodeRequest
	}{
		{"caller asked not to batch", nil, plain, func(node selector.Node) *jsonrpc.NodeRequest {
			req := single(node)
			req.NoBatch = true
			return req
		}},
		{"request without a node", nil, plain, func(node selector.Node) *jsonrpc.NodeRequest {
			req := single(node)
			req.Node = nil
			return req
		}},
		{"explicit caller batch", nil, plain, batchShaped},
		{"node metadata says supports_batch=false", nil, tagged("supports_batch", "false"), single},
		{"node metadata caps the batch size at 1", nil, tagged("batch_max_size", "1"), single},
		{"node metadata caps the batch size at 0 via the alias", nil, tagged("max_batch", "0"), single},
		{"WithMaxSize(1)", []Option{WithMaxSize(1)}, plain, single},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recorder{}
			hooks := &flushRecorder{}
			// 凑批等待是一个小时：只要请求参与攒包，就会等到 ctx 超时。
			transport := newObserved(t, rec, hooks, append(tt.opts, WithMaxWait(time.Hour))...)
			req := tt.request(tt.node(t))

			results := sendAllWithTimeout(transport, 2*time.Second, req, twin(req))
			for i, oc := range results {
				if oc.err != nil {
					t.Errorf("request %d ended with %v, want it answered without waiting for a batch", i, oc.err)
				}
			}
			calls := rec.snapshot()
			if len(calls) != 2 {
				t.Fatalf("the underlying transport got %d sends, want both requests passed straight through", len(calls))
			}
			for i, call := range calls {
				// 原样直达：请求体一个字节都不改，显式的调用方批次也不会被拆开重组。
				if !bytes.Equal(call.Body, req.Body) {
					t.Errorf("send %d was rewritten: %s", i, call.Body)
				}
			}
			if len(hooks.list()) != 0 || transport.bucketCount() != 0 {
				t.Errorf("flush events = %+v, buckets = %d, want none", hooks.list(), transport.bucketCount())
			}
		})
	}
}
