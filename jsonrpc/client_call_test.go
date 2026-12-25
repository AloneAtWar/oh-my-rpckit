package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCallRawSendsSingleRequestsWithMonotonicIDs(t *testing.T) {
	server, rec := newEchoServer(t)
	client := mustClient(t, server)

	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	if err != nil || resp.Error != nil || !resp.HasResult || resp.IsNull() || string(resp.Result) != "[]" {
		t.Fatalf("CallRaw = (%+v, %v), want the echoed empty positional params", resp, err)
	}
	raw := json.RawMessage(`[{"to":"0x<1>&"}]`)
	resp, err = client.CallRaw(t.Context(), "eth_call", raw)
	if err != nil || string(resp.Result) != `[{"to":"0x<1>&"}]` {
		t.Fatalf("CallRaw = (%+v, %v), want the raw params echoed back verbatim", resp, err)
	}

	requests := rec.snapshot()
	if len(requests) != 2 {
		t.Fatalf("got %d requests, want 2", len(requests))
	}
	first := requests[0]
	if first.method != http.MethodPost || first.path != "/" || first.header.Get("Content-Type") != "application/json" {
		t.Errorf("request = %s %s content-type %q, want POST / application/json", first.method, first.path, first.header.Get("Content-Type"))
	}
	if want := `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`; string(first.body) != want {
		t.Errorf("first body = %s, want %s", first.body, want)
	}
	// 原始参数一字不改，<> 与 & 不做 HTML 转义；请求 ID 在同一个客户端内单调递增。
	if want := `{"jsonrpc":"2.0","id":2,"method":"eth_call","params":[{"to":"0x<1>&"}]}`; string(requests[1].body) != want {
		t.Errorf("second body = %s, want %s", requests[1].body, want)
	}

	// 每个客户端有自己的计数器。
	if _, err := mustClient(t, server).CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw on a second client: %v", err)
	}
	if third := rec.snapshot()[2]; !strings.Contains(string(third.body), `"id":1,`) {
		t.Errorf("a new client must start its IDs at 1, got %s", third.body)
	}
}

func TestCallRawReportsResponseProblemsAsClassifiedErrors(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		header      string
		body        string
		wantError   error
		kind        ErrorKind
		retryable   bool
		passthrough bool
		retryAfter  time.Duration
		rpcCode     int
	}{
		{name: "rpc error object", status: http.StatusOK,
			body: `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"Method not found"}}`,
			kind: KindMethodUnsupported, retryable: true, rpcCode: -32601},
		{name: "missing result", status: http.StatusOK, body: `{"jsonrpc":"2.0","id":%s}`,
			wantError: ErrNoResult, kind: KindTransient, retryable: true},
		{name: "foreign id", status: http.StatusOK, body: `{"jsonrpc":"2.0","id":999,"result":1}`,
			wantError: ErrIDMismatch, kind: KindTransient, retryable: true},
		{name: "malformed body", status: http.StatusOK, body: `<html>not json</html>`,
			wantError: ErrMalformedResponse, kind: KindTransient, retryable: true},
		{name: "json null body", status: http.StatusOK, body: `null`,
			wantError: ErrMalformedResponse, kind: KindTransient, retryable: true},
		{name: "null id with error object", status: http.StatusOK,
			body: `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}`,
			kind: KindInvalidRequest, passthrough: true, rpcCode: -32600},
		{name: "http 502", status: http.StatusBadGateway, body: `<html>502</html>`,
			kind: KindTransient, retryable: true},
		{name: "http 429 with retry-after", status: http.StatusTooManyRequests, header: "5",
			body: `{"error":{"code":-32005,"message":"slow down"}}`,
			kind: KindRateLimited, retryable: true, retryAfter: 5 * time.Second, rpcCode: -32005},
		{name: "http 500 with embedded method not found", status: http.StatusInternalServerError,
			body: `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"Method not found"}}`,
			kind: KindMethodUnsupported, retryable: true, rpcCode: -32601},
		{name: "http 404", status: http.StatusNotFound, kind: KindMethodUnsupported, retryable: true},
		{name: "http 401", status: http.StatusUnauthorized, kind: KindAuthError, retryable: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests := decodeRequest(r)
				if tt.header != "" {
					w.Header().Set("Retry-After", tt.header)
				}
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, withRequestID(tt.body, requests[0].ID))
			}))
			defer server.Close()
			client := mustClient(t, server)

			resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
			if err == nil || !isEmptyResponse(resp) {
				t.Fatalf("CallRaw = (%+v, %v), want an empty response and an error", resp, err)
			}
			if tt.wantError != nil && !errors.Is(err, tt.wantError) {
				t.Fatalf("CallRaw error = %v, want it wrapping %v", err, tt.wantError)
			}
			got := classificationOf(t, err)
			if got.Kind != tt.kind || got.Retryable != tt.retryable || got.Passthrough != tt.passthrough || got.RetryAfter != tt.retryAfter {
				t.Fatalf("classification = %+v, want kind %s retryable %t passthrough %t retry-after %s",
					got, tt.kind, tt.retryable, tt.passthrough, tt.retryAfter)
			}
			// 无损载体都能经 errors.As 取到：*RPCError 只在应答带错误对象时出现，*HTTPError 只在非 2xx 时出现。
			var rpcErr *RPCError
			var httpErr *HTTPError
			if hasRPC := errors.As(err, &rpcErr); hasRPC != (tt.rpcCode != 0) || (hasRPC && rpcErr.Code != tt.rpcCode) {
				t.Fatalf("errors.As(*RPCError) = %t with %+v, want it %t with code %d", hasRPC, rpcErr, tt.rpcCode != 0, tt.rpcCode)
			}
			if hasHTTP := errors.As(err, &httpErr); hasHTTP != (tt.status != http.StatusOK) || (hasHTTP && httpErr.StatusCode != tt.status) {
				t.Fatalf("errors.As(*HTTPError) = %t with %+v, want it %t with status %d", hasHTTP, httpErr, tt.status != http.StatusOK, tt.status)
			}
		})
	}
}

func TestCallRawKeepsExplicitNullResultDistinctFromMissingResult(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		writeResult(w, http.StatusOK, string(requests[0].ID), "null")
	}))
	defer server.Close()
	client := mustClient(t, server)

	resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	if err != nil || !resp.HasResult || !resp.IsNull() || string(resp.Result) != "null" {
		t.Fatalf("CallRaw = (%+v, %v), want a successful response with an explicit null result", resp, err)
	}
}

func TestCallRawRejectsBadInputBeforeAnyNetworkIO(t *testing.T) {
	server, rec := newEchoServer(t)
	client := mustClient(t, server)

	for _, err := range []error{
		callRawErr(t.Context(), client, "", nil),
		callRawErr(t.Context(), client, "m", json.RawMessage(`{"a":`)),
		batchRawErr(t.Context(), client, []RawRequest{{Method: "a"}, {Method: ""}}),
	} {
		if classificationOf(t, err).Kind != KindInvalidRequest || IsRetryable(err) {
			t.Fatalf("error %v must be classified as a deterministic invalid request", err)
		}
	}
	if rec.count() != 0 {
		t.Fatalf("the server received %d requests from invalid input", rec.count())
	}

	// nil ctx 被当作 context.Background()。
	if _, err := client.CallRaw(nil, "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw with a nil ctx: %v", err)
	}
}

func TestCallEncodesParamsAndDecodesResults(t *testing.T) {
	type args struct {
		From string `json:"from"`
	}
	server, rec := newEchoServer(t)
	client := mustClient(t, server)

	var positional []any
	if err := client.Call(t.Context(), "eth_call", []any{"0x1", "latest"}, &positional); err != nil {
		t.Fatalf("Call with positional params: %v", err)
	}
	if len(positional) != 2 || positional[0] != "0x1" || positional[1] != "latest" {
		t.Fatalf("decoded = %#v, want the echoed positional params", positional)
	}

	var named args
	if err := client.Call(t.Context(), "info", args{From: "0xa"}, &named); err != nil {
		t.Fatalf("Call with object params: %v", err)
	}
	if named.From != "0xa" {
		t.Fatalf("decoded = %+v, want the echoed object params", named)
	}

	if err := client.Call(t.Context(), "eth_blockNumber", nil, nil); err != nil {
		t.Fatalf("Call discarding the result: %v", err)
	}
	requests := rec.snapshot()
	if want := `"params":["0x1","latest"]`; !strings.Contains(string(requests[0].body), want) {
		t.Errorf("body = %s, want %s", requests[0].body, want)
	}
	if want := `"params":{"from":"0xa"}`; !strings.Contains(string(requests[1].body), want) {
		t.Errorf("body = %s, want %s", requests[1].body, want)
	}
	if want := `"params":[]`; !strings.Contains(string(requests[2].body), want) {
		t.Errorf("nil params must be sent as [], body = %s", requests[2].body)
	}
}

func TestCallMirrorsEncodingJSONNullSemantics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		writeResult(w, http.StatusOK, string(requests[0].ID), "null")
	}))
	defer server.Close()
	client := mustClient(t, server)

	var ptr *int
	if err := client.Call(t.Context(), "m", nil, &ptr); err != nil || ptr != nil {
		t.Fatalf("null into a pointer: (%v, %v), want nil and no error", ptr, err)
	}
	collection := map[string]int{"old": 1}
	if err := client.Call(t.Context(), "m", nil, &collection); err != nil || collection != nil {
		t.Fatalf("null into a map: (%v, %v), want nil and no error", collection, err)
	}
	number := 5
	if err := client.Call(t.Context(), "m", nil, &number); err != nil || number != 5 {
		t.Fatalf("null into an int: (%d, %v), want the value untouched and no error (same as encoding/json)", number, err)
	}
}

func TestCallReportsDecodeFailuresAsDeterministicErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		writeResult(w, http.StatusOK, string(requests[0].ID), `"text"`)
	}))
	defer server.Close()
	client := mustClient(t, server)

	var number int
	err := client.Call(t.Context(), "m", nil, &number)
	if err == nil || classificationOf(t, err).Kind != KindInvalidRequest || IsRetryable(err) {
		t.Fatalf("decode error = %v, want a non-retryable invalid-request classification", err)
	}
	if err := client.Call(t.Context(), "m", nil, 42); err == nil {
		t.Fatal("decoding into a non-pointer must fail")
	}
}

func TestBatchRawCorrelatesOutOfOrderResponsesAndKeepsItemErrors(t *testing.T) {
	// 按 method 应答：ok 返回结果，boom 返回错误对象，missing 不应答；整体逆序输出。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		var responses []map[string]any
		for i := len(requests) - 1; i >= 0; i-- {
			switch requests[i].Method {
			case "ok":
				responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": requests[i].ID, "result": "fine"})
			case "boom":
				responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": requests[i].ID,
					"error": map[string]any{"code": -32000, "message": "boom", "data": "0xdead"}})
			}
		}
		writeJSON(w, http.StatusOK, responses)
	}))
	defer server.Close()
	client := mustClient(t, server)

	responses, err := client.BatchRaw(t.Context(), []RawRequest{
		{Method: "ok"}, {Method: "boom", Params: json.RawMessage(`[1]`)}, {Method: "missing"},
	})
	if err != nil {
		t.Fatalf("BatchRaw must only return batch-level errors, got %v", err)
	}
	if len(responses) != 3 {
		t.Fatalf("got %d responses, want 3", len(responses))
	}
	if responses[0].Error != nil || string(responses[0].Result) != `"fine"` {
		t.Errorf("responses[0] = %+v, want the ok result", responses[0])
	}
	boom := responses[1].Error
	if boom == nil || boom.Code != -32000 || boom.Message != "boom" || string(boom.Data) != `"0xdead"` {
		t.Errorf("responses[1].Error = %+v, want the server error object kept verbatim", boom)
	}
	if missing := responses[2].Error; missing == nil || !errors.Is(missing, ErrNoResult) {
		t.Errorf("responses[2].Error = %v, want one wrapping ErrNoResult", missing)
	}
}

func TestBatchRawEmptyBatchDoesNothing(t *testing.T) {
	server, rec := newEchoServer(t)
	client := mustClient(t, server)

	responses, err := client.BatchRaw(t.Context(), nil)
	if responses != nil || err != nil {
		t.Fatalf("BatchRaw(nil) = (%v, %v), want (nil, nil)", responses, err)
	}
	if err := client.Batch(t.Context(), nil); err != nil {
		t.Fatalf("Batch(nil) = %v, want nil", err)
	}
	if rec.count() != 0 {
		t.Fatalf("an empty batch reached the server %d times", rec.count())
	}
}

func TestBatchRawReturnsBatchLevelErrors(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		wantError error
		kind      ErrorKind
	}{
		{"http 400 with a single error object", http.StatusBadRequest,
			`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}`, nil, KindInvalidRequest},
		{"empty array", http.StatusOK, `[]`, ErrInvalidBatchResponse, KindTransient},
		{"duplicate ids", http.StatusOK, `[{"id":1,"result":1},{"id":1,"result":2}]`, ErrInvalidBatchResponse, KindTransient},
		{"bad gateway", http.StatusBadGateway, `<html/>`, nil, KindTransient},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer server.Close()
			client := mustClient(t, server)

			responses, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}})
			if responses != nil || err == nil {
				t.Fatalf("BatchRaw = (%v, %v), want a batch-level error", responses, err)
			}
			if tt.wantError != nil && !errors.Is(err, tt.wantError) {
				t.Fatalf("BatchRaw error = %v, want it wrapping %v", err, tt.wantError)
			}
			if got := classificationOf(t, err); got.Kind != tt.kind {
				t.Fatalf("classification = %+v, want kind %s", got, tt.kind)
			}
		})
	}
}

func TestBatchFillsResultsAndKeepsItemErrorsOffTheReturnPath(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for _, req := range requests {
			response := map[string]any{"jsonrpc": "2.0", "id": req.ID}
			switch req.Method {
			case "num":
				response["result"] = 7
			case "obj":
				response["result"] = map[string]any{"ok": true}
			case "text":
				response["result"] = "not-a-number"
			case "boom":
				response["error"] = map[string]any{"code": -32000, "message": "boom"}
			case "missing":
				continue
			}
			responses = append(responses, response)
		}
		writeJSON(w, http.StatusOK, responses)
	}))
	defer server.Close()
	client := mustClient(t, server)

	var (
		number int
		object map[string]bool
	)
	elems := []BatchElem{
		{Method: "num", Result: &number},
		{Method: "obj", Params: map[string]any{"a": 1}, Result: &object},
		{Method: "boom"},
		{Method: "missing"},
		{Method: "text", Result: new(int)},
	}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("item-level errors must not become the return value of Batch, got %v", err)
	}
	if number != 7 || !object["ok"] || elems[0].Error != nil || elems[1].Error != nil {
		t.Fatalf("results = %d / %v with errors %v / %v", number, object, elems[0].Error, elems[1].Error)
	}
	var rpcErr *RPCError
	if !errors.As(elems[2].Error, &rpcErr) || rpcErr.Code != -32000 || IsRetryable(elems[2].Error) {
		t.Fatalf("boom item = %v, want the error object kept and left to the chain classifier", elems[2].Error)
	}
	if !errors.Is(elems[3].Error, ErrNoResult) || !IsRetryable(elems[3].Error) {
		t.Fatalf("missing item = %v, want a retryable error wrapping ErrNoResult", elems[3].Error)
	}
	if got := classificationOf(t, elems[4].Error); got.Kind != KindInvalidRequest || IsRetryable(elems[4].Error) {
		t.Fatalf("decode failure = %v, want a deterministic classification", elems[4].Error)
	}
}

func TestBatchFailsFastOnInvalidInput(t *testing.T) {
	server, rec := newEchoServer(t)
	client := mustClient(t, server)

	err := client.Batch(t.Context(), []BatchElem{{Method: "a", Params: make(chan int)}, {Method: "b"}})
	if classificationOf(t, err).Kind != KindInvalidRequest || rec.count() != 0 {
		t.Fatalf("Batch error = %v with %d requests sent, want a deterministic failure before any I/O", err, rec.count())
	}
}

func TestCallStopsWhenTheContextIsCanceled(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// 先读完请求体：net//http 只在请求体读到 EOF 后才启动后台读，从而在客户端断开时取消 r.Context()。
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	client := mustClient(t, server)

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- client.Call(ctx, "m", nil, nil) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the request never reached the server")
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) || classificationOf(t, err).Kind != KindCanceled || IsRetryable(err) {
			t.Fatalf("Call error = %v, want a non-retryable canceled classification", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Call did not return after the context was canceled")
	}
}

func TestWithMaxResponseBytesGuardsTheResponseBody(t *testing.T) {
	// 刚好 100 字节的合法应答：新构造的客户端第一个请求的 ID 就是 1。
	prefix, suffix := `{"jsonrpc":"2.0","id":1,"result":"`, `"}`
	const size = 100
	payload := prefix + strings.Repeat("x", size-len(prefix)-len(suffix)) + suffix
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, payload)
	}))
	defer server.Close()

	limited, err := NewClient(server.URL, WithHTTPClient(server.Client()), WithMaxResponseBytes(int64(len(payload)-1)))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := limited.CallRaw(t.Context(), "m", nil); !errors.Is(err, ErrResponseTooLarge) || !IsRetryable(err) {
		t.Fatalf("CallRaw error = %v, want a retryable ErrResponseTooLarge", err)
	}
	for _, opts := range [][]Option{{WithMaxResponseBytes(int64(len(payload)))}, {WithMaxResponseBytes(0)}, nil} {
		client, err := NewClient(server.URL, append([]Option{WithHTTPClient(server.Client())}, opts...)...)
		if err != nil {
			t.Fatalf("NewClient(%v): %v", opts, err)
		}
		if resp, err := client.CallRaw(t.Context(), "m", nil); err != nil || len(resp.Result) != size-len(prefix)-len(suffix)+2 { // result 含两侧引号
			t.Fatalf("CallRaw with opts %v = (%d bytes, %v), want the whole result", opts, len(resp.Result), err)
		}
	}
}

func TestClientIsSafeForConcurrentCalls(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		mu.Lock()
		for _, req := range requests {
			seen[string(req.ID)] = true
		}
		mu.Unlock()
		responses := make([]map[string]any, 0, len(requests))
		for i := len(requests) - 1; i >= 0; i-- {
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": requests[i].ID, "result": len(requests)})
		}
		if len(responses) == 1 {
			writeJSON(w, http.StatusOK, responses[0])
			return
		}
		writeJSON(w, http.StatusOK, responses)
	}))
	defer server.Close()
	client := mustClient(t, server)

	const goroutines, rounds = 24, 12
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range rounds {
				// 一半发单个请求，另一半发两个请求的批次，全部共用同一个客户端。
				if (g+i)%2 == 0 {
					resp, err := client.CallRaw(t.Context(), "single", nil)
					if err != nil || string(resp.Result) != "1" {
						t.Errorf("goroutine %d round %d: CallRaw = (%+v, %v)", g, i, resp, err)
						return
					}
					continue
				}
				responses, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}})
				if err != nil {
					t.Errorf("goroutine %d round %d: BatchRaw: %v", g, i, err)
					return
				}
				for _, resp := range responses {
					if resp.Error != nil || string(resp.Result) != "2" {
						t.Errorf("goroutine %d round %d: batch item = %+v, want result 2", g, i, resp)
					}
				}
			}
		}()
	}
	wg.Wait()
	// 每个请求拿到互不相同的 ID：一半调用各占 1 个，另一半各占 2 个。
	if want := goroutines * rounds * 3 / 2; len(seen) != want {
		t.Fatalf("the server saw %d distinct request IDs, want %d", len(seen), want)
	}
}

// 批次里既没有 result 也没有 error 的应答项按缺失结果处理：BatchRaw 在该项给出包装 ErrNoResult 的
// 错误，Batch 把它写进 BatchElem.Error（Result 为 nil 时也一样），不会静默成功，也不会报出解码 EOF。
// 复用同一个 elems 切片时，上一轮的错误会被清掉。
func TestBatchTreatsResultlessItemsAsErrorsAndClearsStaleErrors(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for _, req := range requests {
			response := map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": "ok"}
			switch {
			case call == 1 && req.Method == "a":
				// 第一轮：a 带服务端错误对象。
				delete(response, "result")
				response["error"] = map[string]any{"code": -32000, "message": "injected by test"}
			case call > 1 && req.Method == "b":
				// 之后每一轮：b 的应答既没有 result 也没有 error。
				delete(response, "result")
			}
			responses = append(responses, response)
		}
		writeJSON(w, http.StatusOK, responses)
	}))
	t.Cleanup(server.Close)
	client := mustClient(t, server)

	// 第一轮：a 的服务端错误写进 elems[0].Error。
	elems := []BatchElem{{Method: "a", Result: new(string)}, {Method: "b", Result: new(string)}}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	var rpcErr *RPCError
	if !errors.As(elems[0].Error, &rpcErr) || rpcErr.Code != -32000 || elems[1].Error != nil {
		t.Fatalf("elem errors = %v / %v, want a's server error only", elems[0].Error, elems[1].Error)
	}

	// 第二轮复用同一个切片：a 成功，上一轮的错误不能留着；b 的空应答是缺失结果，不是成功。
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if elems[0].Error != nil || elems[0].Result == nil || *elems[0].Result.(*string) != "ok" {
		t.Fatalf("a = %+v, want its stale error cleared and the fresh result decoded", elems[0])
	}
	if !errors.Is(elems[1].Error, ErrNoResult) || !IsRetryable(elems[1].Error) {
		t.Fatalf("b error = %v, want a retryable missing result rather than a decode error or a silent success", elems[1].Error)
	}

	// 不给 Result 的元素同样得到错误，而不是静默成功。
	bare := []BatchElem{{Method: "a"}, {Method: "b"}}
	if err := client.Batch(t.Context(), bare); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if bare[0].Error != nil || !errors.Is(bare[1].Error, ErrNoResult) {
		t.Fatalf("elem errors = %v / %v, want only the resultless item failing", bare[0].Error, bare[1].Error)
	}

	// BatchRaw 对同一份应答给出同样的单项错误，批次本身不报错。
	responses, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}})
	if err != nil || len(responses) != 2 {
		t.Fatalf("BatchRaw = (%+v, %v), want per-item results", responses, err)
	}
	if responses[1].Error == nil || !errors.Is(responses[1].Error, ErrNoResult) || responses[1].HasResult {
		t.Fatalf("resultless item = %+v, want an item error wrapping ErrNoResult", responses[1])
	}
	// BatchRaw 的单项错误只是 *RPCError，结论经 Classify 判定。
	if got := client.Classify(responses[1].Error); got.Kind != KindTransient || !got.Retryable {
		t.Fatalf("resultless item is classified as %+v, want a retryable transient error", got)
	}
}
