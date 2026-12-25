package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	kratos "github.com/go-kratos/kratos/v3/middleware"
	kratosTransport "github.com/go-kratos/kratos/v3/transport"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

var _ Client = (*HTTPClient)(nil)

func TestNewClientDirectModeUsesDefaultsAndValidatesInput(t *testing.T) {
	server, _ := newEchoServer(t)

	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if client.Selector() != nil {
		t.Error("direct mode must not expose a selector")
	}
	if client.HTTPClient() == nil || client.HTTPClient() != defaultHTTPClient() {
		t.Error("direct mode must fall back to the shared default *http.Client")
	}
	if client.Endpoint() != server.URL {
		t.Errorf("Endpoint() = %q, want %q", client.Endpoint(), server.URL)
	}
	if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw on the default transport: %v", err)
	}

	// endpoint 里的凭据只以脱敏形式出现在访问器与 Transporter 里。
	credentialed, err := NewClient("http://alice:s3cr3t@127.0.0.1:1/rpc", WithHTTPClient(http.DefaultClient))
	if err != nil {
		t.Fatalf("NewClient with credentials: %v", err)
	}
	if credentialed.Endpoint() != "http://redacted@127.0.0.1:1/rpc" {
		t.Errorf("Endpoint() = %q, want the redacted URL", credentialed.Endpoint())
	}

	tests := []struct {
		name    string
		wantErr error
		opts    []Option
		endpoit string
	}{
		{"empty endpoint", ErrEmptyEndpoint, nil, ""},
		{"blank endpoint", ErrEmptyEndpoint, nil, "   "},
		{"nil selector option", ErrNilSelector, []Option{WithSelector(nil)}, server.URL},
		{"nil selector wins even with an empty endpoint", ErrNilSelector, []Option{WithSelector(nil)}, ""},
		{"unsupported version", ErrInvalidVersion, []Option{WithVersion("3.0")}, server.URL},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewClient(tt.endpoit, tt.opts...)
			if !errors.Is(err, tt.wantErr) || client != nil {
				t.Fatalf("NewClient() = (%v, %v), want %v", client, err, tt.wantErr)
			}
		})
	}
}

func TestNewClientSelectorModeTreatsEndpointAsLogicalID(t *testing.T) {
	first, second := selector.NewDefaultSelector(nil), selector.NewDefaultSelector(nil)
	client, err := NewClient("", WithSelector(first), WithHTTPClient(http.DefaultClient))
	if err != nil {
		t.Fatalf("NewClient with an empty endpoint and a selector: %v", err)
	}
	if client.Selector() != first || client.Endpoint() != "" {
		t.Fatalf("Selector() = %p Endpoint() = %q, want the injected selector and the empty logical endpoint", client.Selector(), client.Endpoint())
	}

	// 多次传入 WithSelector 以最后一次为准；nil 选项被忽略。
	client, err = NewClient("logical", nil, WithSelector(first), WithSelector(second))
	if err != nil || client.Selector() != second {
		t.Fatalf("NewClient(last wins) = (%p, %v), want the second selector", client.Selector(), err)
	}
	if _, err := NewClient("logical", WithSelector(first), WithSelector(nil)); !errors.Is(err, ErrNilSelector) {
		t.Fatalf("NewClient ending with WithSelector(nil)) err = %v, want ErrNilSelector", err)
	}
	client, err = NewClient("logical", WithSelector(nil), WithSelector(second))
	if err != nil || client.Selector() != second {
		t.Fatalf("NewClient recovering from WithSelector(nil) = (%p, %v), want the second selector", client.Selector(), err)
	}
}

func TestNewClientSupportsBothProtocolVersions(t *testing.T) {
	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests, err := rec.record(r)
		if err != nil || len(requests) != 1 {
			t.Errorf("requests = %+v, err = %v", requests, err)
			return
		}
		writeResult(w, http.StatusOK, string(requests[0].ID), `"ok"`)
	}))
	defer server.Close()

	for _, version := range []Version{Version20, Version10} {
		client := mustClient(t, server, WithVersion(version))
		if _, err := client.CallRaw(t.Context(), "getblock", nil); err != nil {
			t.Fatalf("CallRaw with version %s: %v", version, err)
		}
	}
	requests := rec.snapshot()
	if len(requests) != 2 {
		t.Fatalf("got %d requests, want 2", len(requests))
	}
	versions := map[string]bool{}
	for _, req := range requests {
		first, err := decodeCapturedRequests(req.body)
		if err != nil || len(first) != 1 {
			t.Fatalf("decode request body %s: %v", req.body, err)
		}
		versions[first[0].JSONRPC] = true
		if string(first[0].Params) != "[]" {
			t.Errorf("params = %s, want [] so that 1.0 and 2.0 servers both accept it", first[0].Params)
		}
	}
	if len(versions) != 2 || !versions["2.0"] || !versions["1.0"] {
		t.Fatalf("jsonrpc versions sent = %v, want both 2.0 and 1.0", versions)
	}
}

func TestStaticAndCallHeadersAreClonedAndCallHeadersOverride(t *testing.T) {
	server, rec := newEchoServer(t)

	static := http.Header{"X-Token": {"static"}, "X-Static": {"kept"}}
	client, err := NewClient(server.URL, WithHTTPClient(server.Client()), WithHeaders(static))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	static.Set("X-Token", "mutated") // 构造之后再改入参，不影响客户端

	call := http.Header{"X-Token": {"call-1"}}
	callOption := WithCallHeaders(call)
	if _, err := client.CallRaw(t.Context(), "m", nil, callOption); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	call.Set("X-Token", "call-2") // 同一个 CallOption 再次使用时按当次的值拷贝
	if _, err := client.CallRaw(t.Context(), "m", nil, callOption); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	// nil 与空的单次调用头都不影响静态头。
	if _, err := client.CallRaw(t.Context(), "m", nil, WithCallHeaders(nil)); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}

	requests := rec.snapshot()
	if len(requests) != 3 {
		t.Fatalf("got %d requests, want 3", len(requests))
	}
	if got := requests[0].header; got.Get("X-Token") != "call-1" || got.Get("X-Static") != "kept" {
		t.Errorf("request 1 headers = %v, want the call header overriding X-Token and X-Static kept", got)
	}
	if got := requests[1].header; got.Get("X-Token") != "call-2" || got.Get("X-Static") != "kept" {
		t.Errorf("request 2 headers = %v, want the later call header value", got)
	}
	if got := requests[2].header; got.Get("X-Token") != "static" || got.Get("X-Static") != "kept" {
		t.Errorf("request 3 headers = %v, want the static header from construction time", got)
	}
}

func TestWithNodeTransportReplacesTheDefaultHTTPTransport(t *testing.T) {
	var captured *NodeRequest
	stub := transportFunc(func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
		captured = req
		return okResponse(`{"jsonrpc":"2.0","id":` + strconv.FormatInt(req.Requests[0].ID, 10) + `,"result":"from-stub"}`), nil
	})
	client, err := NewClient("http://unused.invalid", WithHTTPClient(http.DefaultClient),
		WithHeaders(http.Header{"X-Static": {"s"}}), WithNodeTransport(stub))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", json.RawMessage(`[1]`),
		WithNoBatch(), WithCallHeaders(http.Header{"X-Call": {"c"}}))
	if err != nil || string(resp.Result) != `"from-stub"` {
		t.Fatalf("CallRaw = (%+v, %v), want the stubbed result", resp, err)
	}
	if captured.Node == nil || captured.Node.ID() != directNodeID || captured.URL != "http://unused.invalid" {
		t.Errorf("NodeRequest node/url = %v / %q, want the direct node and its address", captured.Node, captured.URL)
	}
	if captured.Operation != "eth_blockNumber" || !captured.NoBatch || len(captured.Requests) != 1 || captured.Requests[0].Method != "eth_blockNumber" {
		t.Errorf("NodeRequest = %+v, want the operation, the NoBatch hint and the bound request", captured)
	}
	if captured.Header.Get("X-Static") != "s" || captured.Header.Get("X-Call") != "c" {
		t.Errorf("NodeRequest.Header = %v, want static and call headers merged", captured.Header)
	}
	if want := `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[1]}`; string(captured.Body) != want {
		t.Errorf("NodeRequest.Body = %s, want %s", captured.Body, want)
	}

	// 没有带 WithNoBatch 的调用，提示为 false。
	if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil || captured.NoBatch {
		t.Fatalf("NoBatch must default to false: %v (err %v)", captured.NoBatch, err)
	}
}

func TestNodeTransportContractViolationsBecomeErrors(t *testing.T) {
	tests := []struct {
		name      string
		respond   func(*NodeRequest) (*NodeResponse, error)
		wantKind  ErrorKind
		wantError error
	}{
		{"nil response", func(*NodeRequest) (*NodeResponse, error) {
			// 故意违反传输契约：既没有应答也没有报错。
			var missing *NodeResponse
			return missing, nil
		}, KindUnknown, errNilNodeResponse},
		{"non-2xx response", func(*NodeRequest) (*NodeResponse, error) {
			return &NodeResponse{StatusCode: http.StatusForbidden}, nil
		}, KindAuthError, nil},
		{"transport error", func(*NodeRequest) (*NodeResponse, error) { return nil, io.EOF }, KindTransient, io.EOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewClient("http://unused.invalid", WithHTTPClient(http.DefaultClient), WithNodeTransport(transportFunc(
				func(context.Context, *NodeRequest) (*NodeResponse, error) { return tt.respond(nil) })))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = client.CallRaw(t.Context(), "m", nil)
			if err == nil || classificationOf(t, err).Kind != tt.wantKind {
				t.Fatalf("CallRaw error = %v, want kind %s", err, tt.wantKind)
			}
			if tt.wantError != nil && !errors.Is(err, tt.wantError) {
				t.Fatalf("CallRaw error = %v, want it wrapping %v", err, tt.wantError)
			}
		})
	}
}

func TestCallMiddlewaresWrapEveryLogicalCallOuterToInner(t *testing.T) {
	server, _ := newEchoServer(t)

	var mu sync.Mutex
	var trace []string
	var infos []*CallInfo
	outer := func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, _ := kratosTransport.FromServerContext(ctx)
			mu.Lock()
			trace = append(trace, "outer>"+tr.Operation())
			infos = append(infos, req.(*CallInfo))
			mu.Unlock()
			return next(ctx, req)
		}
	}
	inner := func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, _ := kratosTransport.FromServerContext(ctx)
			mu.Lock()
			trace = append(trace, "inner>"+tr.Operation())
			mu.Unlock()
			return next(ctx, req)
		}
	}
	client := mustClient(t, server, WithMiddlewares(outer, nil, inner))
	if _, err := client.CallRaw(t.Context(), "eth_blockNumber", json.RawMessage(`[1]`)); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	if _, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}}); err != nil {
		t.Fatalf("BatchRaw: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"outer>eth_blockNumber", "inner>eth_blockNumber", "outer>batch", "inner>batch"}
	if strings.Join(trace, "|") != strings.Join(want, "|") {
		t.Fatalf("trace = %v, want %v", trace, want)
	}
	if single := infos[0]; single.Method != "eth_blockNumber" || string(single.Params) != "[1]" || single.Requests != nil {
		t.Errorf("single CallInfo = %+v", single)
	}
	if batch := infos[1]; batch.Operation != OperationBatch || batch.Method != "" || len(batch.Requests) != 2 || batch.Requests[1].Method != "b" {
		t.Errorf("batch CallInfo = %+v", batch)
	}
}

func TestCallMiddlewareCanShortCircuit(t *testing.T) {
	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = rec.record(r)
		writeResult(w, http.StatusOK, "1", `"ok"`)
	}))
	defer server.Close()

	open := errors.New("circuit open")
	breaker := func(kratos.Handler) kratos.Handler {
		return func(context.Context, any) (any, error) { return nil, open }
	}
	client := mustClient(t, server, WithMiddlewares(breaker))
	_, err := client.CallRaw(t.Context(), "m", nil)
	if !errors.Is(err, open) {
		t.Fatalf("CallRaw error = %v, want the middleware error", err)
	}
	// 中间件自己返回的错误同样带分类：没有分类器认识它，得到保守的 KindUnknown，不重试。
	if got := classificationOf(t, err); got.Kind != KindUnknown || got.Retryable || got.Outcome != selector.OutcomeNodeError {
		t.Fatalf("classification = %+v, want the conservative unknown classification", got)
	}
	if rec.count() != 0 {
		t.Fatalf("the request reached the server %d times despite the short circuit", rec.count())
	}

	// 中间件在没有错误时返回 nil 结果属于契约违反，不能当成成功。
	noop := func(next kratos.Handler) kratos.Handler {
		return func(context.Context, any) (any, error) { return nil, nil }
	}
	client = mustClient(t, server, WithMiddlewares(noop))
	if _, err := client.CallRaw(t.Context(), "m", nil); !errors.Is(err, errNoMiddlewareResult) {
		t.Fatalf("CallRaw error = %v, want errNoMiddlewareResult", err)
	}
}

func TestInvokeEnsuresPeerWithoutOverwritingTheCallers(t *testing.T) {
	server, _ := newEchoServer(t)

	var mu sync.Mutex
	var seen []*selector.Peer
	observe := func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			peer, ok := selector.FromPeerContext(ctx)
			if !ok {
				t.Error("the middleware chain must always see a Peer in ctx")
			}
			mu.Lock()
			seen = append(seen, peer)
			mu.Unlock()
			return next(ctx, req)
		}
	}
	client := mustClient(t, server, WithMiddlewares(observe))

	injected := &selector.Peer{}
	if _, err := client.CallRaw(selector.NewPeerContext(t.Context(), injected), "m", nil); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	if injected.Node() == nil || injected.Node().ID() != directNodeID {
		t.Fatalf("caller-injected peer = %v, want the direct node recorded on it", injected.Node())
	}

	if _, err := client.CallRaw(t.Context(), "m", nil); err != nil {
		t.Fatalf("CallRaw without an injected peer: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 || seen[0] != injected || seen[1] == nil || seen[1] == seen[0] {
		t.Fatalf("peers seen by the middleware = %v, want the injected one kept and a fresh one otherwise", seen)
	}
	if seen[1].Node() == nil || seen[1].Node().ID() != directNodeID {
		t.Fatalf("fresh peer node = %v, want the direct node", seen[1].Node())
	}
}

func TestHTTPClientClassifyUsesTheConfiguredChain(t *testing.T) {
	client, err := NewClient("http://unused.invalid", WithHTTPClient(http.DefaultClient),
		WithClassifier(ErrorClassifierFunc(btcClassifier)))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if got := client.Classify(&RPCError{Code: -5}); got.Kind != KindInvalidRequest || !got.Passthrough || got.Retryable {
		t.Fatalf("Classify(-5) = %+v, want the chain-specific verdict", got)
	}
	// 链专属分类器不认识的错误落到默认规则。
	if got := client.Classify(&HTTPError{StatusCode: 429, RetryAfter: time.Second}); got.Kind != KindRateLimited || got.RetryAfter != time.Second {
		t.Fatalf("Classify(429) = %+v, want the default rate-limit rule", got)
	}
	if got := client.Classify(nil); got.Outcome != selector.OutcomeSuccess {
		t.Fatalf("Classify(nil) = %+v, want success", got)
	}
}
