package jsonrpc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseRetryAfterSupportsDeltaSecondsAndHTTPDate(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		header string
		want   time.Duration
	}{
		{"missing", "", 0},
		{"blank", "   ", 0},
		{"delta seconds", "30", 30 * time.Second},
		{"delta seconds with spaces", "  30 ", 30 * time.Second},
		{"zero", "0", 0},
		{"negative clamps to zero", "-5", 0},
		{"http date in the future", now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second},
		{"http date in the past", now.Add(-time.Hour).Format(http.TimeFormat), 0},
		{"rfc850 date", now.Add(time.Minute).Format(time.RFC850), time.Minute},
		{"unparseable", "soon", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ParseRetryAfter(tt.header, now); got != tt.want {
				t.Fatalf("ParseRetryAfter(%q) = %s, want %s", tt.header, got, tt.want)
			}
		})
	}
}

func TestParseRetryAfterClampsOverflow(t *testing.T) {
	limit := time.Duration(maxRetryAfterSeconds) * time.Second
	if got := ParseRetryAfter("99999999999999999999", time.Now()); got != limit {
		t.Fatalf("ParseRetryAfter(overflow) = %s, want the clamp %s", got, limit)
	}
	if got := ParseRetryAfter("9223372036", time.Now()); got != limit {
		t.Fatalf("ParseRetryAfter(just above the limit) = %s, want the clamp %s", got, limit)
	}
	if got := ParseRetryAfter("9223372035", time.Now()); got != 9223372035*time.Second {
		t.Fatalf("ParseRetryAfter(just below the limit) = %s", got)
	}
}

func TestDefaultHTTPClientWidensTheConnectionPool(t *testing.T) {
	client := defaultHTTPClient()
	if client != defaultHTTPClient() {
		t.Fatal("defaultHTTPClient must return the same shared instance")
	}
	if client.Timeout != 120*time.Second {
		t.Errorf("Timeout = %s, want 120s", client.Timeout)
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport = %T, want *http.Transport", client.Transport)
	}
	if transport.MaxIdleConns != 256 || transport.MaxIdleConnsPerHost != 64 || transport.IdleConnTimeout != 90*time.Second {
		t.Errorf("pool = idle %d / per host %d / timeout %s, want 256 / 64 / 90s",
			transport.MaxIdleConns, transport.MaxIdleConnsPerHost, transport.IdleConnTimeout)
	}
	// 必须是 http.DefaultTransport 的克隆，不能改写全局默认值。
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base == transport {
		t.Error("default transport must be a clone, not http.DefaultTransport itself")
	}
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base.MaxIdleConns == 256 {
		t.Error("http.DefaultTransport was mutated by defaultHTTPClient")
	}
}

func TestHTTPNodeTransportSendsPOSTWithHeadersAndBody(t *testing.T) {
	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := rec.record(r); err != nil {
			t.Errorf("record request: %v", err)
		}
		writeResult(w, http.StatusOK, `1`, `"ok"`)
	}))
	defer server.Close()

	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`)
	resp, err := transport.Send(t.Context(), &NodeRequest{
		URL:    server.URL + "/rpc",
		Header: http.Header{"X-Token": {"abc"}, "Content-Type": {"application/problem+json"}},
		Body:   body,
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("response status = %d, want 200", resp.StatusCode)
	}
	// 应答体原样交回（连编码器的换行都在），不被解析或重新序列化。
	var want any
	if err := json.Unmarshal([]byte(`{"jsonrpc":"2.0","id":1,"result":"ok"}`), &want); err != nil {
		t.Fatal(err)
	}
	var got any
	if err := json.Unmarshal(resp.Body, &got); err != nil {
		t.Fatalf("response body = %s is not JSON: %v", resp.Body, err)
	}
	if !reflect.DeepEqual(got, want) || !strings.HasSuffix(string(resp.Body), "\n") {
		t.Fatalf("response body = %s, want the raw %s", resp.Body, want)
	}
	seen := rec.snapshot()[0]
	if seen.method != http.MethodPost || seen.path != "/rpc" || string(seen.body) != string(body) {
		t.Fatalf("request = %s %s body %s, want POST /rpc with the original body", seen.method, seen.path, seen.body)
	}
	if seen.header.Get("X-Token") != "abc" {
		t.Errorf("X-Token = %q, want the caller header", seen.header.Get("X-Token"))
	}
	if seen.header.Get("Content-Type") != "application/problem+json" {
		t.Errorf("Content-Type = %q, want the caller value to win over the default", seen.header.Get("Content-Type"))
	}
	if seen.header.Get("Accept") != "application/json" {
		t.Errorf("Accept = %q, want the default application/json", seen.header.Get("Accept"))
	}
}

func TestHTTPNodeTransportDefaultsContentType(t *testing.T) {
	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = rec.record(r)
		writeResult(w, http.StatusOK, "null", `1`)
	}))
	defer server.Close()
	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}
	if _, err := transport.Send(t.Context(), &NodeRequest{URL: server.URL, Body: []byte(`{}`)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := rec.snapshot()[0].header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
}

func TestHTTPNodeTransportMovesUserInfoIntoBasicAuth(t *testing.T) {
	var auth atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		if r.URL.User != nil {
			t.Errorf("request URL still carries userinfo %q", r.URL.User)
		}
		writeResult(w, http.StatusOK, "null", `1`)
	}))
	defer server.Close()
	credentialed := strings.Replace(server.URL, "://", "://alice:s3cr3t@", 1)

	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}
	if _, err := transport.Send(t.Context(), &NodeRequest{URL: credentialed}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:s3cr3t"))
	if got, _ := auth.Load().(string); got != want {
		t.Fatalf("Authorization = %q, want %q", got, want)
	}

	// 调用方已经配置了 Authorization（如 Bearer）时保留它，不再叠加 Basic 凭据。
	req := &NodeRequest{URL: credentialed, Header: http.Header{"Authorization": {"Bearer tok"}}}
	if _, err := transport.Send(t.Context(), req); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got, _ := auth.Load().(string); got != "Bearer tok" {
		t.Fatalf("Authorization = %q, want the caller's Bearer token", got)
	}
	// Authorization 只写进请求头副本，不回流到调用方的 NodeRequest。
	if req.Header.Get("Authorization") != "Bearer tok" {
		t.Fatalf("NodeRequest.Header was mutated: %v", req.Header)
	}
}

func TestHTTPNodeTransportRejectsBadAddressesWithoutLeakingCredentials(t *testing.T) {
	transport := &httpNodeTransport{client: http.DefaultClient, maxResponseBytes: 1024}
	tests := []struct {
		name string
		url  string
	}{
		{"unsupported scheme", "ftp://alice:s3cr3t@example.com/rpc"},
		{"no scheme", "alice:s3cr3t@example.com:8545"},
		{"unparseable", "http://alice:s3cr3t@exa mple.com/%zz"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := transport.Send(t.Context(), &NodeRequest{URL: tt.url})
			if err == nil {
				t.Fatal("Send must fail for an unusable node address")
			}
			for _, secret := range []string{"alice", "s3cr3t"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error %q leaks the URL credential %q", err, secret)
				}
			}
		})
	}
}

func TestHTTPNodeTransportTurnsNon2xxIntoHTTPError(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       string
		retryAfter string
		wantCode   int
		wantRPC    bool
		wantWait   time.Duration
	}{
		{"bitcoin core 500 with embedded error", http.StatusInternalServerError,
			`{"result":null,"error":{"code":-5,"message":"Invalid address or key"},"id":"curltext"}`, "", 500, true, 0},
		{"provider 429 with embedded error", http.StatusTooManyRequests,
			`{"jsonrpc":"2.0","error":{"code":-32005,"message":"limit exceeded"},"id":null}`, "7", 429, true, 7 * time.Second},
		{"method not found on the path", http.StatusNotFound, ``, "", 404, false, 0},
		{"html error page", http.StatusBadGateway, "<html><body>502 Bad Gateway</body></html>", "", 502, false, 0},
		{"error field is not an object", http.StatusBadRequest, `{"error":"bad request"}`, "", 400, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.Header().Set("X-Vendor", "fixture")
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer server.Close()
			transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}
			resp, err := transport.Send(t.Context(), &NodeRequest{URL: server.URL})
			if resp != nil || err == nil {
				t.Fatalf("Send = (%v, %v), want an error", resp, err)
			}
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) {
				t.Fatalf("Send error = %v (%T), want *HTTPError", err, err)
			}
			if httpErr.StatusCode != tt.wantCode || httpErr.RetryAfter != tt.wantWait {
				t.Errorf("HTTPError status/wait = %d/%s, want %d/%s", httpErr.StatusCode, httpErr.RetryAfter, tt.wantCode, tt.wantWait)
			}
			if string(httpErr.Body) != tt.body || httpErr.Header.Get("X-Vendor") != "fixture" {
				t.Errorf("HTTPError body/header = %q / %v, want the body kept and the header passed through", httpErr.Body, httpErr.Header)
			}
			var rpcErr *RPCError
			if got := errors.As(err, &rpcErr); got != tt.wantRPC || got != (httpErr.RPCError != nil) {
				t.Fatalf("errors.As(*RPCError) = %t, HTTPError.RPCError = %v", got, httpErr.RPCError)
			}
			if tt.wantRPC && rpcErr != httpErr.RPCError {
				t.Errorf("Unwrap returned a different error object")
			}
			if tt.name == "bitcoin core 500 with embedded error" && (rpcErr.Code != -5 || rpcErr.Message != "Invalid address or key") {
				t.Errorf("embedded RPCError = %+v, want code -5 kept verbatim", rpcErr)
			}
		})
	}
}

func TestHTTPErrorKeepsOnlyTheStartOfHugeBodies(t *testing.T) {
	huge := strings.Repeat("x", int(maxErrorBodyBytes)+4096)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, huge)
	}))
	defer server.Close()
	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}
	_, err := transport.Send(t.Context(), &NodeRequest{URL: server.URL})
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("Send error = %v, want *HTTPError", err)
	}
	if int64(len(httpErr.Body)) != maxErrorBodyBytes {
		t.Fatalf("HTTPError.Body keeps %d bytes, want at most %d", len(httpErr.Body), maxErrorBodyBytes)
	}
	if strings.Contains(httpErr.Error(), strings.Repeat("x", 400)) {
		t.Fatal("HTTPError text must truncate the body snippet")
	}
}

func TestHTTPNodeTransportEnforcesResponseSizeLimit(t *testing.T) {
	payload := strings.Repeat("a", 1000)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, payload)
	}))
	defer server.Close()

	// 刚好等于上限：放行；少一个字节：报 ErrResponseTooLarge，且不必读完整个应答体。
	for _, tt := range []struct {
		limit   int64
		wantErr bool
	}{{1000, false}, {999, true}, {0, true}} {
		transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: tt.limit}
		resp, err := transport.Send(t.Context(), &NodeRequest{URL: server.URL})
		if !tt.wantErr {
			if err != nil || string(resp.Body) != payload {
				t.Fatalf("limit %d: Send = (%d bytes, %v), want the whole body", tt.limit, len(resp.Body), err)
			}
			continue
		}
		if !errors.Is(err, ErrResponseTooLarge) || resp != nil {
			t.Fatalf("limit %d: Send = (%v, %v), want ErrResponseTooLarge", tt.limit, resp, err)
		}
	}

	// 上限为 int64 最大值时 limit+1 不能溢出成负数。
	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: math.MaxInt64}
	resp, err := transport.Send(t.Context(), &NodeRequest{URL: server.URL})
	if err != nil || string(resp.Body) != payload {
		t.Fatalf("Send with the max limit = (%d bytes, %v), want the whole body", len(resp.Body), err)
	}
}

func TestHTTPNodeTransportHonorsContextCancellation(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}
	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() {
		_, err := transport.Send(ctx, &NodeRequest{URL: server.URL})
		errCh <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not reach the server")
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Send error = %v, want one wrapping context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return after the context was canceled")
	}
}

func TestNewHTTPErrorFromBodyToleratesNilHeader(t *testing.T) {
	httpErr := newHTTPErrorFromBody(http.StatusForbidden, nil, []byte(`{"error":{"code":-32000,"message":"forbidden"}}`), time.Now())
	if httpErr.RetryAfter != 0 || httpErr.RPCError == nil || httpErr.RPCError.Code != -32000 {
		t.Fatalf("HTTPError = %+v, want the embedded error and no wait", httpErr)
	}
}

// 非 2xx 应答解析 Retry-After（HTTP 日期）时用的是包内可注入的时钟 now，而不是 time.Now：注入的
// 时钟在任何路径上都一致生效。
func TestHTTPNodeTransportMeasuresRetryAfterWithTheInjectedClock(t *testing.T) {
	fixed := time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)
	previous := now
	now = func() time.Time { return fixed }
	t.Cleanup(func() { now = previous })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", fixed.Add(90*time.Second).Format(http.TimeFormat))
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	transport := &httpNodeTransport{client: server.Client(), maxResponseBytes: 1024}

	_, err := transport.Send(t.Context(), &NodeRequest{URL: server.URL})
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusTooManyRequests || httpErr.RetryAfter != 90*time.Second {
		t.Fatalf("Send error = %v, want a 429 whose Retry-After is measured from the injected clock", err)
	}
}
