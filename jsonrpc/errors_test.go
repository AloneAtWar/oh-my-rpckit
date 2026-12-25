package jsonrpc

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRedactURLHidesCredentials(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		secrets []string
	}{
		{"no credentials", "https://example.com/rpc", "https://example.com/rpc", nil},
		{"user and password", "https://alice:s3cr3t@example.com/rpc?x=1#frag", "https://redacted@example.com/rpc?x=1#frag",
			[]string{"alice", "s3cr3t"}},
		{"user only", "https://alice@example.com", "https://redacted@example.com", []string{"alice"}},
		{"email in the query is not a credential", "https://example.com/rpc?to=a@b.com", "https://example.com/rpc?to=a@b.com", nil},
		// 没有协议的地址被 url.Parse 解析成 scheme=alice 加不透明内容，凭据不在 User 字段里。
		{"no scheme", "alice:s3cr3t@example.com:8545", "redacted@example.com:8545", []string{"alice", "s3cr3t"}},
		{"unparseable host", "http://alice:s3cr3t@exa mple.com/%zz", "http://redacted@exa mple.com/%zz", []string{"alice", "s3cr3t"}},
		{"unparseable with query", "http://bob:hunter2@bad host/?x=1", "http://redacted@bad host/?x=1", []string{"bob", "hunter2"}},
		{"plain string endpoint", "eth-rpc", "eth-rpc", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := redactURL(tt.raw)
			if got != tt.want {
				t.Fatalf("redactURL(%q) = %q, want %q", tt.raw, got, tt.want)
			}
			for _, secret := range tt.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("redactURL(%q) = %q leaks %q", tt.raw, got, secret)
				}
			}
		})
	}
}

func TestRPCErrorTextAndUnwrap(t *testing.T) {
	serverErr := &RPCError{Code: -32601, Message: "Method not found", Data: json.RawMessage(`"0x"`)}
	if got, want := serverErr.Error(), `jsonrpc: error code -32601: Method not found (data: "0x")`; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if serverErr.Unwrap() != nil {
		t.Fatal("a server error object has no local cause to unwrap")
	}

	local := &RPCError{Message: "no response for request 2 (b)", cause: ErrNoResult}
	if !errors.Is(local, ErrNoResult) || !strings.Contains(local.Error(), "no response for request 2 (b)") {
		t.Fatalf("local error = %v, want text plus an Unwrap reaching ErrNoResult", local)
	}

	// 超长 data 在文本里截断，结构体里无损保留。
	huge := &RPCError{Code: -32000, Message: "reverted", Data: json.RawMessage(`"` + strings.Repeat("a", 2000) + `"`)}
	if len(huge.Data) != 2002 || len(huge.Error()) > 700 {
		t.Fatalf("text length = %d with data length %d, want the text truncated and the data kept", len(huge.Error()), len(huge.Data))
	}
	var nilErr *RPCError
	if nilErr.Error() != "<nil>" {
		t.Fatalf("nil *RPCError.Error() = %q", nilErr.Error())
	}
}

func TestHTTPErrorTextAndUnwrap(t *testing.T) {
	rateLimited := &HTTPError{
		StatusCode: 429,
		RetryAfter: 30 * time.Second,
		Body:       []byte("<html>\n  Too   many requests </html>"),
	}
	if got, want := rateLimited.Error(), "jsonrpc: http status 429 Too Many Requests (retry after 30s): <html> Too many requests </html>"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	embedded := &HTTPError{StatusCode: 500, RPCError: &RPCError{Code: -5, Message: "Invalid address or key"}, Body: []byte(`{"error":{}}`)}
	if got, want := embedded.Error(), "jsonrpc: http status 500 Internal Server Error: jsonrpc: error code -5: Invalid address or key"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if got, want := (&HTTPError{StatusCode: 599}).Error(), "jsonrpc: http status 599"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	var nilErr *HTTPError
	if nilErr.Error() != "<nil>" {
		t.Fatalf("nil *HTTPError.Error() = %q", nilErr.Error())
	}
}

func TestHTTPErrorUnwrapNeverHandsOutTypedNil(t *testing.T) {
	// 响应体里没有错误对象时，Unwrap 必须是 nil 接口：否则 errors.As 返回 true 并交出 nil 的 *RPCError。
	plain := &HTTPError{StatusCode: http.StatusInternalServerError, Body: []byte("oops")}
	if got := plain.Unwrap(); got != nil {
		t.Fatalf("Unwrap() = %#v, want an untyped nil", got)
	}
	var rpcErr *RPCError
	if errors.As(error(plain), &rpcErr) {
		t.Fatalf("errors.As(*RPCError) = true with rpcErr = %v for an error without an embedded object", rpcErr)
	}

	embedded := &HTTPError{StatusCode: http.StatusInternalServerError, RPCError: &RPCError{Code: -5}}
	var httpErr *HTTPError
	if !errors.As(embedded, &rpcErr) || rpcErr == nil || rpcErr.Code != -5 {
		t.Fatalf("errors.As(*RPCError) = %+v, want the embedded object", rpcErr)
	}
	if !errors.As(embedded, &httpErr) || httpErr != embedded {
		t.Fatal("errors.As(*HTTPError) must still succeed on the same error")
	}
	// 被外层包装后两种取法依然同时成立。
	wrapped := NewClassifiedError(embedded, DefaultClassification(KindUnknown))
	if !errors.As(wrapped, &rpcErr) || rpcErr.Code != -5 || !errors.As(wrapped, &httpErr) || httpErr.StatusCode != 500 {
		t.Fatalf("wrapped error = %v: errors.As should reach both carriers", wrapped)
	}
}

func TestTruncateTextStaysOnRuneBoundaries(t *testing.T) {
	long := strings.Repeat("中文", 100)
	got := truncateText(long, 10)
	if want := "中文中..."; got != want { // 10 字节放得下 3 个完整的 3 字节字符
		t.Fatalf("truncateText = %q, want %q", got, want)
	}
	if got := truncateText("short", 10); got != "short" {
		t.Fatalf("short text was changed: %q", got)
	}
	// 无效 UTF-8 被替换成占位符，结果始终是合法 UTF-8。
	broken := truncateText("ab\xff\xfecdef", 6)
	if !utf8.ValidString(broken) {
		t.Fatalf("truncateText produced invalid UTF-8: %q", broken)
	}
}
