package jsonrpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// defaultMaxResponseBytes 是 2xx 应答体默认的大小上限：64 MiB。
	defaultMaxResponseBytes = int64(64 << 20)
	// maxErrorBodyBytes 是非 2xx 应答体保留在 HTTPError.Body 中的上限，超出部分丢弃。
	maxErrorBodyBytes = int64(32 << 10)
)

// maxRetryAfterSeconds 是 Retry-After 延迟秒数的上限，换算成 time.Duration 不会溢出。
// 显式使用 int64，避免 32 位平台（GOARCH=386 / arm）上 int 溢出。
const maxRetryAfterSeconds = int64(math.MaxInt64 / time.Second)

var (
	defaultHTTPClientOnce sync.Once
	defaultHTTPClientInst *http.Client
	// now 返回当前时间，构造 *HTTPError 时用它把 Retry-After 的 HTTP-date 换算成剩余时长；测试可替换。
	now = time.Now
)

// ParseRetryAfter 解析 Retry-After 响应头，now 是收到响应的时刻：
//   - 延迟秒数：非负整数，按秒换算；负数按 0，超出 time.Duration 可表示范围时截断到上限，不会溢出；
//   - HTTP-date（http.ParseTime 接受的三种格式）：换算成相对 now 的剩余时长，已经过去的时间点视为 0；
//   - 缺失、空白或无法解析的值一律返回 0。
func ParseRetryAfter(header string, now time.Time) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	// 超出 int64 范围时 ParseInt 同时返回截断到边界的值与 ErrRange，据此截断而不是把它当成无法解析。
	seconds, err := strconv.ParseInt(header, 10, 64)
	if err == nil || errors.Is(err, strconv.ErrRange) {
		return time.Duration(min(max(seconds, 0), maxRetryAfterSeconds)) * time.Second
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(at.Sub(now), 0)
	}
	return 0
}

// defaultHTTPClient 返回包级共享的默认 HTTP 客户端：克隆 http.DefaultTransport，放宽空闲连接池
// （多个节点共享同一个连接池），并设置 120s 总超时。只在构造时没有传入 WithHTTPClient 时兜底。
func defaultHTTPClient() *http.Client {
	defaultHTTPClientOnce.Do(func() {
		transport, ok := http.DefaultTransport.(*http.Transport)
		if ok {
			transport = transport.Clone()
		} else {
			transport = &http.Transport{Proxy: http.ProxyFromEnvironment}
		}
		transport.MaxIdleConns = 256
		transport.MaxIdleConnsPerHost = 64
		transport.IdleConnTimeout = 90 * time.Second
		defaultHTTPClientInst = &http.Client{Transport: transport, Timeout: 120 * time.Second}
	})
	return defaultHTTPClientInst
}

// httpNodeTransport 是默认的 NodeTransport：对 req.URL 发一次 HTTP POST。它不持有任何状态，
// 可以被任意多个调用并发使用。
type httpNodeTransport struct {
	client           *http.Client
	maxResponseBytes int64
}

// Send 向 req.URL 发送 req.Body，并把应答转成 NodeResponse：非 2xx 应答转成 *HTTPError，
// 2xx 应答体超过 maxResponseBytes 时返回包装 ErrResponseTooLarge 的错误。
//
// req.URL 携带 userinfo 时，拨号前把 userinfo 换算成 Authorization 头（已有 Authorization 时保留
// 调用方的凭据），请求 URL 自身不再带凭据，随后 net/http 产生的错误也就不会带出口令。
func (t *httpNodeTransport) Send(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
	target, err := parseNodeURL(req.URL)
	if err != nil {
		return nil, err
	}
	header := cloneHeader(req.Header)
	// 调用方显式设置过的 Content-Type / Accept 优先，这里只补默认值。
	if header.Get("Content-Type") == "" {
		header.Set("Content-Type", "application/json")
	}
	if header.Get("Accept") == "" {
		header.Set("Accept", "application/json")
	}
	applyBasicAuth(target, header)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(),
		bytes.NewReader(req.Body))
	if err != nil {
		return nil, fmt.Errorf("jsonrpc: build request to %s: %w", target.String(), err)
	}
	httpRequest.Header = header
	httpResponse, err := t.client.Do(httpRequest)
	if err != nil {
		return nil, err
	}
	defer httpResponse.Body.Close()
	if httpResponse.StatusCode < http.StatusOK || httpResponse.StatusCode > 299 {
		return nil, newHTTPError(httpResponse, now())
	}
	body, err := readBounded(httpResponse.Body, t.maxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("jsonrpc: read response from %s: %w", target.String(), err)
	}
	if int64(len(body)) > t.maxResponseBytes {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrResponseTooLarge, t.maxResponseBytes)
	}
	return &NodeResponse{StatusCode: httpResponse.StatusCode, Header: httpResponse.Header, Body: body}, nil
}

// parseNodeURL 解析节点地址，要求 http 或 https 协议。错误文本里只出现脱敏后的地址。
func parseNodeURL(raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		// *url.Error 的文本包含原始地址，只保留它的底层原因。
		return nil, fmt.Errorf("jsonrpc: invalid node address %s: %w", redactURL(raw), errors.Unwrap(err))
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("jsonrpc: unsupported scheme in node address %s", redactURL(raw))
	}
	return parsed, nil
}

// applyBasicAuth 把 target 里的 userinfo 换算成 Authorization 头并从地址中删除：除非 header 已经带有
// Authorization（调用方配置了 Bearer 等凭据），否则按 user:password 设置 Basic 认证。
func applyBasicAuth(target *url.URL, header http.Header) {
	user := target.User
	target.User = nil
	if user == nil || header.Get("Authorization") != "" {
		return
	}
	password, _ := user.Password()
	header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user.Username()+":"+password)))
}

// newHTTPError 把非 2xx 应答转成 *HTTPError。
func newHTTPError(resp *http.Response, now time.Time) *HTTPError {
	body, _ := readBounded(resp.Body, maxErrorBodyBytes)
	return newHTTPErrorFromBody(resp.StatusCode, resp.Header, body, now)
}

// newHTTPErrorFromBody 用状态码、应答头与响应体构造 *HTTPError：响应体超过上限的部分丢弃，
// Retry-After 换算成等待时长；然后尝试从响应体中解析 JSON-RPC 错误对象——Bitcoin Core 的 HTTP 500
// 内嵌 {"error":{"code":-5,...}}，EVM、Solana 服务商的 400 / 429 / 500 也内嵌错误对象。
// 只有解析成功才填 RPCError，分类器据此按业务错误码而不是状态码判定。
func newHTTPErrorFromBody(statusCode int, header http.Header, body []byte, now time.Time) *HTTPError {
	if int64(len(body)) > maxErrorBodyBytes {
		body = body[:maxErrorBodyBytes]
	}
	httpErr := &HTTPError{
		StatusCode: statusCode,
		RetryAfter: ParseRetryAfter(header.Get("Retry-After"), now),
		Body:       body,
		Header:     header,
	}
	if parsed, err := decodeEnvelope(body); err == nil {
		httpErr.RPCError = parsed.response.Error
	}
	return httpErr
}

// readBounded 最多读取 limit+1 字节：多读的一个字节用来判断是否超限，不必把整个应答体读完。
func readBounded(r io.Reader, limit int64) ([]byte, error) {
	if limit < 0 {
		limit = 0
	}
	if limit == math.MaxInt64 {
		return io.ReadAll(r)
	}
	return io.ReadAll(io.LimitReader(r, limit+1))
}
