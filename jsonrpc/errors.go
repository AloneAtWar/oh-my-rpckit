package jsonrpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	// ErrNoResult 表示响应缺少 result 字段，或批次里某个请求没有得到响应。它不表示合法的 JSON null，
	// 后者对应 RawResponse.IsNull。
	ErrNoResult = errors.New("jsonrpc: response has no result")
	// ErrResponseTooLarge 表示 2xx 应答的响应体超过 WithMaxResponseBytes 设置的上限。
	ErrResponseTooLarge = errors.New("jsonrpc: response exceeds the size limit")
	// ErrEmptyEndpoint 表示直连模式下 endpoint 为空。
	ErrEmptyEndpoint = errors.New("jsonrpc: endpoint is empty")
	// ErrNilSelector 表示显式传入了 WithSelector(nil)：要么省略该选项直连 endpoint，要么给出非 nil 的 selector。
	ErrNilSelector = errors.New("jsonrpc: WithSelector requires a non-nil selector; omit the option to dial endpoint directly")
	// ErrIDMismatch 表示响应的 id 与请求不一致，响应无法安全地关联到本次请求。
	ErrIDMismatch = errors.New("jsonrpc: response id does not match the request")
	// ErrInvalidBatchResponse 表示批次应答不是合法的 JSON-RPC 响应数组：不是数组、为空数组、
	// 含重复或未请求的 id，或元素不是响应对象。
	ErrInvalidBatchResponse = errors.New("jsonrpc: invalid batch response")
	// ErrMalformedResponse 表示响应体不是合法的 JSON-RPC 响应信封：不是 JSON、不是对象，
	// 或 error 字段不是错误对象。
	ErrMalformedResponse = errors.New("jsonrpc: malformed response")
	// ErrInvalidVersion 表示 WithVersion 给出的版本既不是 Version20 也不是 Version10。
	ErrInvalidVersion = errors.New("jsonrpc: unsupported JSON-RPC version")
	// errNilNodeResponse 表示 NodeTransport 在没有错误时返回了 nil 应答。
	errNilNodeResponse = errors.New("jsonrpc: node transport returned a nil response")
	// errNoMiddlewareResult 表示 Call 中间件链在没有错误时返回了 nil 结果。
	errNoMiddlewareResult = errors.New("jsonrpc: middleware chain returned no response")
)

// nullJSON 是 JSON 字面量 null 的字节形式。
var nullJSON = []byte("null")

// RPCError 是 JSON-RPC 错误对象的无损载体：Code、Message 与原始 Data 原样保留，不裁剪也不翻译。
//
// 除承载服务端返回的错误对象，批次中缺失的响应与 ResultInspector 的改判也会用它把本地错误挂到
// 单个响应项上，此时 Unwrap 返回本地原因（如 ErrNoResult），调用方用 errors.Is 识别。
type RPCError struct {
	// Code 是 JSON-RPC 错误码；本地合成的错误没有服务端错误码时为 0。
	Code int
	// Message 是错误消息。
	Message string
	// Data 是服务端附加的原始数据，没有时为 nil。
	Data json.RawMessage
	// cause 是本地合成时挂上的底层原因；从线上解码出的错误没有它。
	cause error
}

// Error 拼出包含错误码、消息、截断后的 data 以及可选本地原因的错误文本。
func (e *RPCError) Error() string {
	if e == nil {
		return "<nil>"
	}
	var sb strings.Builder
	sb.WriteString("jsonrpc: error")
	if e.Code != 0 {
		fmt.Fprintf(&sb, " code %d", e.Code)
	}
	if e.Message != "" {
		sb.WriteString(": ")
		sb.WriteString(e.Message)
	}
	if len(e.Data) > 0 {
		sb.WriteString(" (data: ")
		sb.WriteString(truncateText(string(e.Data), 512))
		sb.WriteString(")")
	}
	if e.cause != nil {
		sb.WriteString(": ")
		sb.WriteString(e.cause.Error())
	}
	return sb.String()
}

// Unwrap 返回本地合成时挂上的底层原因；服务端返回的错误对象没有底层原因，返回 nil。
func (e *RPCError) Unwrap() error {
	return e.cause
}

// UnmarshalJSON 解析 JSON-RPC 错误对象。Code 接受整数、引号包裹的数字文本与数值为整数的浮点数，
// 解析不出整数时保持 0，不因此丢失 Message 与 Data；Data 原样保留。
func (e *RPCError) UnmarshalJSON(data []byte) error {
	var raw struct {
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	e.Code = parseErrorCode(raw.Code)
	e.Message = raw.Message
	e.Data = raw.Data
	if isJSONNull(e.Data) {
		e.Data = nil
	}
	return nil
}

// HTTPError 是非 2xx 应答的无损载体。响应体里带有 JSON-RPC 错误对象时（如 Bitcoin Core 以 HTTP 500
// 内嵌 {"error":{"code":-5,...}}）它被解析进 RPCError，Unwrap 返回它，因此对同一个错误
// errors.As(err, &httpErr) 与 errors.As(err, &rpcErr) 同时成立，分类器据此按业务错误码判定。
//
// 错误文本只包含状态码、等待时长、错误对象或响应体片段，绝不包含 URL 凭据与 Authorization 头。
type HTTPError struct {
	// StatusCode 是 HTTP 状态码。
	StatusCode int
	// RetryAfter 是 Retry-After 响应头换算出的等待时长，缺失或无法解析时为 0。
	RetryAfter time.Duration
	// Body 是读取到的响应体，超过上限的部分被截断。
	Body []byte
	// Header 是应答头，可能为 nil。
	Header http.Header
	// RPCError 是从响应体中解析出的 JSON-RPC 错误对象；响应体不含错误信封时为 nil。
	RPCError *RPCError
}

// Error 拼出包含状态码、状态文本、可选 retry-after 与错误对象（或响应体片段）的错误文本。
func (e *HTTPError) Error() string {
	if e == nil {
		return "<nil>"
	}
	text := fmt.Sprintf("jsonrpc: http status %d", e.StatusCode)
	if status := http.StatusText(e.StatusCode); status != "" {
		text += " " + status
	}
	if e.RetryAfter > 0 {
		text += fmt.Sprintf(" (retry after %s)", e.RetryAfter)
	}
	switch {
	case e.RPCError != nil:
		text += ": " + e.RPCError.Error()
	case len(e.Body) > 0:
		text += ": " + truncateText(collapseSpace(string(e.Body)), 200)
	}
	return text
}

// Unwrap 返回响应体中解析出的 JSON-RPC 错误对象；没有时返回 nil 接口而不是装着 nil 指针的接口，
// 否则 errors.As(err, &rpcErr) 会对普通 HTTP 错误返回 true 并交出一个 nil 的 *RPCError。
func (e *HTTPError) Unwrap() error {
	if e == nil || e.RPCError == nil {
		return nil
	}
	return e.RPCError
}

// parseErrorCode 把错误码规约为 int：接受整数、引号包裹的数字文本与数值为整数的浮点数，其余返回 0。
func parseErrorCode(code json.RawMessage) int {
	text := strings.TrimSpace(string(code))
	if unquoted, err := strconv.Unquote(text); err == nil {
		text = strings.TrimSpace(unquoted)
	}
	if value, err := strconv.Atoi(text); err == nil {
		return value
	}
	// 少数服务端把整数错误码输出成 1.0 这类浮点数，只接受数值为整数且落在 int32 范围内的值。
	if value, err := strconv.ParseFloat(text, 64); err == nil && value == math.Trunc(value) &&
		value >= math.MinInt32 && value <= math.MaxInt32 {
		return int(value)
	}
	return 0
}

// redactURL 返回可以安全写进日志与错误文本的地址：去掉 userinfo 里的用户名与口令。Node.Address()
// 可能携带凭据，任何错误消息里都只能出现它脱敏后的形式。
//
// 不能只信 url.Parse 的 User 字段：没有协议的地址（alice:s3cr3t@example.com:8545）会被解析成
// scheme=alice 加一段不透明内容，凭据藏在 Opaque 里；地址解析失败时更没有 User 可读。所以解析不出
// userinfo 时一律再按 authority 里的 "@" 手工剥离一次。
func redactURL(raw string) string {
	if parsed, err := url.Parse(raw); err == nil && parsed.User != nil {
		parsed.User = url.User("redacted")
		return parsed.String()
	}
	return redactUnparsedURL(raw)
}

// redactUnparsedURL 按 authority 部分手工剥离凭据：跳过协议前缀，在 authority（第一个 / ? # 之前）
// 里查找最后一个 "@"，把它之前的内容替换为 redacted；没有 "@" 时原样返回。
func redactUnparsedURL(raw string) string {
	rest := raw
	if scheme := strings.Index(raw, "://"); scheme >= 0 {
		rest = raw[scheme+len("://"):]
	}
	authority := rest
	if end := strings.IndexAny(rest, "/?#"); end >= 0 {
		authority = rest[:end]
	}
	at := strings.LastIndex(authority, "@")
	if at < 0 {
		return raw
	}
	return raw[:len(raw)-len(rest)] + "redacted@" + rest[at+1:]
}

// isJSONNull 报告 data 去掉首尾空白后是否是 JSON 字面量 null。
func isJSONNull(data []byte) bool {
	return bytes.Equal(bytes.TrimSpace(data), nullJSON)
}

// truncateText 把 text 截断到最多 limit 个字节：先把无效 UTF-8 替换成占位符，再退回到完整的
// UTF-8 序列边界，避免把多字节字符切成两半。
func truncateText(text string, limit int) string {
	text = strings.ToValidUTF8(text, "\uFFFD")
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + "..."
}

// collapseSpace 把 text 中的连续空白压成单个空格并去掉首尾空白，用于把 HTML 等响应体压成一行片段。
func collapseSpace(text string) string {
	return strings.Join(strings.Fields(text), " ")
}
