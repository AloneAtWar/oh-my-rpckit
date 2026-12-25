package jsonrpc

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
)

// defaultClassifier 是 DefaultClassifier 的实现：只认协议层规则，不认识任何链专属的业务错误码。
type defaultClassifier struct{}

// Classify 按协议层规则判定 err：先看 context、网络与响应信封这类传输层信号，再看标准 JSON-RPC
// 错误码；err 是 *HTTPError 时按 HTTP 状态码规则判定。
func (defaultClassifier) Classify(_ ClassifyContext, err error) (ErrorClassification, bool) {
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return classifyHTTPError(httpErr)
	}
	return classifyPlain(err)
}

// classifyPlain 判定与 HTTP 状态码无关的错误：先看传输层信号，再看标准 JSON-RPC 错误码。
func classifyPlain(err error) (ErrorClassification, bool) {
	if classification, ok := classifyTransport(err); ok {
		return classification, true
	}
	return classifyRPCCode(err)
}

// classifyTransport 判定传输层与响应信封的信号：
//
//	context.Canceled                               KindCanceled   不重试
//	context.DeadlineExceeded、net.Error、EOF        KindTransient  重试
//	ErrResponseTooLarge、ErrNoResult、ErrIDMismatch
//	ErrMalformedResponse、ErrInvalidBatchResponse  KindTransient  重试
func classifyTransport(err error) (ErrorClassification, bool) {
	var netErr net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return DefaultClassification(KindCanceled), true
	case errors.Is(err, context.DeadlineExceeded):
		return DefaultClassification(KindTransient), true
	case errors.As(err, &netErr):
		return DefaultClassification(KindTransient), true
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return DefaultClassification(KindTransient), true
	case errors.Is(err, ErrResponseTooLarge), errors.Is(err, ErrNoResult), errors.Is(err, ErrIDMismatch),
		errors.Is(err, ErrMalformedResponse), errors.Is(err, ErrInvalidBatchResponse):
		return DefaultClassification(KindTransient), true
	default:
		return ErrorClassification{}, false
	}
}

// classifyRPCCode 按标准 JSON-RPC 错误码判定：
//
//	-32700（解析失败）、-32600（无效请求）、-32602（无效参数）  KindInvalidRequest     不重试，透传
//	-32601（方法不存在）                                        KindMethodUnsupported 重试
//	-32603（内部错误）                                          KindTransient         重试
//	-32005（服务端限流）                                        KindRateLimited       重试
//
// 其余错误码属于实现自定义的服务端错误，交给分类链上更靠前的链专属分类器。
func classifyRPCCode(err error) (ErrorClassification, bool) {
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		return ErrorClassification{}, false
	}
	switch rpcErr.Code {
	case -32700, -32600, -32602:
		return DefaultClassification(KindInvalidRequest), true
	case -32601:
		return DefaultClassification(KindMethodUnsupported), true
	case -32603:
		return DefaultClassification(KindTransient), true
	case -32005:
		return DefaultClassification(KindRateLimited), true
	default:
		return ErrorClassification{}, false
	}
}

// classifyHTTPError 判定 *HTTPError：限流与鉴权以状态码为准；内嵌了 JSON-RPC 错误对象且它带有
// 标准错误码时以错误码为准；最后按 HTTP 状态码规则判定。
func classifyHTTPError(httpErr *HTTPError) (ErrorClassification, bool) {
	if classification, ok := classifyAuthOrRateLimit(httpErr); ok {
		return classification, true
	}
	if httpErr.RPCError != nil {
		if classification, ok := classifyRPCCode(httpErr.RPCError); ok {
			return classification, true
		}
	}
	return classifyHTTPStatus(httpErr)
}

// classifyAuthOrRateLimit 处理优先级最高的两个状态码：429 是限流并带上 RetryAfter，
// 401 / 403 是鉴权失败。
func classifyAuthOrRateLimit(httpErr *HTTPError) (ErrorClassification, bool) {
	switch httpErr.StatusCode {
	case http.StatusTooManyRequests:
		classification := DefaultClassification(KindRateLimited)
		classification.RetryAfter = httpErr.RetryAfter
		return classification, true
	case http.StatusUnauthorized, http.StatusForbidden:
		return DefaultClassification(KindAuthError), true
	default:
		return ErrorClassification{}, false
	}
}

// classifyHTTPStatus 按 HTTP 状态码判定：
//
//	404 / 405 / 501                KindMethodUnsupported  重试
//	413                            KindRangeExceeded      不重试，透传
//	其余 5xx                       KindTransient          重试，带上 RetryAfter
//	其余 4xx                       KindInvalidRequest     不重试，透传
//	其他状态码（1xx / 3xx 等）     KindTransient          重试
func classifyHTTPStatus(httpErr *HTTPError) (ErrorClassification, bool) {
	switch code := httpErr.StatusCode; {
	case code == http.StatusNotFound, code == http.StatusMethodNotAllowed, code == http.StatusNotImplemented:
		return DefaultClassification(KindMethodUnsupported), true
	case code == http.StatusRequestEntityTooLarge:
		return DefaultClassification(KindRangeExceeded), true
	case code >= 500 && code <= 599:
		classification := DefaultClassification(KindTransient)
		classification.RetryAfter = httpErr.RetryAfter
		return classification, true
	case code >= 400 && code <= 499:
		return DefaultClassification(KindInvalidRequest), true
	default:
		return DefaultClassification(KindTransient), true
	}
}
