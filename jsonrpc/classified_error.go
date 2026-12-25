package jsonrpc

import "errors"

// ClassifiedError 是带上结构化分类的错误包装：分类不改变错误消息，Unwrap 返回原始错误，
// errors.Is 与 errors.As 照常穿透到 *HTTPError、*RPCError 等无损载体。
type ClassifiedError struct {
	// Err 是被分类的原始错误。
	Err error
	// Classification 是归一化后的结论。
	Classification ErrorClassification
}

// NewClassifiedError 用 classification 包装 err 并补齐留空的字段；err 为 nil 时返回 nil。
func NewClassifiedError(err error, classification ErrorClassification) *ClassifiedError {
	if err == nil {
		return nil
	}
	return &ClassifiedError{Err: err, Classification: normalizeClassification(classification)}
}

// Error 返回原始错误的文本；分类不改变错误消息。
func (e *ClassifiedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return e.Err.Error()
}

// Unwrap 返回原始错误。
func (e *ClassifiedError) Unwrap() error {
	return e.Err
}

// ClassificationOf 取出 err 链上最近的 *ClassifiedError 的结论；err 为 nil 或没有分类过时返回 false。
func ClassificationOf(err error) (ErrorClassification, bool) {
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified == nil {
		return ErrorClassification{}, false
	}
	return classified.Classification, true
}

// IsRetryable 报告 err 是否被分类为值得重试。未经分类的错误（nil、选点失败、业务代码自己的错误）
// 一律返回 false，因此可以直接交给 middleware.WithShouldRetry 与
// middleware.WithShouldHedgeOnError，让确定性错误不触发跨节点重试与对冲。
func IsRetryable(err error) bool {
	classification, ok := ClassificationOf(err)
	return ok && classification.Retryable
}
