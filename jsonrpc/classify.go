package jsonrpc

import (
	"errors"
	"net/http"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// ErrorKind 是错误的协议级类别。它只描述 JSON-RPC 与 HTTP 这一层能确定的事，链专属的业务错误码
// （如 BTC 的 -5、EVM 的合约 revert）由调用方经 ErrorClassifier 翻译成这里的类别。
type ErrorKind uint8

const (
	// KindUnknown 表示没有分类器识别该错误：结论保守，按节点故障记账，但不换节点重试。
	KindUnknown ErrorKind = iota
	// KindTransient 表示暂时性故障：网络错误、超时、5xx，或响应体过大、格式非法。
	KindTransient
	// KindRateLimited 表示节点限流：HTTP 429 或 JSON-RPC -32005。
	KindRateLimited
	// KindDataUnavailable 表示节点健康但给不出这份数据视图：缺块、状态已裁剪、尚未追上目标高度。
	KindDataUnavailable
	// KindMethodUnsupported 表示节点不支持该 method 或能力。
	KindMethodUnsupported
	// KindInvalidRequest 表示请求本身非法：JSON-RPC -32700 / -32600 / -32602 或其他 HTTP 4xx。
	KindInvalidRequest
	// KindExecutionError 表示节点正常执行了请求但业务执行失败，如合约 revert。
	KindExecutionError
	// KindRangeExceeded 表示请求的范围或体积超出节点允许的上限，如 HTTP 413。
	KindRangeExceeded
	// KindAuthError 表示鉴权失败或无权访问（HTTP 401 / 403）。
	KindAuthError
	// KindCanceled 表示调用方取消了请求。
	KindCanceled
)

// String 返回类别的简短英文标识，用于日志与指标标签；未取值返回 "unknown"。
func (k ErrorKind) String() string {
	switch k {
	case KindTransient:
		return "transient"
	case KindRateLimited:
		return "rate_limited"
	case KindDataUnavailable:
		return "data_unavailable"
	case KindMethodUnsupported:
		return "method_unsupported"
	case KindInvalidRequest:
		return "invalid_request"
	case KindExecutionError:
		return "execution_error"
	case KindRangeExceeded:
		return "range_exceeded"
	case KindAuthError:
		return "auth_error"
	case KindCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// ErrorClassification 是一次调用的错误结论：既回答「怎么记账」（Outcome、RetryAfter），也回答
// 「要不要重试」（Retryable、Passthrough）。经本包归一化后 Outcome 恒不为 OutcomeAuto。
type ErrorClassification struct {
	// Kind 是协议级类别。
	Kind ErrorKind
	// Outcome 是回灌给 Balancer 的结论。
	Outcome selector.Outcome
	// Retryable 报告换节点或稍后重试是否有意义。
	Retryable bool
	// Passthrough 报告这是不是调用参数或业务执行层面的确定性结果：应原样回传给调用方，
	// 不换节点重试，也不罚分。
	Passthrough bool
	// RetryAfter 是服务端给出的建议等待时长；限流时作为冷却时长回灌。
	RetryAfter time.Duration
}

// ClassifyContext 是分类器判定错误时能看到的上下文：出错的是哪个 method、哪个节点，以及 HTTP 层的
// 状态码与应答头（错误不是 HTTPError 时 HTTPStatus 为 0）。
type ClassifyContext struct {
	// Method 是出错的 JSON-RPC method；批次为 OperationBatch。
	Method string
	// Node 是给出这次应答的节点；选点之前就失败时为 nil。
	Node selector.Node
	// HTTPStatus 是 HTTP 状态码，没有 HTTP 应答时为 0。
	HTTPStatus int
	// HTTPHeader 是 HTTP 应答头，可能为 nil。
	HTTPHeader http.Header
}

// ErrorClassifier 判定一个错误。识别 err 时返回 true 与结论：只填 Kind 时 Outcome、Retryable 与
// Passthrough 由该类别补齐（见 DefaultClassification）；显式填了 Outcome 就以填写的为准。
// 不识别时返回 false，交给分类链上的下一个分类器。
type ErrorClassifier interface {
	// Classify 在识别 err 时返回 true 与部分或完整的结论。
	Classify(c ClassifyContext, err error) (ErrorClassification, bool)
}

// ErrorClassifierFunc 把函数适配成 ErrorClassifier。
type ErrorClassifierFunc func(ClassifyContext, error) (ErrorClassification, bool)

// Classify 调用 f 本身；f 为 nil 时恒不识别。
func (f ErrorClassifierFunc) Classify(c ClassifyContext, err error) (ErrorClassification, bool) {
	if f == nil {
		return ErrorClassification{}, false
	}
	return f(c, err)
}

// chainClassifier 按顺序询问分类链上的每个分类器，第一个识别的给出结论。
type chainClassifier []ErrorClassifier

// Classify 依次询问每个非 nil 的分类器，返回第一个识别 err 的结论。
func (chain chainClassifier) Classify(c ClassifyContext, err error) (ErrorClassification, bool) {
	for _, classifier := range chain {
		if classifier == nil {
			continue
		}
		if classification, ok := classifier.Classify(c, err); ok {
			return classification, true
		}
	}
	return ErrorClassification{}, false
}

// ChainClassifiers 把多个分类器串成一条链：按顺序询问，第一个识别错误的分类器给出结论。
// 链专属分类器应排在 DefaultClassifier() 之前，nil 分类器被跳过；没有任何可用分类器时恒不识别。
func ChainClassifiers(classifiers ...ErrorClassifier) ErrorClassifier {
	chain := make(chainClassifier, 0, len(classifiers))
	for _, classifier := range classifiers {
		if classifier != nil {
			chain = append(chain, classifier)
		}
	}
	return chain
}

// DefaultClassifier 返回只认协议层的默认分类器：context 取消与超时、网络错误、EOF、响应超限，
// HTTP 状态码规则与标准 JSON-RPC 错误码规则。它不认识任何链专属的业务错误码。
func DefaultClassifier() ErrorClassifier {
	return defaultClassifier{}
}

// DefaultClassification 返回类别 kind 的完整默认结论，供链专属分类器在只认得类别时直接取用，
// 再按需覆盖 RetryAfter 等字段。各类别的 Outcome、Retryable 与 Passthrough 见下：
//
//	KindUnknown           OutcomeNodeError        不重试
//	KindTransient         OutcomeNodeError        重试
//	KindRateLimited       OutcomeRateLimited      重试
//	KindDataUnavailable   OutcomeDataUnavailable  重试
//	KindMethodUnsupported OutcomeUnsupported      重试
//	KindInvalidRequest    OutcomeSuccess          不重试，透传
//	KindExecutionError    OutcomeSuccess          不重试，透传
//	KindRangeExceeded     OutcomeSuccess          不重试，透传
//	KindAuthError         OutcomeNodeError        重试
//	KindCanceled          OutcomeCanceled         不重试
func DefaultClassification(kind ErrorKind) ErrorClassification {
	classification := ErrorClassification{Kind: kind, Outcome: selector.OutcomeNodeError}
	switch kind {
	case KindRateLimited:
		classification.Outcome, classification.Retryable = selector.OutcomeRateLimited, true
	case KindTransient, KindAuthError:
		classification.Retryable = true
	case KindDataUnavailable:
		classification.Outcome, classification.Retryable = selector.OutcomeDataUnavailable, true
	case KindMethodUnsupported:
		classification.Outcome, classification.Retryable = selector.OutcomeUnsupported, true
	case KindInvalidRequest, KindExecutionError, KindRangeExceeded:
		classification.Outcome, classification.Passthrough = selector.OutcomeSuccess, true
	case KindCanceled:
		classification.Outcome = selector.OutcomeCanceled
	}
	return classification
}

// classifyError 用分类链 chain 判定 err，返回的结论恒为归一化后的（Outcome 不为 OutcomeAuto）。
// 第二个返回值报告是否有分类器识别该错误；都没有识别时给出 KindUnknown 的保守结论。
//
// err 链上已经带有 *ClassifiedError 时直接返回它保存的结论，不再询问分类链：ResultInspector 的
// 改判、调用方入参错误等结论由此原样到达 done，不会被默认规则改写成节点故障。
//
// err 链上带有 *HTTPError 时，它的状态码与应答头总是先放进 c 再交给分类链，不论它有没有内嵌
// *RPCError。
//
// *HTTPError 内嵌 *RPCError 时的优先级在这里结构性保证，与分类链的组成无关：HTTP 429 与 401 / 403
// 以状态码为准（429 让分类链补充 RetryAfter，见 classifyRateLimited）；其余状态先问分类链内嵌的
// *RPCError，被识别就以它为准（Bitcoin Core 的 HTTP 500 内嵌 -5、标准 -32601 / -32602 都能准确
// 判定），没识别再按状态码判定。
func classifyError(chain ErrorClassifier, c ClassifyContext, err error) (ErrorClassification, bool) {
	if chain == nil {
		chain = DefaultClassifier()
	}
	if classification, ok := ClassificationOf(err); ok {
		return classification, true
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		c.HTTPStatus, c.HTTPHeader = httpErr.StatusCode, httpErr.Header
		if httpErr.RPCError != nil {
			return classifyWithRPCError(chain, c, httpErr)
		}
	}
	if classification, ok := chain.Classify(c, err); ok {
		return normalizeClassification(classification), true
	}
	return DefaultClassification(KindUnknown), false
}

// classifyWithRPCError 处理内嵌 *RPCError 的 *HTTPError，优先级见 classifyError。
func classifyWithRPCError(chain ErrorClassifier, c ClassifyContext, httpErr *HTTPError) (ErrorClassification, bool) {
	switch httpErr.StatusCode {
	case http.StatusTooManyRequests:
		return classifyRateLimited(chain, c, httpErr)
	case http.StatusUnauthorized, http.StatusForbidden:
		return DefaultClassification(KindAuthError), true
	}
	if classification, ok := chain.Classify(c, httpErr.RPCError); ok {
		return normalizeClassification(classification), true
	}
	if classification, ok := chain.Classify(c, httpErr); ok {
		return normalizeClassification(classification), true
	}
	return DefaultClassification(KindUnknown), false
}

// classifyRateLimited 处理 HTTP 429：状态码本身就是限流的定论，分类链只能补充 RetryAfter（如从
// X-RateLimit-Reset 这类非标准应答头，或内嵌错误对象的 data 里取）。分类链的结论只有在同样判为
// 限流时才被采纳：它不能把 429 改判成别的类别，比如把内嵌的 -5 认成缺数据。分类链没有给出
// RetryAfter 时退回 *HTTPError 自己解析出的 Retry-After。
func classifyRateLimited(chain ErrorClassifier, c ClassifyContext, httpErr *HTTPError) (ErrorClassification, bool) {
	fallback := DefaultClassification(KindRateLimited)
	fallback.RetryAfter = httpErr.RetryAfter
	classification, ok := chain.Classify(c, httpErr)
	if !ok || classification.Kind != KindRateLimited {
		return fallback, true
	}
	classification = normalizeClassification(classification)
	if classification.RetryAfter == 0 {
		classification.RetryAfter = httpErr.RetryAfter
	}
	return classification, true
}

// normalizeClassification 补齐分类器留空的字段：Outcome 仍为 OutcomeAuto（零值）说明分类器只认得
// 类别，Outcome、Retryable 与 Passthrough 全部按 Kind 的默认结论补齐，RetryAfter 保留。
func normalizeClassification(classification ErrorClassification) ErrorClassification {
	if classification.Outcome != selector.OutcomeAuto {
		return classification
	}
	filled := DefaultClassification(classification.Kind)
	filled.RetryAfter = classification.RetryAfter
	return filled
}

// outcomeRank 给 Outcome 排定批次归并时的优先级，数值越大越优先：
// RateLimited > NodeError > Unsupported > DataUnavailable > Canceled > Observed > Success。
var outcomeRank = [...]int{
	selector.OutcomeObserved:        1,
	selector.OutcomeCanceled:        2,
	selector.OutcomeDataUnavailable: 3,
	selector.OutcomeUnsupported:     4,
	selector.OutcomeNodeError:       5,
	selector.OutcomeRateLimited:     6,
}

// outcomeRankOf 返回 outcome 在归并里的优先级（见 outcomeRank）。OutcomeAuto 与尚未在 outcomeRank 登记
// 的取值（selector 之后新增的 Outcome，或 ResultInspector 给出的越界取值）不参与归并，一律按最低优先级
// 处理：查表前先判越界，任何取值都不会让索引 panic。
func outcomeRankOf(outcome selector.Outcome) int {
	if int(outcome) >= len(outcomeRank) {
		return 0
	}
	return outcomeRank[outcome]
}

// reduceOutcomes 把 base 与 ResultInspector 的记账结论覆写（overrides）归并成一个回灌给 Balancer 的结论：
// 取优先级最高的 Outcome（见 outcomeRank），并列时取 base。base 是没有覆写时本来的结论（成功，或各项
// 错误归并出的结论），overrides 里的 OutcomeAuto 与越界取值不参与归并。
func reduceOutcomes(base selector.Outcome, overrides []selector.Outcome) selector.Outcome {
	for _, outcome := range overrides {
		if outcomeRankOf(outcome) > outcomeRankOf(base) {
			base = outcome
		}
	}
	return base
}

// reduceClassifications 把批次内各项错误的结论归并成一个回灌给 Balancer 的结论：取优先级最高的
// Outcome（见 outcomeRank），并列时取先出现的；RetryAfter 取其中最大的非零值。
// classes 为空时返回成功的结论。
func reduceClassifications(classes []ErrorClassification) ErrorClassification {
	if len(classes) == 0 {
		return ErrorClassification{Outcome: selector.OutcomeSuccess}
	}
	best := classes[0]
	for _, class := range classes[1:] {
		if outcomeRankOf(class.Outcome) > outcomeRankOf(best.Outcome) {
			best = class
		}
	}
	for _, class := range classes {
		best.RetryAfter = max(best.RetryAfter, class.RetryAfter)
	}
	return best
}
