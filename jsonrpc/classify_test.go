package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

func TestDefaultClassifierProtocolRules(t *testing.T) {
	httpErr := func(status int, retryAfter time.Duration) error {
		return &HTTPError{StatusCode: status, RetryAfter: retryAfter}
	}
	rpcErr := func(code int) error { return &RPCError{Code: code, Message: "fixture"} }
	tests := []struct {
		name        string
		err         error
		kind        ErrorKind
		outcome     selector.Outcome
		retryable   bool
		passthrough bool
		retryAfter  time.Duration
	}{
		{"context canceled", fmt.Errorf("post: %w", context.Canceled), KindCanceled, selector.OutcomeCanceled, false, false, 0},
		{"context deadline exceeded", fmt.Errorf("post: %w", context.DeadlineExceeded), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"net error", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"io.EOF", io.EOF, KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"io.ErrUnexpectedEOF", fmt.Errorf("read body: %w", io.ErrUnexpectedEOF), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"response too large", fmt.Errorf("%w: more than 10 bytes", ErrResponseTooLarge), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"no result", ErrNoResult, KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"id mismatch", ErrIDMismatch, KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"malformed response", ErrMalformedResponse, KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"invalid batch response", ErrInvalidBatchResponse, KindTransient, selector.OutcomeNodeError, true, false, 0},

		{"http 429", httpErr(http.StatusTooManyRequests, 7*time.Second), KindRateLimited, selector.OutcomeRateLimited, true, false, 7 * time.Second},
		{"http 401", httpErr(http.StatusUnauthorized, 0), KindAuthError, selector.OutcomeNodeError, true, false, 0},
		{"http 403", httpErr(http.StatusForbidden, 0), KindAuthError, selector.OutcomeNodeError, true, false, 0},
		{"http 404", httpErr(http.StatusNotFound, 0), KindMethodUnsupported, selector.OutcomeUnsupported, true, false, 0},
		{"http 405", httpErr(http.StatusMethodNotAllowed, 0), KindMethodUnsupported, selector.OutcomeUnsupported, true, false, 0},
		{"http 413", httpErr(http.StatusRequestEntityTooLarge, 0), KindRangeExceeded, selector.OutcomeSuccess, false, true, 0},
		{"http 400", httpErr(http.StatusBadRequest, 0), KindInvalidRequest, selector.OutcomeSuccess, false, true, 0},
		{"http 422", httpErr(http.StatusUnprocessableEntity, 0), KindInvalidRequest, selector.OutcomeSuccess, false, true, 0},
		{"http 500", httpErr(http.StatusInternalServerError, 0), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"http 501", httpErr(http.StatusNotImplemented, 0), KindMethodUnsupported, selector.OutcomeUnsupported, true, false, 0},
		{"http 502", httpErr(http.StatusBadGateway, 0), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"http 503 with retry-after", httpErr(http.StatusServiceUnavailable, 30*time.Second), KindTransient, selector.OutcomeNodeError, true, false, 30 * time.Second},
		{"http 599", httpErr(599, 0), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"http 304", httpErr(http.StatusNotModified, 0), KindTransient, selector.OutcomeNodeError, true, false, 0},

		{"rpc -32700", rpcErr(-32700), KindInvalidRequest, selector.OutcomeSuccess, false, true, 0},
		{"rpc -32600", rpcErr(-32600), KindInvalidRequest, selector.OutcomeSuccess, false, true, 0},
		{"rpc -32602", rpcErr(-32602), KindInvalidRequest, selector.OutcomeSuccess, false, true, 0},
		{"rpc -32601", rpcErr(-32601), KindMethodUnsupported, selector.OutcomeUnsupported, true, false, 0},
		{"rpc -32603", rpcErr(-32603), KindTransient, selector.OutcomeNodeError, true, false, 0},
		{"rpc -32005", rpcErr(-32005), KindRateLimited, selector.OutcomeRateLimited, true, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			classification, ok := classifyError(DefaultClassifier(), ClassifyContext{}, tt.err)
			if !ok {
				t.Fatalf("classifyError(%v) was not recognized, want %s", tt.err, tt.kind)
			}
			want := ErrorClassification{
				Kind: tt.kind, Outcome: tt.outcome, Retryable: tt.retryable, Passthrough: tt.passthrough, RetryAfter: tt.retryAfter,
			}
			if classification != want {
				t.Fatalf("classification = %+v, want %+v", classification, want)
			}
		})
	}
}

func TestDefaultClassifierLeavesChainSpecificErrorsToTheChain(t *testing.T) {
	for _, err := range []error{
		errors.New("some business failure"),
		&RPCError{Code: -32000, Message: "execution reverted"},
		&RPCError{Code: -5, Message: "Invalid address or key"},
		selector.ErrPinnedNodeUnavailable,
	} {
		classification, ok := classifyError(DefaultClassifier(), ClassifyContext{}, err)
		if ok {
			t.Errorf("classifyError(%v) = recognized, want it left to chain-specific classifiers", err)
		}
		if classification != DefaultClassification(KindUnknown) {
			t.Errorf("fallback classification = %+v, want the conservative unknown one", classification)
		}
	}
	if IsRetryable(errors.New("unclassified")) {
		t.Error("unclassified errors must not be retryable")
	}
}

// btcClassifier 模拟链专属分类器：Bitcoin Core 的 -5（无效地址或 key）是确定性错误，-28 是钱包未就绪。
func btcClassifier(_ ClassifyContext, err error) (ErrorClassification, bool) {
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		return ErrorClassification{}, false
	}
	switch rpcErr.Code {
	case -5:
		return ErrorClassification{Kind: KindInvalidRequest}, true
	case -28:
		return ErrorClassification{Kind: KindDataUnavailable, RetryAfter: 2 * time.Second}, true
	}
	return ErrorClassification{}, false
}

func TestHTTPErrorWithEmbeddedRPCErrorPrecedence(t *testing.T) {
	embedded := func(status int, code int, retryAfter time.Duration) error {
		return &HTTPError{StatusCode: status, RetryAfter: retryAfter, RPCError: &RPCError{Code: code, Message: "fixture"}}
	}
	withChain := ChainClassifiers(ErrorClassifierFunc(btcClassifier), DefaultClassifier())
	tests := []struct {
		name        string
		chain       ErrorClassifier
		err         error
		kind        ErrorKind
		retryAfter  time.Duration
		passthrough bool
	}{
		// 429 与 401 / 403 以状态码为准，盖过内嵌错误对象与链专属分类器。
		{"429 beats the embedded btc error", withChain, embedded(429, -5, 7*time.Second), KindRateLimited, 7 * time.Second, false},
		{"429 keeps retry-after", DefaultClassifier(), embedded(429, -32601, 9*time.Second), KindRateLimited, 9 * time.Second, false},
		{"401 beats the embedded invalid params", DefaultClassifier(), embedded(401, -32602, 0), KindAuthError, 0, false},
		{"403 beats the chain classifier", withChain, embedded(403, -28, 0), KindAuthError, 0, false},

		// 其余状态下内嵌错误对象优先于原始状态码：链专属分类器与标准错误码都能准确判定。
		{"btc -5 inside http 500", withChain, embedded(500, -5, 0), KindInvalidRequest, 0, true},
		{"btc -28 inside http 500", withChain, embedded(500, -28, 0), KindDataUnavailable, 2 * time.Second, false},
		{"standard -32601 inside http 500", DefaultClassifier(), embedded(500, -32601, 0), KindMethodUnsupported, 0, false},
		{"standard -32602 inside http 400", DefaultClassifier(), embedded(400, -32602, 0), KindInvalidRequest, 0, true},
		{"standard -32005 inside http 500", DefaultClassifier(), embedded(500, -32005, 0), KindRateLimited, 0, false},

		// 内嵌错误对象没人认得时回到状态码规则。
		{"unrecognized error inside http 500 falls back to the status", DefaultClassifier(), embedded(500, -32000, 0), KindTransient, 0, false},
		{"btc -5 without the chain classifier falls back to the status", DefaultClassifier(), embedded(500, -5, 0), KindTransient, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			classification, ok := classifyError(tt.chain, ClassifyContext{}, tt.err)
			if !ok || classification.Kind != tt.kind || classification.RetryAfter != tt.retryAfter || classification.Passthrough != tt.passthrough {
				t.Fatalf("classification = (%+v, %t), want kind %s retry-after %s passthrough %t",
					classification, ok, tt.kind, tt.retryAfter, tt.passthrough)
			}
		})
	}
}

func TestClassifyErrorGivesChainTheHTTPContextOfEmbeddedErrors(t *testing.T) {
	header := http.Header{"X-Vendor": {"fixture"}}
	embedded := fmt.Errorf("call: %w", &HTTPError{StatusCode: http.StatusBadRequest, Header: header, RPCError: &RPCError{Code: -32000}})
	node := testNode(t, "n1", "http://n1")
	var seen []ClassifyContext
	probe := ErrorClassifierFunc(func(c ClassifyContext, _ error) (ErrorClassification, bool) {
		seen = append(seen, c)
		return ErrorClassification{}, false
	})
	classifyError(ChainClassifiers(probe, DefaultClassifier()), ClassifyContext{Method: "eth_call", Node: node}, embedded)
	// 先以内嵌的 *RPCError 询问，再以 *HTTPError 本身询问；两次都带着 HTTP 层信息与调用上下文。
	if len(seen) != 2 {
		t.Fatalf("probe got %d calls, want the embedded error first and the HTTP error second", len(seen))
	}
	for i, c := range seen {
		if c.Method != "eth_call" || c.Node != node || c.HTTPStatus != http.StatusBadRequest || c.HTTPHeader.Get("X-Vendor") != "fixture" {
			t.Fatalf("call %d context = %+v, want the method, node and HTTP layer filled in", i, c)
		}
	}
}

// *HTTPError 的状态码与应答头对分类链总是可见，不论它有没有内嵌 *RPCError。
func TestClassifyErrorGivesChainTheHTTPContextOfPlainHTTPErrors(t *testing.T) {
	plain := fmt.Errorf("call: %w", &HTTPError{StatusCode: http.StatusBadGateway, Header: http.Header{"X-Vendor": {"fixture"}}})
	probe := ErrorClassifierFunc(func(c ClassifyContext, _ error) (ErrorClassification, bool) {
		if c.HTTPStatus != http.StatusBadGateway || c.HTTPHeader.Get("X-Vendor") != "fixture" {
			t.Errorf("probe saw %+v, want the status and header of the plain HTTP error", c)
		}
		return ErrorClassification{}, false
	})
	if _, ok := classifyError(ChainClassifiers(probe, DefaultClassifier()), ClassifyContext{}, plain); !ok {
		t.Fatal("the default classifier must still recognize a 502")
	}
}

// vendorRetryAfter 模拟从非标准应答头 X-RateLimit-Reset（秒数）或内嵌错误对象的 data（retry_after_ms）
// 里取限流等待时长的链专属分类器；两者都没有时不识别。
func vendorRetryAfter(c ClassifyContext, err error) (ErrorClassification, bool) {
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		return ErrorClassification{}, false
	}
	if reset := c.HTTPHeader.Get("X-RateLimit-Reset"); reset != "" {
		seconds, _ := strconv.Atoi(reset)
		return ErrorClassification{Kind: KindRateLimited, RetryAfter: time.Duration(seconds) * time.Second}, true
	}
	var hint struct {
		RetryAfterMS int64 `json:"retry_after_ms"`
	}
	if httpErr.RPCError != nil && json.Unmarshal(httpErr.RPCError.Data, &hint) == nil && hint.RetryAfterMS > 0 {
		return ErrorClassification{Kind: KindRateLimited, RetryAfter: time.Duration(hint.RetryAfterMS) * time.Millisecond}, true
	}
	return ErrorClassification{}, false
}

// HTTP 429 内嵌 JSON-RPC 错误对象时，分类链照样拿到状态码、应答头与错误对象，可以补充非标准的
// RetryAfter；但它不能把 429 改判成别的类别。
func TestClassifyErrorLetsTheChainRefineRetryAfterOnHTTP429(t *testing.T) {
	chain := ChainClassifiers(ErrorClassifierFunc(vendorRetryAfter), DefaultClassifier())
	// 应答头经 Set 写入：真实应答的键都是规范形式，直接写字面量会因大小写不同而查不到。
	vendorHeader := http.Header{}
	vendorHeader.Set("X-RateLimit-Reset", "90")
	bothHeaders := vendorHeader.Clone()
	bothHeaders.Set("Retry-After", "7")
	tests := []struct {
		name             string
		header           http.Header
		rpcData          string
		parsedRetryAfter time.Duration
		wantRetryAfter   time.Duration
	}{
		{"vendor response header", vendorHeader, "", 0, 90 * time.Second},
		{"vendor response header beats the standard one", bothHeaders, "", 7 * time.Second, 90 * time.Second},
		{"embedded error data", http.Header{}, `{"retry_after_ms":1500}`, 0, 1500 * time.Millisecond},
		{"standard Retry-After when the vendor says nothing", http.Header{}, `{"hint":"busy"}`, 7 * time.Second, 7 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fmt.Errorf("call: %w", &HTTPError{
				StatusCode: http.StatusTooManyRequests,
				RetryAfter: tt.parsedRetryAfter,
				Header:     tt.header,
				RPCError:   &RPCError{Code: -32000, Message: "busy", Data: json.RawMessage(tt.rpcData)},
			})
			classification, ok := classifyError(chain, ClassifyContext{}, err)
			want := DefaultClassification(KindRateLimited)
			want.RetryAfter = tt.wantRetryAfter
			if !ok || classification != want {
				t.Fatalf("classification = (%+v, %t), want rate limited with retry-after %s: %+v", classification, ok, tt.wantRetryAfter, want)
			}
		})
	}

	// 分类链认出内嵌的 -5，也不能把 429 降级成确定性错误：仍然是限流，等待时长取 *HTTPError 解析出的值。
	downgrade := ChainClassifiers(ErrorClassifierFunc(btcClassifier), DefaultClassifier())
	err := &HTTPError{StatusCode: http.StatusTooManyRequests, RetryAfter: 7 * time.Second,
		RPCError: &RPCError{Code: -5, Message: "Invalid address or key"}}
	classification, ok := classifyError(downgrade, ClassifyContext{}, err)
	want := ErrorClassification{Kind: KindRateLimited, Outcome: selector.OutcomeRateLimited, Retryable: true, RetryAfter: 7 * time.Second}
	if !ok || classification != want {
		t.Fatalf("classification = (%+v, %t), want the 429 kept as rate limiting: %+v", classification, ok, want)
	}
}

func TestClassifyErrorNormalizesKindOnlyClassifications(t *testing.T) {
	kindOnly := ErrorClassifierFunc(func(ClassifyContext, error) (ErrorClassification, bool) {
		return ErrorClassification{Kind: KindRateLimited, RetryAfter: 3 * time.Second}, true
	})
	classification, ok := classifyError(ChainClassifiers(kindOnly), ClassifyContext{}, errors.New("x"))
	if want := (ErrorClassification{Kind: KindRateLimited, Outcome: selector.OutcomeRateLimited, Retryable: true, RetryAfter: 3 * time.Second}); !ok || classification != want {
		t.Fatalf("classification = (%+v, %t), want the kind defaults filled in: %+v", classification, ok, want)
	}

	// 显式给出 Outcome 的分类器对自己的结论负责，Retryable 与 Passthrough 以它填的为准。
	explicit := ErrorClassifierFunc(func(ClassifyContext, error) (ErrorClassification, bool) {
		return ErrorClassification{Kind: KindTransient, Outcome: selector.OutcomeSuccess, Passthrough: true}, true
	})
	classification, ok = classifyError(ChainClassifiers(explicit), ClassifyContext{}, errors.New("x"))
	if want := (ErrorClassification{Kind: KindTransient, Outcome: selector.OutcomeSuccess, Passthrough: true}); !ok || classification != want {
		t.Fatalf("classification = (%+v, %t), want it kept as given: %+v", classification, ok, want)
	}
}

// 已经带分类的错误不再重新分类：ResultInspector 的改判必须原样到达 done。这里故意用一条默认规则
// 认不出的错误，保证结论来自链上已有的分类而不是默认分类器碰巧给出同样的答案。
func TestClassifyErrorKeepsAnExistingClassification(t *testing.T) {
	inspector := NewClassifiedError(errors.New("block not available"), DefaultClassification(KindDataUnavailable))
	probe := ErrorClassifierFunc(func(ClassifyContext, error) (ErrorClassification, bool) {
		t.Error("an already classified error must not be classified again")
		return ErrorClassification{}, false
	})
	chain := ChainClassifiers(probe, DefaultClassifier())
	want := inspector.Classification
	for name, err := range map[string]error{
		"itself":         inspector,
		"wrapped":        fmt.Errorf("call: %w", inspector),
		"batch item":     &RPCError{Code: -32000, Message: "rejected", cause: inspector},
		"deeply wrapped": fmt.Errorf("a: %w", fmt.Errorf("b: %w", &RPCError{Code: -32000, cause: inspector})),
	} {
		classification, ok := classifyError(chain, ClassifyContext{}, err)
		if !ok || classification != want {
			t.Errorf("%s: classification = (%+v, %t), want the existing one %+v", name, classification, ok, want)
		}
	}
}

func TestDefaultClassificationMatchesKindTable(t *testing.T) {
	tests := []struct {
		kind        ErrorKind
		outcome     selector.Outcome
		retryable   bool
		passthrough bool
	}{
		{KindUnknown, selector.OutcomeNodeError, false, false},
		{KindTransient, selector.OutcomeNodeError, true, false},
		{KindRateLimited, selector.OutcomeRateLimited, true, false},
		{KindDataUnavailable, selector.OutcomeDataUnavailable, true, false},
		{KindMethodUnsupported, selector.OutcomeUnsupported, true, false},
		{KindInvalidRequest, selector.OutcomeSuccess, false, true},
		{KindExecutionError, selector.OutcomeSuccess, false, true},
		{KindRangeExceeded, selector.OutcomeSuccess, false, true},
		{KindAuthError, selector.OutcomeNodeError, true, false},
		{KindCanceled, selector.OutcomeCanceled, false, false},
	}
	for _, tt := range tests {
		got := DefaultClassification(tt.kind)
		if got.Kind != tt.kind || got.Outcome != tt.outcome || got.Retryable != tt.retryable || got.Passthrough != tt.passthrough {
			t.Errorf("DefaultClassification(%s) = %+v, want outcome %s retryable %t passthrough %t",
				tt.kind, got, tt.outcome, tt.retryable, tt.passthrough)
		}
	}
}

func TestErrorKindString(t *testing.T) {
	tests := []struct {
		kind ErrorKind
		want string
	}{
		{KindUnknown, "unknown"}, {KindTransient, "transient"}, {KindRateLimited, "rate_limited"},
		{KindDataUnavailable, "data_unavailable"}, {KindMethodUnsupported, "method_unsupported"},
		{KindInvalidRequest, "invalid_request"}, {KindExecutionError, "execution_error"},
		{KindRangeExceeded, "range_exceeded"}, {KindAuthError, "auth_error"}, {KindCanceled, "canceled"},
		{ErrorKind(200), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.kind.String(); got != tt.want {
			t.Errorf("ErrorKind(%d).String() = %q, want %q", tt.kind, got, tt.want)
		}
	}
}

func TestChainClassifiersAsksInOrderAndSkipsNil(t *testing.T) {
	var calls []string
	marker := func(name string, ok bool) ErrorClassifier {
		return ErrorClassifierFunc(func(ClassifyContext, error) (ErrorClassification, bool) {
			calls = append(calls, name)
			return ErrorClassification{Kind: KindTransient}, ok
		})
	}
	chain := ChainClassifiers(nil, marker("first", false), nil, marker("second", true), marker("third", true))
	if _, ok := chain.Classify(ClassifyContext{}, errors.New("x")); !ok {
		t.Fatal("the chain must report the recognizing classifier")
	}
	if len(calls) != 2 || calls[0] != "first" || calls[1] != "second" {
		t.Fatalf("calls = %v, want first then second with nil skipped", calls)
	}
	if _, ok := ChainClassifiers(nil, nil).Classify(ClassifyContext{}, errors.New("x")); ok {
		t.Fatal("a chain without classifiers must recognize nothing")
	}
}

func TestReduceClassificationsPicksWorstOutcomeAndLongestRetryAfter(t *testing.T) {
	classes := []ErrorClassification{
		DefaultClassification(KindInvalidRequest), // success
		{Kind: KindTransient, Outcome: selector.OutcomeNodeError, Retryable: true},
		DefaultClassification(KindMethodUnsupported), // unsupported
		DefaultClassification(KindDataUnavailable),   // data unavailable
	}
	got := reduceClassifications(classes)
	if got.Outcome != selector.OutcomeNodeError || got.Kind != KindTransient {
		t.Fatalf("reduced = %+v, want node error to win over unsupported, data unavailable and success", got)
	}

	classes = append(classes, ErrorClassification{Kind: KindRateLimited, Outcome: selector.OutcomeRateLimited, Retryable: true, RetryAfter: 2 * time.Second},
		ErrorClassification{Kind: KindCanceled, Outcome: selector.OutcomeCanceled})
	got = reduceClassifications(classes)
	if got.Outcome != selector.OutcomeRateLimited || got.Kind != KindRateLimited {
		t.Fatalf("reduced = %+v, want rate limited to win over everything", got)
	}
	// 并列时取先出现的，RetryAfter 取其中最大的非零值。
	ties := []ErrorClassification{
		{Kind: KindRateLimited, Outcome: selector.OutcomeRateLimited, RetryAfter: time.Second},
		{Kind: KindRateLimited, Outcome: selector.OutcomeRateLimited, RetryAfter: 5 * time.Second},
	}
	if got := reduceClassifications(ties); got.RetryAfter != 5*time.Second {
		t.Fatalf("reduced ties = %+v, want the longest retry-after", got)
	}
	if got := reduceClassifications(nil); got.Outcome != selector.OutcomeSuccess {
		t.Fatalf("reduced empty = %+v, want success", got)
	}
}

func TestClassifiedErrorKeepsChainAndDrivesIsRetryable(t *testing.T) {
	inner := &HTTPError{StatusCode: http.StatusBadGateway}
	if NewClassifiedError(nil, DefaultClassification(KindTransient)) != nil {
		t.Fatal("NewClassifiedError(nil, ...) must return nil")
	}
	classified := NewClassifiedError(fmt.Errorf("call: %w", inner), DefaultClassification(KindTransient))
	if classified.Error() != "call: "+inner.Error() {
		t.Fatalf("Error() = %q, want the original text unchanged", classified.Error())
	}
	var httpErr *HTTPError
	if !errors.As(error(classified), &httpErr) || !IsRetryable(classified) {
		t.Fatalf("classified error must keep the chain reachable and be retryable: %v", classified)
	}
	if got, ok := ClassificationOf(fmt.Errorf("outer: %w", classified)); !ok || got.Kind != KindTransient {
		t.Fatalf("ClassificationOf through wrapping = (%+v, %t)", got, ok)
	}
	for _, err := range []error{nil, errors.New("plain"), selector.ErrPinnedNodeUnavailable} {
		if IsRetryable(err) {
			t.Errorf("IsRetryable(%v) = true, want false for unclassified errors", err)
		}
	}
	deterministic := NewClassifiedError(errors.New("reverted"), DefaultClassification(KindExecutionError))
	if IsRetryable(deterministic) || !classificationOf(t, deterministic).Passthrough {
		t.Fatal("execution errors must not be retryable and must be passed through")
	}
}
