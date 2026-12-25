package jsonrpc

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// 以下测试覆盖 InspectResult.Outcome：ResultInspector 只覆写回灌给 Balancer 的结论，不把应答改判为错误。
// 单次调用与批次调用行为自洽——应答原样交给调用方（RawResponse 不变、err == nil，外层 Failover 不重试），
// 只有 DoneInfo.Outcome 变了。

// outcomeInspector 把 result 为 null 的应答记为给定的 Outcome 覆写（不报错），其余应答原样放行。它像
// 真实的检视器一样在覆写时也附加属性与回复元数据，用来验证回灌信息不因覆写而丢失。
func outcomeInspector(outcome selector.Outcome) ResultInspector {
	return ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
		if resp.IsNull() {
			return InspectResult{Attrs: c.Attrs.Merge(watermarkKey.Value(1)), ReplyMD: replyMetadata, Outcome: outcome}
		}
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
	})
}

// 只覆写结论：调用方拿到的仍是那个合法的 null 应答（不报错、响应无损），回灌的是检视器给的 Outcome，
// 它附加的 Attrs 与 ReplyMD 照常带进 DoneInfo。
func TestResultInspectorOutcomeOverrideKeepsTheResponseAndOnlyChangesTheOutcome(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome selector.Outcome
		want    selector.Outcome
	}{
		{name: "auto keeps the default success", outcome: selector.OutcomeAuto, want: selector.OutcomeSuccess},
		{name: "explicit success", outcome: selector.OutcomeSuccess, want: selector.OutcomeSuccess},
		{name: "canceled", outcome: selector.OutcomeCanceled, want: selector.OutcomeCanceled},
		{name: "node error", outcome: selector.OutcomeNodeError, want: selector.OutcomeNodeError},
		{name: "rate limited", outcome: selector.OutcomeRateLimited, want: selector.OutcomeRateLimited},
		{name: "data unavailable", outcome: selector.OutcomeDataUnavailable, want: selector.OutcomeDataUnavailable},
		{name: "unsupported", outcome: selector.OutcomeUnsupported, want: selector.OutcomeUnsupported},
		{name: "observed", outcome: selector.OutcomeObserved, want: selector.OutcomeObserved},
		// 越界取值不是 selector.Outcome 的合法结论：忽略它，不 panic，也不把它回灌给 Balancer。
		{name: "an out-of-range outcome is ignored", outcome: selector.Outcome(200), want: selector.OutcomeSuccess},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node, _ := staticNode(t, "n1", `null`)
			sel, rec := newRecordingSelector(t, node)
			client := mustSelectorClient(t, sel, WithResultInspector(outcomeInspector(tc.outcome)))

			resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
			if err != nil {
				t.Fatalf("CallRaw error = %v, want an outcome override to leave the call successful", err)
			}
			if string(resp.Result) != `null` || !resp.HasResult || !resp.IsNull() || resp.Error != nil {
				t.Fatalf("CallRaw = %+v, want the null response untouched by the override", resp)
			}
			dones := rec.doneList()
			if len(dones) != 1 {
				t.Fatalf("got %d done calls, want exactly one", len(dones))
			}
			info := dones[0]
			if info.Outcome != tc.want || info.Err != nil || info.RetryAfter != 0 {
				t.Fatalf("done = %+v, want outcome %s with no error and no retry-after", info, tc.want)
			}
			if height, ok := selector.GetAttr(info.Attrs, watermarkKey); !ok || height != 1 {
				t.Errorf("Attrs watermark = (%d, %t), want the inspector's attribute (1, true)", height, ok)
			}
			if info.ReplyMD == nil || info.ReplyMD.Get("served-by") != "fixture" {
				t.Errorf("ReplyMD = %v, want the inspector's metadata", info.ReplyMD)
			}
		})
	}
}

// Err 与 Outcome 同时给出时以 Err 为准：应答被改判为错误，Outcome 被忽略，回灌的是 Err 的分类。
func TestResultInspectorErrWinsOverTheOutcomeOverride(t *testing.T) {
	node, _ := staticNode(t, "n1", `null`)
	sel, rec := newRecordingSelector(t, node)
	client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
		if !resp.IsNull() {
			return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
		}
		return InspectResult{
			Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.OutcomeCanceled,
			Err: NewClassifiedError(errors.New("block not available yet"), DefaultClassification(KindDataUnavailable)),
		}
	})))

	resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	if err == nil || !isEmptyResponse(resp) {
		t.Fatalf("CallRaw = (%+v, %v), want the rejection with no response", resp, err)
	}
	if got := classificationOf(t, err); got.Kind != KindDataUnavailable || got.Outcome != selector.OutcomeDataUnavailable {
		t.Fatalf("classification = %+v, want the error's verdict", got)
	}
	if dones := rec.doneList(); len(dones) != 1 || dones[0].Outcome != selector.OutcomeDataUnavailable || dones[0].Err == nil {
		t.Fatalf("dones = %+v, want the error's outcome, not the overridden one", dones)
	}
}

// 只覆写结论不是错误：挂了按 IsRetryable 重试的 Failover 也不会换节点，调用方直接拿到 null 应答，
// 健康节点一次都不被请求。
func TestResultInspectorOutcomeOverrideDoesNotTriggerFailover(t *testing.T) {
	lagging, hitsLagging := staticNode(t, "n1", `null`)
	healthy, hitsHealthy := staticNode(t, "n2", `20`)
	sel, rec := newRecordingSelector(t, lagging, healthy)
	client := mustSelectorClient(t, sel,
		WithResultInspector(outcomeInspector(selector.OutcomeDataUnavailable)),
		WithMiddlewares(retryingFailover()),
	)

	resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	if err != nil || !resp.IsNull() {
		t.Fatalf("CallRaw = (%+v, %v), want the lagging node's null answer returned as is", resp, err)
	}
	if hitsLagging.Load() != 1 || hitsHealthy.Load() != 0 {
		t.Fatalf("hits = n1:%d n2:%d, want a single attempt: an outcome override is not a failure to retry",
			hitsLagging.Load(), hitsHealthy.Load())
	}
	if dones := rec.doneList(); len(dones) != 1 || dones[0].Outcome != selector.OutcomeDataUnavailable || dones[0].Err != nil {
		t.Fatalf("dones = %+v, want one data-unavailable report without an error", dones)
	}
}

// outcomeOverrideFor 是 scriptedInspector 对各 method 的裁决：
//
//	null      result 为 null，只覆写为 OutcomeDataUnavailable（并附加属性与回复元数据）
//	observed  result 为 7，只覆写为 OutcomeObserved
//	cancelled result 为 7，只覆写为 OutcomeCanceled
//	nodeerror result 为 7，只覆写为 OutcomeNodeError
//	invalid   result 为 7，只覆写为越界的 Outcome 取值
//	auto      result 为 7，只覆写为 OutcomeAuto（等于没有覆写）
//	limited   改判为带 RetryAfter 的限流错误
//	err:<n>   服务端直接回错误码为 n 的错误对象（不经检视器）
//	其余      result 为 7，原样放行
func outcomeOverrideFor(c InspectContext, resp RawResponse) InspectResult {
	keep := InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
	switch {
	case resp.IsNull():
		return InspectResult{Attrs: c.Attrs.Merge(watermarkKey.Value(1)), ReplyMD: replyMetadata, Outcome: selector.OutcomeDataUnavailable}
	case c.Method == "observed":
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.OutcomeObserved}
	case c.Method == "cancelled":
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.OutcomeCanceled}
	case c.Method == "nodeerror":
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.OutcomeNodeError}
	case c.Method == "invalid":
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.Outcome(200)}
	case c.Method == "auto":
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.OutcomeAuto}
	case c.Method == "limited":
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Err: NewClassifiedError(
			errors.New("limited by the inspector"),
			ErrorClassification{Kind: KindRateLimited, Outcome: selector.OutcomeRateLimited, Retryable: true, RetryAfter: 3 * time.Second},
		)}
	}
	return keep
}

// outcomeBatchServer 启动按 outcomeOverrideFor 的脚本应答的节点：null 项回 null，err:<n> 项回错误对象，
// 其余回 7；批次按逆序应答。
func outcomeBatchServer(t *testing.T) selector.Node {
	t.Helper()
	return newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for i := len(requests) - 1; i >= 0; i-- {
			response := map[string]any{"jsonrpc": "2.0", "id": requests[i].ID}
			switch {
			case requests[i].Method == "null":
				response["result"] = json.RawMessage(`null`)
			case strings.HasPrefix(requests[i].Method, "err:"):
				code, _ := strconv.Atoi(strings.TrimPrefix(requests[i].Method, "err:"))
				response["error"] = map[string]any{"code": code, "message": "fixture"}
			default:
				response["result"] = 7
			}
			responses = append(responses, response)
		}
		writeJSON(w, http.StatusOK, responses)
	})
}

// 批次与单次调用同一口径：只覆写结论的响应项原样保留（不变成错误项、不报错），覆写与各项错误、彼此之间
// 按 outcomeRank 的优先级归并成一个回灌结论；整批没有任何错误项时 DoneInfo.Err 为 nil。
func TestResultInspectorOutcomeOverridesAreReducedAcrossBatchItems(t *testing.T) {
	tests := []struct {
		name           string
		methods        []string
		want           selector.Outcome
		wantErr        bool
		wantRetryAfter time.Duration
	}{
		{"all ok", []string{"ok", "ok"}, selector.OutcomeSuccess, false, 0},
		{"observed beats success", []string{"ok", "observed"}, selector.OutcomeObserved, false, 0},
		{"observed beats passthrough errors", []string{"observed", "err:-32602"}, selector.OutcomeObserved, true, 0},
		{"canceled beats observed", []string{"observed", "cancelled"}, selector.OutcomeCanceled, false, 0},
		{"data unavailable beats observed", []string{"observed", "null"}, selector.OutcomeDataUnavailable, false, 0},
		{"a null item makes the batch data unavailable", []string{"ok", "null"}, selector.OutcomeDataUnavailable, false, 0},
		{"a null-filled batch is data unavailable without an error", []string{"null", "null"}, selector.OutcomeDataUnavailable, false, 0},
		{"an auto override changes nothing", []string{"auto", "ok"}, selector.OutcomeSuccess, false, 0},
		{"data unavailable beats canceled", []string{"cancelled", "null"}, selector.OutcomeDataUnavailable, false, 0},
		{"a node error override beats data unavailable", []string{"null", "nodeerror"}, selector.OutcomeNodeError, false, 0},
		{"an out-of-range override alone is ignored", []string{"ok", "invalid"}, selector.OutcomeSuccess, false, 0},
		{"a valid override still counts next to an out-of-range one", []string{"invalid", "null"}, selector.OutcomeDataUnavailable, false, 0},
		{"data unavailable beats passthrough errors", []string{"null", "err:-32602"}, selector.OutcomeDataUnavailable, true, 0},
		{"method unsupported beats data unavailable", []string{"null", "err:-32601"}, selector.OutcomeUnsupported, true, 0},
		{"node error beats data unavailable", []string{"null", "err:-32603"}, selector.OutcomeNodeError, true, 0},
		{"a server rate limit beats everything", []string{"null", "err:-32005"}, selector.OutcomeRateLimited, true, 0},
		{"a rate limit with RetryAfter keeps its RetryAfter", []string{"null", "limited"}, selector.OutcomeRateLimited, true, 3 * time.Second},
		{"a node error override beats an unsupported error item", []string{"nodeerror", "err:-32601"}, selector.OutcomeNodeError, true, 0},
		{"canceled beats passthrough errors only", []string{"cancelled", "err:-32602"}, selector.OutcomeCanceled, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sel, rec := newRecordingSelector(t, outcomeBatchServer(t))
			client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(outcomeOverrideFor)))

			responses, err := client.BatchRaw(t.Context(), rawRequests(tt.methods))
			if err != nil {
				t.Fatalf("BatchRaw must not turn per-item problems into a batch-level error: %v", err)
			}
			if dones := rec.doneList(); len(dones) != 1 {
				t.Fatalf("got %d done calls, want exactly one for the whole batch", len(dones))
			} else if info := dones[0]; info.Outcome != tt.want || (info.Err != nil) != tt.wantErr || info.RetryAfter != tt.wantRetryAfter {
				t.Fatalf("done = %+v, want outcome %s err==nil:%t retry-after %s", info, tt.want, !tt.wantErr, tt.wantRetryAfter)
			}
			assertBatchItems(t, client, tt.methods, responses)
		})
	}
}

// assertBatchItems 断言只覆写结论的项与成功项原样保留、错误项带着自己的错误；随后用 Batch 再跑一遍，
// 覆写项的 BatchElem 同样没有错误。
func assertBatchItems(t *testing.T, client *HTTPClient, methods []string, responses []RawResponse) {
	t.Helper()
	for i, method := range methods {
		switch {
		case strings.HasPrefix(method, "err:") || method == "limited":
			if responses[i].Error == nil {
				t.Fatalf("item %d (%s) = %+v, want its error kept in the item", i, method, responses[i])
			}
		case method == "null":
			if !responses[i].IsNull() || responses[i].Error != nil {
				t.Fatalf("item %d (%s) = %+v, want the null result kept intact by the override", i, method, responses[i])
			}
		default:
			if string(responses[i].Result) != `7` || responses[i].Error != nil {
				t.Fatalf("item %d (%s) = %+v, want the result kept intact by the override", i, method, responses[i])
			}
		}
	}

	elems := make([]BatchElem, len(methods))
	for i, method := range methods {
		elems[i] = BatchElem{Method: method, Result: new(any)}
	}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	for i, method := range methods {
		wantErr := strings.HasPrefix(method, "err:") || method == "limited"
		if (elems[i].Error != nil) != wantErr {
			t.Fatalf("elem %d (%s) error = %v, want error==%t", i, method, elems[i].Error, wantErr)
		}
		if !wantErr {
			// 覆写项照常解码：null 解码成 nil，其余解码成 7。
			if method == "null" && *(elems[i].Result.(*any)) != nil {
				t.Fatalf("elem %d (%s) result = %v, want the decoded null", i, method, *(elems[i].Result.(*any)))
			}
		}
	}
}

// rawRequests 把 method 名变成一批原始请求。
func rawRequests(methods []string) []RawRequest {
	requests := make([]RawRequest, len(methods))
	for i, method := range methods {
		requests[i] = RawRequest{Method: method}
	}
	return requests
}

// 覆写项附加的 Attrs 与 ReplyMD 与其他项的一起折叠进同一次回灌，不因覆写而丢失。
func TestResultInspectorOutcomeOverrideFoldsAttrsAndReplyMD(t *testing.T) {
	sel, rec := newRecordingSelector(t, outcomeBatchServer(t))
	client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
		verdict := outcomeOverrideFor(c, resp)
		if c.Method == "ok" {
			return InspectResult{Attrs: c.Attrs.Merge(secondaryKey.Value("set"))}
		}
		return verdict
	})))

	if _, err := client.BatchRaw(t.Context(), rawRequests([]string{"ok", "null", "ok"})); err != nil {
		t.Fatalf("BatchRaw: %v", err)
	}
	dones := rec.doneList()
	if len(dones) != 1 || dones[0].Outcome != selector.OutcomeDataUnavailable || dones[0].Err != nil {
		t.Fatalf("dones = %+v, want one data-unavailable report without an error", dones)
	}
	info := dones[0]
	if height, ok := selector.GetAttr(info.Attrs, watermarkKey); !ok || height != 1 {
		t.Errorf("Attrs watermark = (%d, %t), want (1, true) from the override item", height, ok)
	}
	if value, ok := selector.GetAttr(info.Attrs, secondaryKey); !ok || value != "set" {
		t.Errorf("Attrs secondary = (%q, %t), want the neighbours' attribute folded in", value, ok)
	}
	if info.ReplyMD == nil || info.ReplyMD.Get("served-by") != "fixture" {
		t.Errorf("ReplyMD = %v, want the override item's metadata", info.ReplyMD)
	}
}

// 归并出的结论（含覆写）仍交给 OutcomeFilter：过滤器看到的是归并后的结论，改写为 OutcomeCanceled 时连同
// RetryAfter 一并清零；调用方拿到的应答与 BatchElem 的分类不受过滤器影响。单次与批次一致。
func TestResultInspectorOutcomeOverrideFeedsTheOutcomeFilter(t *testing.T) {
	t.Run("single call", func(t *testing.T) {
		node, _ := staticNode(t, "n1", `null`)
		sel, rec := newRecordingSelector(t, node)
		var calls atomic.Int32
		client := mustSelectorClient(t, sel,
			WithResultInspector(outcomeInspector(selector.OutcomeDataUnavailable)),
			WithTransportWrapper(filteringWrapper(rewrite(selector.OutcomeDataUnavailable, selector.OutcomeCanceled, &calls))),
		)

		resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
		if err != nil || !resp.IsNull() {
			t.Fatalf("CallRaw = (%+v, %v), want the null answer kept", resp, err)
		}
		if dones := rec.doneList(); len(dones) != 1 || dones[0].Outcome != selector.OutcomeCanceled || dones[0].Err != nil {
			t.Fatalf("dones = %+v, want the overridden outcome rewritten to canceled", dones)
		}
		if calls.Load() != 1 {
			t.Fatalf("the filter was called %d times, want exactly once", calls.Load())
		}
	})

	t.Run("batch", func(t *testing.T) {
		sel, rec := newRecordingSelector(t, outcomeBatchServer(t))
		var calls atomic.Int32
		client := mustSelectorClient(t, sel,
			WithResultInspector(ResultInspectorFunc(outcomeOverrideFor)),
			WithTransportWrapper(filteringWrapper(rewrite(selector.OutcomeRateLimited, selector.OutcomeCanceled, &calls))),
		)

		elems := []BatchElem{{Method: "null"}, {Method: "limited"}}
		if err := client.Batch(t.Context(), elems); err != nil {
			t.Fatalf("Batch: %v", err)
		}
		if dones := rec.doneList(); len(dones) != 1 {
			t.Fatalf("got %d done calls, want exactly one", len(dones))
		} else if info := dones[0]; info.Outcome != selector.OutcomeCanceled || info.RetryAfter != 0 || info.Err == nil {
			t.Fatalf("done = %+v, want the reduced rate limit rewritten to canceled with RetryAfter cleared", info)
		}
		if calls.Load() != 1 {
			t.Fatalf("the filter was called %d times, want exactly once for the whole batch", calls.Load())
		}
		// 调用方那一侧不受影响：覆写项照旧成功，限流项仍是带 RetryAfter 的限流。
		if elems[0].Error != nil {
			t.Fatalf("the override element = %v, want no error", elems[0].Error)
		}
		if got := classificationOf(t, elems[1].Error); got.Kind != KindRateLimited || got.RetryAfter != 3*time.Second {
			t.Fatalf("the limited element's classification = %+v, want the inspector's rate limit with its RetryAfter", got)
		}
	})
}

// outcomeRankOf 对任何取值都不越界：未登记的取值按最低优先级处理，归并时既不 panic 也不赢过合法结论。
func TestOutcomeRankOfGuardsAgainstOutOfRangeValues(t *testing.T) {
	if got := outcomeRankOf(selector.OutcomeRateLimited); got != outcomeRank[selector.OutcomeRateLimited] || got == 0 {
		t.Fatalf("outcomeRankOf(OutcomeRateLimited) = %d, want the top rank %d", got, outcomeRank[selector.OutcomeRateLimited])
	}
	if got := outcomeRankOf(selector.OutcomeUnsupported); got != outcomeRank[selector.OutcomeUnsupported] || got == 0 {
		t.Fatalf("outcomeRankOf(OutcomeUnsupported) = %d, want its rank %d", got, outcomeRank[selector.OutcomeUnsupported])
	}
	if got := outcomeRankOf(selector.OutcomeObserved); got != outcomeRank[selector.OutcomeObserved] || got == 0 || got >= outcomeRankOf(selector.OutcomeCanceled) {
		t.Fatalf("outcomeRankOf(OutcomeObserved) = %d, want between Success(0) and Canceled(%d)", got, outcomeRankOf(selector.OutcomeCanceled))
	}
	for _, outcome := range []selector.Outcome{selector.OutcomeAuto, selector.Outcome(8), selector.Outcome(42), selector.Outcome(255)} {
		if got := outcomeRankOf(outcome); got != 0 {
			t.Fatalf("outcomeRankOf(%d) = %d, want 0 for a value outside the table", outcome, got)
		}
	}
	// 归并时越界的覆写与分类结论都不会让索引 panic，也不会赢过合法结论。
	if got := reduceOutcomes(selector.OutcomeSuccess, []selector.Outcome{selector.Outcome(255), selector.Outcome(8)}); got != selector.OutcomeSuccess {
		t.Fatalf("reduceOutcomes with out-of-range overrides = %s, want the base success kept", got)
	}
	if got := reduceOutcomes(selector.OutcomeSuccess, []selector.Outcome{selector.OutcomeAuto, selector.OutcomeDataUnavailable}); got != selector.OutcomeDataUnavailable {
		t.Fatalf("reduceOutcomes = %s, want the valid override to win", got)
	}
	if got := reduceClassifications([]ErrorClassification{
		{Outcome: selector.Outcome(255)}, {Outcome: selector.OutcomeSuccess},
	}).Outcome; got != selector.Outcome(255) {
		t.Fatalf("reduceClassifications with an out-of-range outcome = %s, want no panic and the first one kept on a tie", got)
	}
}
