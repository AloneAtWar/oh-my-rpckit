package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/middleware"
)

// 测试用的属性键与回复元数据。AttrKey 须定义为包级变量，这里模拟真实使用方式。
var (
	watermarkKey  = selector.NewAttrKey[uint64]("jsonrpc.test.watermark")
	secondaryKey  = selector.NewAttrKey[string]("jsonrpc.test.secondary")
	replyMetadata = headerReplyMD{"served-by": "fixture"}
)

// headerReplyMD 用 map 实现 selector.ReplyMD。
type headerReplyMD map[string]string

// Get 返回键对应的值。
func (h headerReplyMD) Get(key string) string { return h[key] }

// lagInspector 把 result: null 改判为可重试的缺数据；其余应答在已累计的 Attrs 上 Merge 一个由
// method 决定的水位，并且只对第一个 method 给出回复元数据（为 nil 时表示保持不变）。
func lagInspector(c InspectContext, resp RawResponse) InspectResult {
	if resp.IsNull() {
		return InspectResult{
			Attrs: c.Attrs,
			Err:   NewClassifiedError(fmt.Errorf("%s: block not available yet", c.Method), DefaultClassification(KindDataUnavailable)),
		}
	}
	height, _ := strconv.ParseUint(string(resp.Result), 10, 64)
	if c.Method == "second" {
		return InspectResult{Attrs: c.Attrs.Merge(secondaryKey.Value("set"))}
	}
	return InspectResult{Attrs: c.Attrs.Merge(watermarkKey.Value(height)), ReplyMD: replyMetadata}
}

func TestResultInspectorIsOffByDefault(t *testing.T) {
	n1, _ := staticNode(t, "n1", `1`)
	sel, rec := newRecordingSelector(t, n1)
	if _, err := mustSelectorClient(t, sel).CallRaw(t.Context(), "m", nil); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	info := rec.doneList()[0]
	if info.Attrs.Len() != 0 || info.ReplyMD != nil || info.Outcome != selector.OutcomeSuccess {
		t.Fatalf("done = %+v, want no attributes and no reply metadata without an inspector", info)
	}
}

func TestResultInspectorEnrichesDoneInfoForSuccessfulResponses(t *testing.T) {
	n1, _ := staticNode(t, "n1", `16`)
	sel, rec := newRecordingSelector(t, n1)
	var seen InspectContext
	inspector := ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
		seen = c
		return lagInspector(c, resp)
	})
	client := mustSelectorClient(t, sel, WithResultInspector(inspector))

	resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	if err != nil || string(resp.Result) != `16` {
		t.Fatalf("CallRaw = (%+v, %v), want the response untouched by inspection", resp, err)
	}
	if seen.Method != "eth_getBlockByNumber" || seen.Node == nil || seen.Node.ID() != "n1" {
		t.Fatalf("inspector context = %+v, want the method and the serving node", seen)
	}
	info := rec.doneList()[0]
	height, ok := selector.GetAttr(info.Attrs, watermarkKey)
	if !ok || height != 16 {
		t.Errorf("DoneInfo.Attrs watermark = (%d, %t), want (16, true)", height, ok)
	}
	if info.ReplyMD == nil || info.ReplyMD.Get("served-by") != "fixture" {
		t.Errorf("DoneInfo.ReplyMD = %v, want the inspector's metadata", info.ReplyMD)
	}
	if info.Outcome != selector.OutcomeSuccess || info.Err != nil {
		t.Errorf("done = %+v, want a clean success", info)
	}
}

func TestResultInspectorTurnsNullIntoDataUnavailableAndFailoverMovesOn(t *testing.T) {
	lagging, _ := staticNode(t, "n1", `null`)
	healthy, hitsHealthy := staticNode(t, "n2", `20`)
	sel, rec := newRecordingSelector(t, lagging, healthy)
	noSleep := func(context.Context, time.Duration) error { return nil }
	client := mustSelectorClient(t, sel,
		WithResultInspector(ResultInspectorFunc(lagInspector)),
		WithMiddlewares(middleware.Failover(
			middleware.WithMaxAttempts(3),
			middleware.WithShouldRetry(IsRetryable),
			middleware.WithFailoverSleep(noSleep),
		)),
	)

	resp, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	if err != nil || string(resp.Result) != `20` {
		t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result after failing over", resp, err)
	}
	if hitsHealthy.Load() != 1 {
		t.Fatalf("the healthy node was hit %d times, want 1", hitsHealthy.Load())
	}
	dones := rec.doneList()
	if len(dones) != 2 {
		t.Fatalf("got %d done calls, want one per node attempt", len(dones))
	}
	// 滞后节点：节点健康但给不出数据，不按宕机重罚，外层换节点重试。
	if first := dones[0]; first.Outcome != selector.OutcomeDataUnavailable || first.Err == nil {
		t.Fatalf("lagging node done = %+v, want OutcomeDataUnavailable with the inspector's error", first)
	}
	if last := dones[1]; last.Outcome != selector.OutcomeSuccess || last.Err != nil {
		t.Fatalf("healthy node done = %+v, want success", last)
	}
	height, _ := selector.GetAttr(dones[1].Attrs, watermarkKey)
	if height != 20 {
		t.Errorf("healthy node watermark = %d, want 20", height)
	}

	// 没有外层 Failover 时，改判以带分类的错误返回：可重试，且不会被误判成节点故障以外的类别。
	_, err = mustSelectorClient(t, newSingle(t, lagging), WithResultInspector(ResultInspectorFunc(lagInspector))).
		CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	got := classificationOf(t, err)
	if got.Kind != KindDataUnavailable || !got.Retryable || got.Outcome != selector.OutcomeDataUnavailable {
		t.Fatalf("rejected null = %+v", got)
	}

	// 不装 inspector 时，result: null 就是一次成功应答。
	resp, err = mustSelectorClient(t, newSingle(t, lagging)).CallRaw(t.Context(), "eth_getBlockByNumber", nil)
	if err != nil || !resp.IsNull() {
		t.Fatalf("CallRaw = (%+v, %v), want null treated as success without an inspector", resp, err)
	}
}

// newSingle 构造只含一个节点的记录型选择器。
func newSingle(t *testing.T, node selector.Node) *selector.DefaultSelector {
	sel, _ := newRecordingSelector(t, node)
	return sel
}

func TestResultInspectorFoldsAcrossBatchItemsAndRejectsPerItem(t *testing.T) {
	node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for _, req := range requests {
			result := any(json.RawMessage(`7`))
			if req.Method == "lagging" {
				result = json.RawMessage(`null`)
			}
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
		}
		writeJSON(w, http.StatusOK, responses)
	})
	sel, rec := newRecordingSelector(t, node)
	client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(lagInspector)))

	responses, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "first"}, {Method: "lagging"}, {Method: "second"}})
	if err != nil {
		t.Fatalf("BatchRaw must not turn a per-item rejection into a batch-level error: %v", err)
	}
	if responses[0].Error != nil || responses[2].Error != nil {
		t.Fatalf("healthy items = %+v / %+v, want no errors", responses[0], responses[2])
	}
	var rejected *ClassifiedError
	if !errors.As(responses[1].Error, &rejected) || rejected.Classification.Kind != KindDataUnavailable {
		t.Fatalf("rejected item = %v, want an error carrying the data-unavailable classification", responses[1].Error)
	}
	if !IsRetryable(responses[1].Error) || !errors.Is(responses[1].Error, rejected) {
		t.Fatal("the rejected item must be retryable and keep the inspector's error in its chain")
	}

	info := rec.doneList()[0]
	if info.Outcome != selector.OutcomeDataUnavailable || info.Err == nil {
		t.Fatalf("done = %+v, want the rejected item to drive the reduced outcome", info)
	}
	// 折叠：各项的属性都累计进同一次回灌，第二项的 nil ReplyMD 没有清掉第一项给出的元数据。
	if height, ok := selector.GetAttr(info.Attrs, watermarkKey); !ok || height != 7 {
		t.Errorf("Attrs watermark = (%d, %t), want (7, true) from the first item", height, ok)
	}
	if value, ok := selector.GetAttr(info.Attrs, secondaryKey); !ok || value != "set" {
		t.Errorf("Attrs secondary = (%q, %t), want the third item's attribute folded in", value, ok)
	}
	if info.ReplyMD == nil || info.ReplyMD.Get("served-by") != "fixture" {
		t.Errorf("ReplyMD = %v, want the first item's metadata kept", info.ReplyMD)
	}

	// Batch 把改判写成该项的 BatchElem.Error，返回值仍然只有批次级错误。
	elems := []BatchElem{{Method: "first"}, {Method: "lagging"}, {Method: "second"}}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if elems[0].Error != nil || elems[2].Error != nil || !IsRetryable(elems[1].Error) {
		t.Fatalf("elem errors = %v / %v / %v, want only the lagging item failing with a retryable error", elems[0].Error, elems[1].Error, elems[2].Error)
	}
}

func TestResultInspectorOnlyRunsForSuccessfulResponses(t *testing.T) {
	tests := []struct {
		name    string
		respond func(w http.ResponseWriter, id string)
	}{
		{"json-rpc error object", func(w http.ResponseWriter, id string) { writeError(w, http.StatusOK, id, -32602, "invalid params", "") }},
		{"http error", func(w http.ResponseWriter, _ string) { w.WriteHeader(http.StatusBadGateway) }},
		{"missing result", func(w http.ResponseWriter, id string) {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + id + `}`))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
				requests := decodeRequest(r)
				if requests == nil {
					return
				}
				tt.respond(w, string(requests[0].ID))
			})
			sel, _ := newRecordingSelector(t, node)
			client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(func(InspectContext, RawResponse) InspectResult {
				t.Error("the inspector must not run for a response that is already an error")
				return InspectResult{}
			})))
			if _, err := client.CallRaw(t.Context(), "m", nil); err == nil {
				t.Fatal("CallRaw must fail")
			}
		})
	}
}

// 批次里既没有 result 也没有 error 的应答项不是成功应答：不交给 ResultInspector，回灌时按缺失结果
// 记账，而不是记成功。
func TestResultInspectorNeverSeesABatchItemWithoutResultOrError(t *testing.T) {
	node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for _, req := range requests {
			response := map[string]any{"jsonrpc": "2.0", "id": req.ID}
			if req.Method != "empty" {
				response["result"] = json.RawMessage(`7`)
			}
			responses = append(responses, response)
		}
		writeJSON(w, http.StatusOK, responses)
	})
	sel, rec := newRecordingSelector(t, node)
	var seen []string
	client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
		seen = append(seen, c.Method)
		return lagInspector(c, resp)
	})))

	responses, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "first"}, {Method: "empty"}})
	if err != nil {
		t.Fatalf("BatchRaw must keep a per-item problem off the return path: %v", err)
	}
	if responses[0].Error != nil || responses[1].Error == nil || !errors.Is(responses[1].Error, ErrNoResult) {
		t.Fatalf("item errors = %v / %v, want only the resultless item failing with ErrNoResult", responses[0].Error, responses[1].Error)
	}
	if len(seen) != 1 || seen[0] != "first" {
		t.Fatalf("the inspector saw %v, want only the item that actually carried a result", seen)
	}
	if dones := rec.doneList(); len(dones) != 1 || dones[0].Outcome != selector.OutcomeNodeError || dones[0].Err == nil {
		t.Fatalf("dones = %+v, want the missing result reported instead of a success", dones)
	}
}

// ResultInspector 在单次（CallRaw / Call）与批次（BatchRaw / Batch，含服务端乱序应答）路径上都能看到
// 每个请求规范化后的原始 Params（空参数为 []），可用于区分 "latest" 与历史高度等语义。
func TestResultInspectorSeesNormalizedParamsInSingleAndBatchCalls(t *testing.T) {
	type seenCall struct {
		method string
		params string
	}
	var seen []seenCall
	node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		if len(requests) == 1 {
			writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": requests[0].ID, "result": json.RawMessage(`"0x67"`)})
			return
		}
		// 故意逆序应答，验证 decodeBatch 仍把每项的原始 Params 对回到对应请求。
		responses := make([]map[string]any, 0, len(requests))
		for i := len(requests) - 1; i >= 0; i-- {
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": requests[i].ID, "result": json.RawMessage(`"0x67"`)})
		}
		writeJSON(w, http.StatusOK, responses)
	})
	sel, _ := newRecordingSelector(t, node)
	client := mustSelectorClient(t, sel, WithResultInspector(ResultInspectorFunc(func(c InspectContext, _ RawResponse) InspectResult {
		seen = append(seen, seenCall{method: c.Method, params: string(c.Params)})
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
	})))

	if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw(nil): %v", err)
	}
	if _, err := client.CallRaw(t.Context(), "eth_getBlockByNumber", json.RawMessage(` ["latest", false] `)); err != nil {
		t.Fatalf("CallRaw(raw): %v", err)
	}
	var out string
	if err := client.Call(t.Context(), "eth_getBlockByNumber", []any{"0x32", false}, &out); err != nil {
		t.Fatalf("Call: %v", err)
	}
	if _, err := client.BatchRaw(t.Context(), []RawRequest{
		{Method: "eth_blockNumber"},
		{Method: "eth_getBlockByNumber", Params: json.RawMessage(`["latest",false]`)},
		{Method: "eth_getBlockByNumber", Params: json.RawMessage(`["0x10",true]`)},
	}); err != nil {
		t.Fatalf("BatchRaw: %v", err)
	}
	elems := []BatchElem{
		{Method: "eth_getBlockByNumber", Params: []any{"finalized", false}, Result: new(string)},
		{Method: "eth_blockNumber", Result: new(string)},
	}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}

	want := []seenCall{
		{"eth_blockNumber", `[]`},
		{"eth_getBlockByNumber", `["latest", false]`},
		{"eth_getBlockByNumber", `["0x32",false]`},
		{"eth_blockNumber", `[]`},
		{"eth_getBlockByNumber", `["latest",false]`},
		{"eth_getBlockByNumber", `["0x10",true]`},
		{"eth_getBlockByNumber", `["finalized",false]`},
		{"eth_blockNumber", `[]`},
	}
	if len(seen) != len(want) {
		t.Fatalf("inspector saw %d calls (%+v), want %d (%+v)", len(seen), seen, len(want), want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Errorf("call %d = %+v, want %+v", i, seen[i], want[i])
		}
	}
}
