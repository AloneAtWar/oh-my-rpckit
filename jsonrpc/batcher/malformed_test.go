package batcher

import (
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// errBoom 是模拟的底层传输错误。
var errBoom = errors.New("dial failed")

// 一个请求在一个批应答里应有的结局。
const (
	endFine      = ""          // 成功拿到自己的应答
	endInvalid   = "invalid"   // 包装 jsonrpc.ErrInvalidBatchResponse 的批次级错误
	endNoResult  = "noresult"  // 包装 jsonrpc.ErrNoResult 的错误
	endTransport = "transport" // 底层传输错误本身
	endRPC       = "rpc"       // 服务端对整批给出的错误对象
	endStatus    = "status"    // 非 2xx 的只读应答
	endNil       = "nilresp"   // 底层在没有错误时返回了 nil 应答
)

// reply 构造总是返回同一份结果的 respond 函数。
func reply(resp *jsonrpc.NodeResponse, err error) func(int, *recorded) (*jsonrpc.NodeResponse, error) {
	return func(int, *recorded) (*jsonrpc.NodeResponse, error) { return resp, err }
}

// body 构造总是返回这份 2xx 应答体的 respond 函数。
func body(text string) func(int, *recorded) (*jsonrpc.NodeResponse, error) {
	return reply(okResponse(text), nil)
}

// allOf 把同一种结局重复 n 次。
func allOf(want string, n int) []string {
	wants := make([]string, n)
	for i := range wants {
		wants[i] = want
	}
	return wants
}

// endedAs 报告 oc 是否以 want 描述的结局结束。
func endedAs(want string, oc outcome) bool {
	switch want {
	case endFine:
		return oc.err == nil && oc.resp != nil && oc.resp.StatusCode == http.StatusOK
	case endInvalid:
		return errors.Is(oc.err, jsonrpc.ErrInvalidBatchResponse)
	case endNoResult:
		return errors.Is(oc.err, jsonrpc.ErrNoResult) && !errors.Is(oc.err, jsonrpc.ErrInvalidBatchResponse)
	case endTransport:
		return errors.Is(oc.err, errBoom)
	case endRPC:
		var rpcErr *jsonrpc.RPCError
		return errors.As(oc.err, &rpcErr) && rpcErr.Code == -32600
	case endStatus:
		return oc.err == nil && oc.resp != nil && oc.resp.StatusCode == http.StatusServiceUnavailable
	case endNil:
		return oc.err != nil && oc.resp == nil
	default:
		return false
	}
}

func TestMalformedBatchResponses(t *testing.T) {
	tests := []struct {
		name    string
		respond func(int, *recorded) (*jsonrpc.NodeResponse, error)
		want    []string
	}{
		{"empty array", body(`[]`), allOf(endInvalid, 3)},
		{"non-object element", body(`[{"id":1,"result":"a"},"b"]`), allOf(endInvalid, 3)},
		{"unknown id", body(`[{"id":1,"result":"a"},{"id":2,"result":"b"},{"id":99,"result":"c"}]`), allOf(endInvalid, 3)},
		{"zero id", body(`[{"id":0,"result":"a"},{"id":2,"result":"b"},{"id":3,"result":"c"}]`), allOf(endInvalid, 3)},
		{"duplicate id", body(`[{"id":1,"result":"a"},{"id":1,"result":"b"},{"id":3,"result":"c"}]`), allOf(endInvalid, 3)},
		{"missing id", body(`[{"id":1,"result":"a"},{"result":"b"},{"id":3,"result":"c"}]`), allOf(endInvalid, 3)},
		{"null id", body(`[{"id":null,"result":"a"},{"id":2,"result":"b"},{"id":3,"result":"c"}]`), allOf(endInvalid, 3)},
		{"fractional id", body(`[{"id":1.5,"result":"a"},{"id":2,"result":"b"},{"id":3,"result":"c"}]`), allOf(endInvalid, 3)},
		{"malformed JSON", body(`[{"id":1,"result":"a"},`), allOf(endInvalid, 3)},
		{"scalar body", body(`42`), allOf(endInvalid, 3)},
		{"string body", body(`"ok"`), allOf(endInvalid, 3)},
		{"null body", body(`null`), allOf(endInvalid, 3)},
		{"empty body", body(``), allOf(endInvalid, 3)},
		{"missing response", body(`[{"id":3,"result":"c"},{"id":1,"result":"a"}]`), []string{endFine, endNoResult, endFine}},
		{"single object with an error", body(`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}`), allOf(endRPC, 3)},
		{"single object without an error", body(`{"jsonrpc":"2.0","id":1,"result":"a"}`), allOf(endInvalid, 3)},
		{"single object with a null error", body(`{"jsonrpc":"2.0","id":1,"error":null}`), allOf(endInvalid, 3)},
		{"single object with a non-object error", body(`{"error":"boom"}`), allOf(endInvalid, 3)},
		{"transport error", reply(nil, errBoom), allOf(endTransport, 3)},
		{"nil response without an error", reply(nil, nil), allOf(endNil, 3)},
		{"non-2xx response", reply(&jsonrpc.NodeResponse{StatusCode: http.StatusServiceUnavailable, Body: []byte("busy")}, nil), allOf(endStatus, 3)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]", "c|[3]"})
			rec := &recorder{respond: tt.respond}
			transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(3), WithMaxWait(time.Hour))

			results := sendInOrder(t, transport, reqs...)()
			if calls := rec.snapshot(); len(calls) != 1 {
				t.Fatalf("the underlying transport got %d sends, want one batch", len(calls))
			}
			for i := range reqs {
				if !endedAs(tt.want[i], results[i]) {
					t.Errorf("request %d ended with (%+v, %v), want %q", i, results[i].resp, results[i].err, tt.want[i])
				}
			}
			if tt.want[0] == endTransport && (results[0].err != results[1].err || results[1].err != results[2].err) {
				t.Error("a transport failure must reach every request as the same error value")
			}
			if tt.want[0] == endStatus && (results[0].resp != results[1].resp || results[1].resp != results[2].resp) {
				t.Error("a non-2xx response must reach every request as the same read-only response")
			}
			// 只要批里有多条请求，无论成败都共享罚分闸门：这一次物理往返的故障只记一次。
			if tt.want[0] != endFine {
				assertSharedGate(t, reqs)
			}
		})
	}
}

func TestPenaltyGateChargesEachKindOncePerBatch(t *testing.T) {
	steps := []struct {
		outcome selector.Outcome
		want    selector.Outcome
	}{
		{selector.OutcomeCanceled, selector.OutcomeCanceled},
		{selector.OutcomeNodeError, selector.OutcomeNodeError},
		{selector.OutcomeRateLimited, selector.OutcomeRateLimited},
		{selector.OutcomeNodeError, selector.OutcomeCanceled},
		{selector.OutcomeRateLimited, selector.OutcomeCanceled},
		{selector.OutcomeNodeError, selector.OutcomeCanceled},
		{selector.OutcomeSuccess, selector.OutcomeSuccess},
		{selector.OutcomeCanceled, selector.OutcomeCanceled},
		{selector.OutcomeDataUnavailable, selector.OutcomeDataUnavailable},
		{selector.OutcomeUnsupported, selector.OutcomeUnsupported},
	}
	// 同一个闸门上依次回灌：每种故障恰好放行一次，重复的改记为取消，其余结论原样放行。
	var shared batchPenaltyGate
	for i, step := range steps {
		if got := shared.filter(step.outcome); got != step.want {
			t.Errorf("step %d: filter(%s) = %s, want %s", i, step.outcome, got, step.want)
		}
	}
	// 50 个调用方并发回灌同一个闸门：放行次数不受并发度影响，恰好一次。
	var gate batchPenaltyGate
	const callers = 50
	results := make([]selector.Outcome, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = gate.filter(selector.OutcomeNodeError)
		}()
	}
	wg.Wait()
	passed := 0
	for _, outcome := range results {
		if outcome == selector.OutcomeNodeError {
			passed++
		} else if outcome != selector.OutcomeCanceled {
			t.Fatalf("unexpected outcome %s", outcome)
		}
	}
	if passed != 1 {
		t.Fatalf("%d of %d callers were charged for one physical failure, want exactly 1", passed, callers)
	}
}
