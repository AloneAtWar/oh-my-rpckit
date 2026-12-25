package batcher

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// mustSucceed 断言 results 全部成功并返回它们；否则终止测试。
func mustSucceed(t *testing.T, what string, results []outcome) []outcome {
	t.Helper()
	for i, oc := range results {
		if oc.err != nil {
			t.Fatalf("%s: request %d: %v", what, i, oc.err)
		}
	}
	return results
}

// assertEchoed 断言第 i 个结果带着它自己的回显 result，且应答里的 id 已经换回原始 ID。
func assertEchoed(t *testing.T, what string, reqs []*jsonrpc.NodeRequest, results []outcome) {
	t.Helper()
	for i, req := range reqs {
		if got := string(resultOf(t, results[i])); got != echoOf(req) {
			t.Errorf("%s: request %d got result %s, want %s", what, i, got, echoOf(req))
		}
		if id := responseID(t, results[i]); id != req.Requests[0].ID {
			t.Errorf("%s: response for request %d carries id %d, want the caller's id %d", what, i, id, req.Requests[0].ID)
		}
	}
}

// responseID 解析 oc 的应答体并返回其中的数值 id。
func responseID(t *testing.T, oc outcome) int64 {
	t.Helper()
	if oc.resp == nil {
		t.Fatalf("no response: %v", oc.err)
	}
	var fields struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(oc.resp.Body, &fields); err != nil {
		t.Fatalf("response %s is not a JSON object with a numeric id: %v", oc.resp.Body, err)
	}
	return fields.ID
}

func TestFlushesBySize(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	transport := newObserved(t, rec, hooks, WithMaxSize(3), WithMaxWait(time.Hour))
	node := testNode(t, "n")
	reqs := requestsOf(node, []string{"eth_blockNumber|[]", `eth_call|["0x1"]`, `eth_getBalance|["0xabc","latest"]`})

	// 第三条入队时凑满条数上限，立即刷出，不等定时器（定时器是一个小时）。
	results := mustSucceed(t, "flush by size", sendInOrder(t, transport, reqs...)())
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("the underlying transport got %d sends, want one batch", len(calls))
	}
	call := calls[0]
	// 线上是一个 JSON 数组：批内 ID 按入队顺序重新分配为 1..K，method、原始 params 与协议版本原样保留。
	if !slices.Equal(wireIDs(call), []string{"1", "2", "3"}) || call.Body[0] != '[' {
		t.Fatalf("batch ids = %q, body starts with %q, want ids 1..3 in a JSON array", wireIDs(call), call.Body[0:1])
	}
	for i, want := range reqs {
		w := call.wire[i]
		if w.JSONRPC != "2.0" || w.Method != want.Requests[0].Method || string(w.Params) != string(want.Requests[0].Params) {
			t.Errorf("batch element %d = %+v, want %s with its raw params", i, w, want.Requests[0].Method)
		}
	}
	// 结构化视图与线上一致：批内 ID 1..3、各自的 method 与原始 params、批次操作名与节点地址。
	wantMethods := []string{"eth_blockNumber", "eth_call", "eth_getBalance"}
	wantParams := []string{`[]`, `["0x1"]`, `["0xabc","latest"]`}
	structured := len(call.Requests) == len(wantMethods)
	for i := range call.Requests {
		w := call.Requests[i]
		structured = structured && w.ID == int64(i+1) && w.Method == wantMethods[i] && string(w.Params) == wantParams[i]
	}
	if !structured || call.Operation != jsonrpc.OperationBatch || call.URL != node.Address() || call.Version != jsonrpc.Version20 {
		t.Errorf("the batch request's structured view = %+v, want ids 1..3 with the batch operation", call.Requests)
	}
	// 应答逆序回来，仍按 id 各归其位。
	assertEchoed(t, "flush by size", reqs, results)
	// 钩子在锁外看到一次刷出：节点、通道、条数、字节数与原因。
	events := hooks.list()
	if len(events) != 1 || events[0].NodeID != "n" || events[0].Lane != "" || events[0].Size != 3 || events[0].Reason != FlushBySize {
		t.Fatalf("flush events = %+v, want one size flush of three requests on node n", events)
	}
	wantBytes := estimateSize(reqs[0], 3) + estimateSize(reqs[1], 3) + estimateSize(reqs[2], 3)
	if events[0].Bytes != wantBytes || events[0].Wait > 5*time.Second {
		t.Errorf("flush event = %+v, want %d estimated bytes and a short wait", events[0], wantBytes)
	}
	if transport.bucketCount() != 0 {
		t.Errorf("bucketCount() = %d, want 0: the idle bucket must be reclaimed", transport.bucketCount())
	}
}

func TestFlushesByTimer(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	const wait = 80 * time.Millisecond
	transport := newObserved(t, rec, hooks, WithMaxSize(25), WithMaxWait(wait))
	reqs := requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]"})

	// 三条都凑不满条数上限：首条入队后等满 MaxWait 刷出。
	results := mustSucceed(t, "flush by timer", sendInOrder(t, transport, reqs...)())
	calls := rec.snapshot()
	if len(calls) != 1 || !slices.Equal(wireIDs(calls[0]), []string{"1", "2", "3"}) {
		t.Fatalf("sends = %d, want one batch carrying all three requests", len(calls))
	}
	assertEchoed(t, "flush by timer", reqs, results)
	events := hooks.list()
	if len(events) != 1 || events[0].Size != 3 || events[0].Reason != FlushByTimer {
		t.Fatalf("flush events = %+v, want one timer flush of three requests", events)
	}
	// 首条请求确实等了凑批时长；Timer 在 Windows 上可能略早触发，留出余量。
	if events[0].Wait < wait/2 || results[0].elapsed < wait/2 {
		t.Errorf("the first request waited %s (event %s), want about %s", results[0].elapsed, events[0].Wait, wait)
	}
	if events[0].Wait > 5*time.Second {
		t.Errorf("the batch waited %s, want about %s", events[0].Wait, wait)
	}
}

func TestFlushesByBytesWhenTheLimitIsReached(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	node := testNode(t, "n")
	req := requestsOf(node, []string{"a|[1]"})[0]
	// 上限取这一条请求的载荷估算：入队后刚好达到上限。
	limit := estimateSize(req, 25)
	transport := newObserved(t, rec, hooks, WithMaxSize(25), WithMaxBytes(limit), WithMaxWait(time.Hour))

	// 达到字节上限立即刷出（不等一个小时的定时器），也没有因为「超过上限」而透传。
	results := mustSucceed(t, "flush by bytes", sendAllWithTimeout(transport, 5*time.Second, req))
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("the underlying transport got %d sends, want one", len(calls))
	}
	// 批里只有这一条：原请求原样单发，是个 JSON 对象，ID 不改写。
	if !sentDirectly(calls[0], req.Requests[0].ID) {
		t.Fatalf("a single-request batch was rewritten: %s", calls[0].Body)
	}
	assertEchoed(t, "flush by bytes", []*jsonrpc.NodeRequest{req}, results)
	events := hooks.list()
	if len(events) != 1 || events[0].Size != 1 || events[0].Bytes != limit || events[0].Reason != FlushByBytes {
		t.Fatalf("flush events = %+v, want one byte-triggered flush of a single request", events)
	}
}

func TestSplitsTheQueueWhenTheNextRequestWouldExceedBytes(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	node := testNode(t, "n")
	small := requestsOf(node, []string{"a|[1]", "b|[2]"})
	big := newRequest(node, 300, "big", `"`+strings.Repeat("x", 300)+`"`)
	// 上限刚好容得下大请求自己，也容得下两条小请求，但容不下「两条小请求 + 大请求」。
	// 大请求自己没有超限，所以不会被直接透传，而是触发旧队列的切分。
	limit := estimateSize(big, 25) + 1
	transport := newObserved(t, rec, hooks, WithMaxSize(25), WithMaxBytes(limit), WithMaxWait(time.Hour))

	// 两条小请求先入队，等着凑批。
	joinSmall := sendInOrder(t, transport, small...)
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 2 })
	// 大请求到来：旧队列整批立即刷出，大请求成为下一批的首项。
	ctx, cancel := timedContext(2 * time.Second)
	defer cancel()
	joinBig := startSends(ctx, transport, big)
	waitUntil(t, 5*time.Second, func() bool { return len(rec.snapshot()) == 1 })

	calls := rec.snapshot()
	if len(calls) != 1 || !slices.Equal(wireIDs(calls[0]), []string{"1", "2"}) {
		t.Fatalf("sends = %d, want the two queued requests flushed as one batch", len(calls))
	}
	assertEchoed(t, "byte split", small, mustSucceed(t, "byte split", joinSmall()))
	events := hooks.list()
	if len(events) != 1 || events[0].Size != 2 || events[0].Reason != FlushByBytes {
		t.Fatalf("flush events = %+v, want the old queue flushed by bytes", events)
	}

	// 大请求留在下一批里等凑批；它的 ctx 到时后离开，始终没有发出。
	if oc := joinBig()[0]; !errors.Is(oc.err, context.DeadlineExceeded) {
		t.Fatalf("the big request ended with %v, want its own ctx deadline", oc.err)
	}
	if calls := rec.snapshot(); len(calls) != 1 {
		t.Fatalf("the underlying transport got %d sends, want the big request never sent", len(calls))
	}
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestOversizedRequestPassesThroughWithoutBatching(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	node := testNode(t, "n")
	big := newRequest(node, 7, "eth_getBlockByNumber", `"`+strings.Repeat("x", 400)+`"`)
	transport := newObserved(t, rec, hooks, WithMaxSize(2), WithMaxBytes(300), WithMaxWait(time.Hour))

	// 单条请求已经超过字节上限：零等待原样直达，不排队、不产生刷出事件。
	results := mustSucceed(t, "oversized request", sendAllWithTimeout(transport, 2*time.Second, big))
	calls := rec.snapshot()
	if len(calls) != 1 || !sentDirectly(calls[0], 7) {
		t.Fatalf("the oversized request was not passed through unchanged: %+v", calls)
	}
	assertEchoed(t, "oversized request", []*jsonrpc.NodeRequest{big}, results)
	if len(hooks.list()) != 0 || transport.bucketCount() != 0 {
		t.Fatalf("flush events = %+v, buckets = %d, want none: the request never joined a bucket", hooks.list(), transport.bucketCount())
	}
	// 小请求照常攒包：两条凑满条数上限刷成一批，字节上限仍是 300。
	small := requestsOf(node, []string{"a|[1]", "b|[2]"})
	mustSucceed(t, "small requests", sendAllWithTimeout(transport, 2*time.Second, small...))
	if calls := rec.snapshot(); len(calls) != 2 || !slices.Equal(wireIDs(calls[1]), []string{"1", "2"}) {
		t.Fatalf("sends = %d, want the oversized request alone and then one batch of two small requests", len(calls))
	}
}

func TestTightensTheTimerForARequestWithAShorterWait(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	const urgentWait = 60 * time.Millisecond
	transport := newObserved(t, rec, hooks, WithMaxSize(25), WithMaxWait(time.Hour),
		WithMethodPolicy(func(req *jsonrpc.NodeRequest) MethodPolicy {
			if req.Requests[0].Method == "urgent" {
				return MethodPolicy{MaxWait: urgentWait}
			}
			return MethodPolicy{}
		}))
	node := testNode(t, "n")
	patient := newRequest(node, 1, "patient", "[]")
	urgent := newRequest(node, 2, "urgent", "[]")

	// 第一条愿意等一个小时；第二条只等 60ms：定时器被收紧，整批按第二条的时限刷出。
	ctx, cancel := timedContext(5 * time.Second)
	defer cancel()
	joinPatient := startSends(ctx, transport, patient)
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })
	started := time.Now()
	joinUrgent := startSends(ctx, transport, urgent)
	results := append(mustSucceed(t, "tightened timer", joinPatient()), mustSucceed(t, "tightened timer", joinUrgent())...)
	assertEchoed(t, "tightened timer", []*jsonrpc.NodeRequest{patient, urgent}, results)

	calls := rec.snapshot()
	if len(calls) != 1 || !slices.Equal(wireIDs(calls[0]), []string{"1", "2"}) {
		t.Fatalf("sends = %d, want both requests in one batch", len(calls))
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("the batch waited %s, want it flushed by the urgent request's %s deadline", elapsed, urgentWait)
	}
	events := hooks.list()
	if len(events) != 1 || events[0].Reason != FlushByTimer {
		t.Fatalf("flush events = %+v, want one timer flush", events)
	}
}

func TestARequestWithNoWaitFlushesTheQueueOnEnqueue(t *testing.T) {
	rec := &recorder{}
	transport, err := New(rec)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	node := testNode(t, "n")
	request := func(text string) *jsonrpc.NodeRequest { return requestsOf(node, []string{text})[0] }
	patient := limits{maxSize: 10, maxBytes: 1 << 20, maxWait: time.Hour}
	impatient := patient
	impatient.maxWait = 0
	// 更紧的字节上限刚好容得下 big 自己，容不下 big 加上另一条。
	big := newRequest(node, 7, "big", `"`+strings.Repeat("x", 300)+`"`)
	tight := patient
	tight.maxBytes = newItem(big, tight).size + 1
	// step 是一段确定性入队脚本里的一步：一条请求连同它生效的上限。
	type step struct {
		lim limits
		req *jsonrpc.NodeRequest
	}
	tests := []struct {
		name string
		// steps 依次入队；want 是各个批次的 method（批内用 "+" 连接），reasons 是对应的刷出原因。
		steps   []step
		want    []string
		reasons []FlushReason
	}{
		{"alone", []step{{impatient, request("a|[1]")}},
			[]string{"a"}, []FlushReason{FlushByTimer}},
		{"joins a patient queue", []step{{patient, request("a|[1]")}, {patient, request("b|[2]")}, {impatient, request("c|[3]")}},
			[]string{"a+b+c"}, []FlushReason{FlushByTimer}},
		{"still split by the byte cap", []step{{tight, big}, {impatient, request("c|[3]")}},
			[]string{"big", "c"}, []FlushReason{FlushByBytes, FlushByTimer}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &bucket{}
			var batches []*batch
			for _, s := range tt.steps {
				batches = append(batches, transport.pushLocked(b, newItem(s.req, s.lim), s.lim)...)
			}
			// 不等凑批的请求入队即刷出：没有为它留下零时长的定时器，队列也随之清空。
			if len(b.pending) != 0 || b.timer != nil {
				t.Errorf("after enqueueing: pending = %d, timer = %v, want an empty queue and no timer", len(b.pending), b.timer)
			}
			var got []string
			var reasons []FlushReason
			for _, bt := range batches {
				names := make([]string, 0, len(bt.items))
				for _, it := range bt.items {
					names = append(names, it.req.Requests[0].Method)
				}
				got, reasons = append(got, strings.Join(names, "+")), append(reasons, bt.reason)
				transport.dispatch(bt)
			}
			if !slices.Equal(got, tt.want) || !slices.Equal(reasons, tt.reasons) {
				t.Errorf("batches = %v flushed by %v, want %v flushed by %v", got, reasons, tt.want, tt.reasons)
			}
		})
	}
}
