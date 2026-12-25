package batcher

import (
	"bytes"
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// headerMutatingTransport 是一个在 Send 里就地改写请求头的桩传输：下游的自定义 NodeTransport 可能给请求
// 补自己的头。它把到达告诉 entered，然后一直挂起到 release 关闭。
type headerMutatingTransport struct {
	recorder
	entered chan struct{}
	release chan struct{}
}

// Send 给 req.Header 补一个头，挂起到 release 关闭后按回显规则应答。
func (h *headerMutatingTransport) Send(ctx context.Context, req *jsonrpc.NodeRequest) (*jsonrpc.NodeResponse, error) {
	req.Header.Set("X-Mutated", "1")
	h.entered <- struct{}{}
	<-h.release
	return h.recorder.Send(ctx, req)
}

// readHeaderUntil 报告 req 的请求头是否出现过 name；没有就看到 stop 关闭为止。读与批请求的发送并发进行，
// 批请求若与 req 共用同一个 map，-race 会报数据竞争。
func readHeaderUntil(req *jsonrpc.NodeRequest, name string, stop <-chan struct{}) bool {
	for req.Header.Get(name) == "" {
		select {
		case <-stop:
			return false
		default:
		}
	}
	return true
}

// scriptedTransport 构造攒包器：底层传输对每一次发送都回同一份应答 body。
func scriptedTransport(t *testing.T, reqs []*jsonrpc.NodeRequest, body string) (*recorder, []outcome) {
	t.Helper()
	rec := &recorder{respond: func(_ int, _ *recorded) (*jsonrpc.NodeResponse, error) {
		return okResponse(body), nil
	}}
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(len(reqs)), WithMaxWait(time.Hour))
	// 按顺序入队：批内 ID 1..K 与 reqs 的下标一一对应。
	return rec, sendInOrder(t, transport, reqs...)()
}

func TestAssociatesStringAndNumericBatchIDs(t *testing.T) {
	reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]", "c|[3]"})
	// 应答乱序，id 一部分是数字、一部分是数字文本。
	_, results := scriptedTransport(t, reqs, `[
		{"jsonrpc":"2.0","id":"3","result":"three"},
		{"jsonrpc":"2.0","id":1,"result":"one"},
		{"jsonrpc":"2.0","id":"2","result":"two"}
	]`)
	want := []string{`"one"`, `"two"`, `"three"`}
	for i, oc := range mustSucceed(t, "string and numeric ids", results) {
		if got := string(resultOf(t, oc)); got != want[i] {
			t.Errorf("request %d got result %s, want %s", i, got, want[i])
		}
		if id := responseID(t, oc); id != reqs[i].Requests[0].ID {
			t.Errorf("response for request %d carries id %d, want the caller's id %d", i, id, reqs[i].Requests[0].ID)
		}
	}
}

func TestRewritesOnlyTheIDAndKeepsTheOtherFieldsVerbatim(t *testing.T) {
	reqs := requestsOf(testNode(t, "n"), []string{"null|[1]", "resultless|[2]", "rich|[3]"})
	_, results := scriptedTransport(t, reqs, `[
		{"jsonrpc":"2.0","id":1,"result":null,"extra":{"ke<pt>&":1}},
		{"jsonrpc":"2.0","id":2},
		{"id":3,"server":"unknown-field","result":{"html":"<b>&amp;","nested": [1,  2 , 3]},"jsonrpc":"2.0"}
	]`)
	bodies := make([]string, len(reqs))
	for i, oc := range mustSucceed(t, "verbatim fields", results) {
		if oc.resp.StatusCode != 200 || oc.resp.Header == nil {
			t.Errorf("response %d = %+v, want the underlying 2xx response's status and header", i, oc.resp)
		}
		bodies[i] = string(oc.resp.Body)
	}
	// 只把 id 换回调用方的原始 ID；result 的原始 JSON 原样保留，不解析、不做 HTML 转义、不改动空白；
	// 未知字段照样带回。键按字典序排列。
	want := []string{
		`{"extra":{"ke<pt>&":1},"id":100,"jsonrpc":"2.0","result":null}`,
		`{"id":101,"jsonrpc":"2.0"}`,
		`{"id":102,"jsonrpc":"2.0","result":{"html":"<b>&amp;","nested": [1,  2 , 3]},"server":"unknown-field"}`,
	}
	for i := range want {
		if bodies[i] != want[i] {
			t.Errorf("response %d = %s, want %s", i, bodies[i], want[i])
		}
	}
	// "result": null 与缺少 result 严格区分：前者带着 result 键，后者没有。
	if !bytes.Contains([]byte(bodies[0]), []byte(`"result":null`)) || bytes.Contains([]byte(bodies[1]), []byte(`"result"`)) {
		t.Error("a null result and a missing result must stay distinguishable")
	}
}

func TestKeepsCollidingCallerIDsApart(t *testing.T) {
	node := testNode(t, "n")
	// 来自不同 HTTPClient（各自的 ID 计数器都从 1 起）或同一客户端多次重试的请求，原始 ID 可能相同。
	reqs := []*jsonrpc.NodeRequest{
		newRequest(node, 7, "a", `[1]`),
		newRequest(node, 7, "b", `[2]`),
		newRequest(node, 7, "c", `[3]`),
		newRequest(node, 8, "d", `[4]`),
	}
	rec := &recorder{}
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(4), WithMaxWait(time.Hour))
	results := mustSucceed(t, "colliding ids", sendAll(transport, reqs...))

	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("sends = %d, want one batch", len(calls))
	}
	// 线上的 ID 是批内重新分配的 1..4，与调用方的原始 ID 无关。
	if got := wireIDs(calls[0]); len(got) != 4 || got[0] != "1" || got[1] != "2" || got[2] != "3" || got[3] != "4" {
		t.Fatalf("wire ids = %q, want 1..4", got)
	}
	assertEchoed(t, "colliding ids", reqs, results)
	for i, oc := range results {
		if id := responseID(t, oc); id != reqs[i].Requests[0].ID {
			t.Errorf("response for request %d carries id %d, want the caller's id %d", i, id, reqs[i].Requests[0].ID)
		}
	}
}

func TestIsolatesASingleItemErrorAndSharesThePenaltyGate(t *testing.T) {
	reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]"})
	rec, results := scriptedTransport(t, reqs, `[
		{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limited","data":{"retry":1}}},
		{"jsonrpc":"2.0","id":2,"result":"ok"}
	]`)
	// 同一批里一条失败、一条成功：失败的那条的应答体原样带着服务端的错误对象（code 与 data 不丢），
	// 由 jsonrpc 客户端把它变成 *RPCError；其余请求不受连坐。
	if got := string(results[0].resp.Body); got != `{"error":{"code":-32005,"message":"rate limited","data":{"retry":1}},"id":100,"jsonrpc":"2.0"}` {
		t.Fatalf("request 0 got %s (err %v), want its own response with the server's error object", got, results[0].err)
	}
	if string(resultOf(t, results[1])) != `"ok"` {
		t.Fatalf("request 1 got %s, want its own result", resultOf(t, results[1]))
	}
	if len(rec.snapshot()) != 1 {
		t.Fatal("both requests must share one physical send")
	}
	// 两条请求共享同一个罚分闸门：这一次物理往返的限流只放行一次，重复的结论改记为取消。
	assertSharedGate(t, reqs)
}

// assertSharedGate 断言 reqs 上挂着同一个罚分闸门：同一种故障只放行一次，其余结论原样放行。
func assertSharedGate(t *testing.T, reqs []*jsonrpc.NodeRequest) {
	t.Helper()
	for i, req := range reqs {
		if req.OutcomeFilter == nil {
			t.Fatalf("request %d carries no outcome filter", i)
		}
	}
	steps := []struct {
		outcome selector.Outcome
		want    selector.Outcome
	}{
		{selector.OutcomeCanceled, selector.OutcomeCanceled},
		{selector.OutcomeNodeError, selector.OutcomeNodeError},
		{selector.OutcomeNodeError, selector.OutcomeCanceled},
		{selector.OutcomeNodeError, selector.OutcomeCanceled},
		{selector.OutcomeRateLimited, selector.OutcomeRateLimited},
		{selector.OutcomeRateLimited, selector.OutcomeCanceled},
		{selector.OutcomeSuccess, selector.OutcomeSuccess},
		{selector.OutcomeUnsupported, selector.OutcomeUnsupported},
		{selector.OutcomeDataUnavailable, selector.OutcomeDataUnavailable},
	}
	// 轮流经由不同请求的过滤器回灌，证明名额是整批共享的，而不是每条请求各一份。
	for i, step := range steps {
		filter := reqs[i%len(reqs)].OutcomeFilter
		if got := filter(step.outcome); got != step.want {
			t.Fatalf("step %d: filter(%s) = %s, want %s", i, step.outcome, got, step.want)
		}
	}
}

func TestSingleRequestBatchesCarryNoPenaltyGate(t *testing.T) {
	rec := &recorder{}
	// 只有一条请求：等到凑批时限刷出时队列里仍只有它，走原样单发。
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(25), WithMaxWait(20*time.Millisecond))
	req := requestsOf(testNode(t, "n"), []string{"a|[1]"})[0]
	mustSucceed(t, "single request", sendAllWithTimeout(transport, 5*time.Second, req))
	// 没有合成物理批次，不需要罚分去重。
	if req.OutcomeFilter != nil {
		t.Fatal("a single-request batch must not attach a penalty gate")
	}
	if call := rec.snapshot()[0]; !sentDirectly(call, req.Requests[0].ID) {
		t.Fatalf("the single request was rewritten: %s", call.Body)
	}
}

func TestABatchRequestOwnsACopyOfTheCallersHeaders(t *testing.T) {
	next := &headerMutatingTransport{entered: make(chan struct{}, 1), release: make(chan struct{})}
	transport, err := New(next, WithMaxSize(4), WithMaxWait(time.Hour))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]", "c|[3]", "d|[4]"})
	// 四个调用方各有一份内容相同的请求头（所以落在同一个分桶），map 彼此独立。
	for _, req := range reqs {
		req.Header = http.Header{"X-Token": {"shared"}}
	}
	stop := make(chan struct{})
	mutated := make(chan int, len(reqs))
	var readers sync.WaitGroup
	for i, req := range reqs {
		readers.Add(1)
		go func() {
			defer readers.Done()
			if readHeaderUntil(req, "X-Mutated", stop) {
				mutated <- i
			}
		}()
	}

	// 四条凑满条数上限刷成一批，批请求在桩传输里被改写了请求头。
	join := startSends(context.Background(), transport, reqs...)
	select {
	case <-next.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the batch never reached the underlying transport")
	}
	close(next.release)
	results := mustSucceed(t, "mutating transport", join())
	close(stop)
	readers.Wait()
	assertEchoed(t, "mutating transport", reqs, results)

	// 改写只落在批请求自己那份请求头上：批内每个调用方的原始请求头都原样不动。
	select {
	case i := <-mutated:
		t.Fatalf("caller %d saw its own request header rewritten by the underlying transport", i)
	default:
	}
	for i, req := range reqs {
		if got := req.Header.Get("X-Mutated"); got != "" || req.Header.Get("X-Token") != "shared" || len(req.Header) != 1 {
			t.Errorf("caller %d's request header = %v, want it left untouched", i, req.Header)
		}
	}
	calls := next.snapshot()
	if len(calls) != 1 || len(calls[0].wire) != 4 || calls[0].Header.Get("X-Mutated") != "1" {
		t.Fatalf("the underlying transport saw %+v, want one batch of four whose header it did mutate", calls)
	}
}
