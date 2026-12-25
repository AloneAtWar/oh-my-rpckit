package batcher

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/middleware"
)

func TestPinnedSessionBatchesItsConcurrentRequests(t *testing.T) {
	first := echoNode(t, "n1")
	second := echoNode(t, "n2")
	h := newHarness(t, []selector.Node{first.node, second.node}, nil, nil, WithMaxSize(25), WithMaxWait(time.Second))

	// 一段固定会话里的 25 个并发子调用：全部落在首次选中的那个节点上，并透明地合成一批。
	session := jsonrpc.NewPinSession()
	ctx := jsonrpc.WithPinSession(t.Context(), session)
	responses, errs := callWithParams(ctx, h.client, 25, "eth_getBalance", func(i int) json.RawMessage {
		return json.RawMessage(`["0x` + strconv.FormatInt(int64(i), 16) + `"]`)
	})
	for i := range errs {
		// 回显的 result 是一个 JSON 字符串 "method|params"，params 里的引号在其中被转义。
		want, _ := json.Marshal("eth_getBalance|[\"0x" + strconv.FormatInt(int64(i), 16) + "\"]")
		if errs[i] != nil || string(responses[i].Result) != string(want) {
			t.Errorf("sub-call %d = (%+v, %v), want %s", i, responses[i], errs[i], want)
		}
	}
	pinned, other := first, second
	if session.NodeID() == second.node.ID() {
		pinned, other = other, pinned
	}
	if session.NodeID() == "" || !slices.Equal(pinned.batchSizes(), []int{25}) || other.hits.Load() != 0 {
		t.Fatalf("pinned to %q; batches on the pinned node = %v, hits on the other = %d, want one batch of 25 and none",
			session.NodeID(), pinned.batchSizes(), other.hits.Load())
	}
	if picks := h.rec.picks.Load(); picks != 25 {
		t.Fatalf("%d picks for 25 sub-calls, want one attempt each", picks)
	}
	waitUntil(t, 5*time.Second, func() bool { return h.batcher.bucketCount() == 0 })
}

// onlyHedges 让 Hedge 只对 method 这个方法的请求启动对冲分支，其余请求不参与对冲。
func onlyHedges(method string) func(context.Context, any) bool {
	return func(_ context.Context, req any) bool {
		info, ok := req.(*jsonrpc.CallInfo)
		return ok && info.Method == method
	}
}

func TestHedgeSlowBranchCancelDoesNotAffectItsBatchNeighbours(t *testing.T) {
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	var aborted atomic.Int32
	var slow *nodeServer
	slow = newNodeServer(t, "slow", func(w http.ResponseWriter, r *http.Request) {
		calls := slow.record(r)
		if calls == nil {
			return
		}
		if !slices.ContainsFunc(calls, func(call wireCall) bool { return call.Method == "trace_block" }) {
			writeResponse(w, http.StatusOK, echoElements(calls, false))
			return
		}
		// 带慢请求的批次一直挂住，直到测试放行；客户端中止连接时记一次。
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			aborted.Add(1)
			return
		}
		writeResponse(w, http.StatusOK, echoElements(calls, false))
	}, heavyWeight)
	fast := echoNode(t, "fast", selector.WithInitialWeight(1))
	h := newHarness(t, []selector.Node{slow.node, fast.node}, nil,
		[]kratos.Middleware{middleware.Hedge(
			middleware.WithIsIdempotent(onlyHedges("trace_block")),
			middleware.WithHedgeDelay(100*time.Millisecond),
			middleware.WithMaxHedges(1),
		)},
		WithMaxSize(2), WithMaxWait(300*time.Millisecond))

	// 调用方 A 的慢请求先进入队列；调用方 B 的普通请求随后到来，两条凑成一批发往慢节点。
	type call struct {
		resp jsonrpc.RawResponse
		err  error
	}
	doneA, doneB := make(chan call, 1), make(chan call, 1)
	go func() {
		resp, err := h.client.CallRaw(t.Context(), "trace_block", nil)
		doneA <- call{resp, err}
	}()
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(h.batcher) == 1 })
	go func() {
		resp, err := h.client.CallRaw(t.Context(), "eth_call", json.RawMessage("[1]"))
		doneB <- call{resp, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the shared batch never reached the slow node")
	}

	// Hedge 等不到慢分支，在另一个节点上启动对冲分支并率先返回，慢分支随即被取消。
	var a call
	select {
	case a = <-doneA:
	case <-time.After(5 * time.Second):
		t.Fatal("the hedged caller never returned")
	}
	if a.err != nil || string(a.resp.Result) != `"trace_block|[]"` {
		t.Fatalf("the hedged caller = (%+v, %v), want the fast node's result", a.resp, a.err)
	}
	// 慢分支离开只是少了一个等待者：同一批里 B 的请求照常在途，底层连接没有被中止。
	if aborted.Load() != 0 {
		t.Fatalf("canceling the hedge's slow branch aborted the shared request %d times", aborted.Load())
	}
	select {
	case <-doneB:
		t.Fatal("the neighbour returned before the slow node answered")
	case <-time.After(80 * time.Millisecond):
	}
	close(release)
	var b call
	select {
	case b = <-doneB:
	case <-time.After(5 * time.Second):
		t.Fatal("the neighbour never got its result")
	}
	if b.err != nil || string(b.resp.Result) != `"eth_call|[1]"` {
		t.Fatalf("the neighbour = (%+v, %v), want its own result from the slow node", b.resp, b.err)
	}
	if !slices.Equal(slow.batchSizes(), []int{2}) || !slices.Equal(fast.batchSizes(), []int{1}) {
		t.Fatalf("batches: slow %v, fast %v, want one batch of two on the slow node and the hedge alone on the fast one",
			slow.batchSizes(), fast.batchSizes())
	}
	// 回灌：慢节点上被取消的那次尝试记为取消、不罚分，其余两次成功。
	if dones := h.rec.doneList(); len(dones) != 3 ||
		h.rec.outcomeCount(selector.OutcomeCanceled) != 1 || h.rec.outcomeCount(selector.OutcomeSuccess) != 2 {
		t.Fatalf("done calls = %+v, want one canceled and two successes", dones)
	}
	for _, id := range []string{"slow", "fast"} {
		if state := snapshotOf(t, h.lb, id); state.Inflight != 0 || state.ConsecutiveFailures != 0 {
			t.Errorf("node %s is left with %+v, want no inflight and no failure", id, state)
		}
	}
	waitUntil(t, 5*time.Second, func() bool { return h.batcher.bucketCount() == 0 })
}
