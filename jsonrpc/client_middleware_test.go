package jsonrpc

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/middleware"
)

// skipFailoverSleep 让 Failover 的轮间等待立即返回。
func skipFailoverSleep(_ context.Context, _ time.Duration) error { return nil }

// idempotent 让 Hedge 把测试里的请求都当作幂等请求。
func idempotent(context.Context, any) bool { return true }

// retryingFailover 构造按 IsRetryable 判定重试、轮间不等待的 Failover，最多三次尝试。
func retryingFailover() kratos.Middleware {
	return middleware.Failover(
		middleware.WithMaxAttempts(3),
		middleware.WithShouldRetry(IsRetryable),
		middleware.WithFailoverSleep(skipFailoverSleep),
	)
}

// hedgingOnRetryable 构造把请求视为幂等、按 IsRetryable 判定分支错误是否值得对冲的 Hedge，最多一个
// 对冲分支；delay 是等待慢分支的对冲延迟。
func hedgingOnRetryable(delay time.Duration) kratos.Middleware {
	return middleware.Hedge(
		middleware.WithIsIdempotent(idempotent),
		middleware.WithHedgeDelay(delay),
		middleware.WithMaxHedges(1),
		middleware.WithShouldHedgeOnError(IsRetryable),
	)
}

// statusNode 启动对每个请求都回 status 的节点服务端，返回节点（带上 opts 这些节点选项）与它的请求计数。
func statusNode(t *testing.T, id string, status int, opts ...selector.NodeOption) (selector.Node, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	node := newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if decodeRequest(r) == nil {
			return
		}
		w.WriteHeader(status)
	}, opts...)
	return node, &hits
}

// rpcErrorNode 启动对每个请求都回给定 JSON-RPC 错误对象的节点服务端，返回节点与它的请求计数。
func rpcErrorNode(t *testing.T, id string, code int) (selector.Node, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	node := newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		writeError(w, http.StatusOK, string(requests[0].ID), code, "injected by test", "")
	})
	return node, &hits
}

// hangingNode 启动收下请求后一直挂起、直到 release 关闭或请求被取消才应答成功的节点服务端，返回
// 节点与它的请求计数。entered 在每个请求到达时收到一个信号，调用方据此确定请求已经在途。
func hangingNode(t *testing.T, id string, entered chan<- struct{}, release <-chan struct{}) (selector.Node, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	node := newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		writeResult(w, http.StatusOK, string(requests[0].ID), `"`+id+`"`)
	})
	return node, &hits
}

// servedNodeRecorder 返回在 next 返回后记下 ctx 里 Peer 节点的 Call 中间件。放在 Failover / Hedge
// 外层时看到的是实际应答的节点：中间件把它同步到了最外层的 Peer 上。
func servedNodeRecorder(served *selector.Node) kratos.Middleware {
	return func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			value, err := next(ctx, req)
			if peer, ok := selector.FromPeerContext(ctx); ok {
				*served = peer.Node()
			}
			return value, err
		}
	}
}

// waitDones 等待 rec 至少记录 n 次回灌后返回全部回灌，超时则终止测试。异步结束的分支（如 Hedge 里
// 输掉比赛的分支）在调用返回之后才回灌。
func waitDones(t *testing.T, rec *doneRecorder, n int) []selector.DoneInfo {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(rec.doneList()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("got %d done calls, want at least %d", len(rec.doneList()), n)
		}
		time.Sleep(time.Millisecond)
	}
	return rec.doneList()
}

func TestFailoverMovesToAnotherNodeOutsidePinnedSessions(t *testing.T) {
	broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, broken, healthy)
	var served selector.Node
	client := mustSelectorClient(t, sel, WithMiddlewares(servedNodeRecorder(&served), retryingFailover()))

	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result", resp, err)
	}
	if hitsBroken.Load() != 1 || hitsHealthy.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want one attempt on each node", hitsBroken.Load(), hitsHealthy.Load())
	}
	if served == nil || served.ID() != "n2" {
		t.Fatalf("the outer middleware sees node %v, want the node that actually answered", served)
	}
	// 两次尝试各回灌一次：坏节点按节点故障记账，健康节点记成功。
	dones := rec.doneList()
	if len(dones) != 2 || dones[0].Outcome != selector.OutcomeNodeError || dones[1].Outcome != selector.OutcomeSuccess {
		t.Fatalf("dones = %+v, want node error then success", dones)
	}
	// 第二次选点跳过了失败的节点。
	picks := rec.pickList()
	if len(picks) != 2 || !slices.Equal(picks[1].Exclude, []string{"n1"}) {
		t.Fatalf("picks = %+v, want the second selection to exclude n1", picks)
	}
}

func TestFailoverWithoutShouldRetryLeavesClassifiedErrorsAlone(t *testing.T) {
	broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, _ := newRecordingSelector(t, broken, healthy)
	client := mustSelectorClient(t, sel, WithMiddlewares(middleware.Failover(
		middleware.WithMaxAttempts(3),
		middleware.WithFailoverSleep(skipFailoverSleep),
	)))

	err := callRawErr(t.Context(), client, "eth_blockNumber", nil)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadGateway {
		t.Fatalf("error = %v, want the node's 502", err)
	}
	// IsRetryable 是分类结论与 Failover 之间的桥：不接上它，Failover 对非结构化错误不做重试。
	if !IsRetryable(err) {
		t.Fatalf("a 502 must be classified as retryable, got %+v", classificationOf(t, err))
	}
	if hitsBroken.Load() != 1 || hitsHealthy.Load() != 0 {
		t.Fatalf("hits = n1:%d n2:%d, want a single attempt without WithShouldRetry", hitsBroken.Load(), hitsHealthy.Load())
	}
}

func TestFailoverInsidePinnedSessionReturnsTheRealErrorWithoutSwitchingNodes(t *testing.T) {
	tests := []struct {
		name string
		pin  func(*testing.T) context.Context
	}{
		{"pin session", func(t *testing.T) context.Context { return WithPinSession(t.Context(), NewPinSession()) }},
		{"pin guard only", func(t *testing.T) context.Context { return selector.WithPinGuard(t.Context()) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway)
			healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
			sel, rec := newRecordingSelector(t, broken, healthy)
			client := mustSelectorClient(t, sel, WithMiddlewares(retryingFailover()))

			err := callRawErr(tt.pin(t), client, "eth_blockNumber", nil)
			// 换节点重试只会把真实错误换成 ErrPinnedNodeUnavailable：会话内的错误必须原样到达调用方。
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadGateway {
				t.Fatalf("error = %v, want the node's real 502", err)
			}
			if errors.Is(err, selector.ErrPinnedNodeUnavailable) {
				t.Fatalf("error = %v, want the real error rather than ErrPinnedNodeUnavailable", err)
			}
			if hitsBroken.Load() != 1 || hitsHealthy.Load() != 0 {
				t.Fatalf("hits = n1:%d n2:%d, want no attempt on another node inside a pinned session", hitsBroken.Load(), hitsHealthy.Load())
			}
			if dones := rec.doneList(); len(dones) != 1 || dones[0].Outcome != selector.OutcomeNodeError {
				t.Fatalf("dones = %+v, want exactly one node-error report", dones)
			}
		})
	}
}

func TestFailoverDrivenByIsRetryableSkipsDeterministicErrors(t *testing.T) {
	t.Run("invalid params is returned after one attempt", func(t *testing.T) {
		invalid, hitsInvalid := rpcErrorNode(t, "n1", -32602)
		healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
		sel, rec := newRecordingSelector(t, invalid, healthy)
		client := mustSelectorClient(t, sel, WithMiddlewares(retryingFailover()))

		err := callRawErr(t.Context(), client, "eth_getBalance", nil)
		var rpcErr *RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
			t.Fatalf("error = %v, want the node's -32602", err)
		}
		if hitsInvalid.Load() != 1 || hitsHealthy.Load() != 0 {
			t.Fatalf("hits = n1:%d n2:%d, want a single attempt: another node would reject the same params", hitsInvalid.Load(), hitsHealthy.Load())
		}
		// 确定性错误不罚节点：唯一的一次回灌是成功结论，错误原样挂在上面。
		dones := rec.doneList()
		if len(dones) != 1 || dones[0].Outcome != selector.OutcomeSuccess || dones[0].Err == nil {
			t.Fatalf("dones = %+v, want one success report carrying the error", dones)
		}
	})

	t.Run("internal error fails over to another node", func(t *testing.T) {
		flaky, hitsFlaky := rpcErrorNode(t, "n1", -32603)
		healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
		sel, rec := newRecordingSelector(t, flaky, healthy)
		client := mustSelectorClient(t, sel, WithMiddlewares(retryingFailover()))

		resp, err := client.CallRaw(t.Context(), "eth_getBalance", nil)
		if err != nil || string(resp.Result) != `"n2"` {
			t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result", resp, err)
		}
		if hitsFlaky.Load() != 1 || hitsHealthy.Load() != 1 {
			t.Fatalf("hits = n1:%d n2:%d, want one attempt on each node", hitsFlaky.Load(), hitsHealthy.Load())
		}
		if dones := rec.doneList(); len(dones) != 2 || dones[0].Outcome != selector.OutcomeNodeError || dones[1].Outcome != selector.OutcomeSuccess {
			t.Fatalf("dones = %+v, want node error then success", dones)
		}
	})
}

func TestFailoverMovesOnAfterAttemptTimeout(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	hanging, hitsHanging := hangingNode(t, "n1", entered, release)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, hanging, healthy)
	client := mustSelectorClient(t, sel,
		WithNodeMiddlewares(AttemptTimeout(150*time.Millisecond)),
		WithMiddlewares(retryingFailover()),
	)

	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	close(release)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result after the hanging node timed out", resp, err)
	}
	if hitsHanging.Load() != 1 || hitsHealthy.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want one attempt on each node", hitsHanging.Load(), hitsHealthy.Load())
	}
	// 单次尝试的超时按暂时性节点故障记账，而不是调用方取消。
	dones := rec.doneList()
	if len(dones) != 2 || dones[0].Outcome != selector.OutcomeNodeError || dones[1].Outcome != selector.OutcomeSuccess {
		t.Fatalf("dones = %+v, want node error then success", dones)
	}
	if !errors.Is(dones[0].Err, context.DeadlineExceeded) {
		t.Fatalf("first attempt error = %v, want the attempt timeout", dones[0].Err)
	}
}

func TestNodeMiddlewaresRunOncePerFailoverAttemptOnThatAttemptsNode(t *testing.T) {
	broken, _ := statusNode(t, "n1", http.StatusBadGateway)
	healthy := newNodeServer(t, "n2", func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		// 按节点设置的请求头必须对应实际收到请求的节点。
		if got := r.Header.Get("X-Node"); got != "n2" {
			http.Error(w, "unexpected node header "+got, http.StatusBadRequest)
			return
		}
		writeResult(w, http.StatusOK, string(requests[0].ID), `"n2"`)
	})
	sel, _ := newRecordingSelector(t, broken, healthy)
	var mu sync.Mutex
	var seen []string
	client := mustSelectorClient(t, sel,
		WithNodeMiddlewares(
			NodeHeadersFunc(func(node selector.Node) http.Header {
				return http.Header{"X-Node": []string{node.ID()}}
			}),
			func(next NodeHandler) NodeHandler {
				return func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
					mu.Lock()
					seen = append(seen, req.Node.ID())
					mu.Unlock()
					return next(ctx, req)
				}
			},
		),
		WithMiddlewares(retryingFailover()),
	)

	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result", resp, err)
	}
	// 节点级中间件在重试循环里面：每次尝试都带着那一次的节点各跑一遍。
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(seen, []string{"n1", "n2"}) {
		t.Fatalf("node middlewares ran for %v, want once per attempt on that attempt's node", seen)
	}
}

func TestHedgeDrivenByIsRetryableOnlyHedgesRetryableErrors(t *testing.T) {
	t.Run("bad gateway is hedged onto another node", func(t *testing.T) {
		broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway)
		healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
		sel, _ := newRecordingSelector(t, broken, healthy)
		client := mustSelectorClient(t, sel, WithMiddlewares(hedgingOnRetryable(time.Second)))

		resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
		if err != nil || string(resp.Result) != `"n2"` {
			t.Fatalf("CallRaw = (%+v, %v), want the hedge branch's result", resp, err)
		}
		if hitsBroken.Load() != 1 || hitsHealthy.Load() != 1 {
			t.Fatalf("hits = n1:%d n2:%d, want the primary and one hedge", hitsBroken.Load(), hitsHealthy.Load())
		}
	})

	t.Run("invalid params is returned without hedging", func(t *testing.T) {
		invalid, hitsInvalid := rpcErrorNode(t, "n1", -32602)
		healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
		sel, _ := newRecordingSelector(t, invalid, healthy)
		client := mustSelectorClient(t, sel, WithMiddlewares(hedgingOnRetryable(time.Second)))

		err := callRawErr(t.Context(), client, "eth_getBalance", nil)
		var rpcErr *RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
			t.Fatalf("error = %v, want the node's -32602", err)
		}
		if hitsInvalid.Load() != 1 || hitsHealthy.Load() != 0 {
			t.Fatalf("hits = n1:%d n2:%d, want no hedge branch for a deterministic error", hitsInvalid.Load(), hitsHealthy.Load())
		}
	})

	t.Run("without the predicate any branch error is hedged", func(t *testing.T) {
		invalid, hitsInvalid := rpcErrorNode(t, "n1", -32602)
		healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
		sel, _ := newRecordingSelector(t, invalid, healthy)
		client := mustSelectorClient(t, sel, WithMiddlewares(middleware.Hedge(
			middleware.WithIsIdempotent(idempotent),
			middleware.WithHedgeDelay(time.Second),
			middleware.WithMaxHedges(1),
		)))

		resp, err := client.CallRaw(t.Context(), "eth_getBalance", nil)
		if err != nil || string(resp.Result) != `"n2"` {
			t.Fatalf("CallRaw = (%+v, %v), want the existing behavior: the hedge branch answers", resp, err)
		}
		if hitsInvalid.Load() != 1 || hitsHealthy.Load() != 1 {
			t.Fatalf("hits = n1:%d n2:%d, want the primary and one hedge", hitsInvalid.Load(), hitsHealthy.Load())
		}
	})
}

func TestHedgeInsidePinnedSessionStaysOnThePinnedNode(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	slow, _ := hangingNode(t, "n1", entered, release)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, _ := newRecordingSelector(t, slow, healthy)
	client := mustSelectorClient(t, sel, WithMiddlewares(middleware.Hedge(
		middleware.WithIsIdempotent(idempotent),
		middleware.WithHedgeDelay(20*time.Millisecond),
		middleware.WithMaxHedges(1),
	)))

	session := NewPinSession()
	finished := make(chan error, 1)
	go func() {
		_, err := client.CallRaw(WithPinSession(t.Context(), session), "eth_blockNumber", nil)
		finished <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the request never reached the pinned node")
	}
	// 对冲延迟早已过去：守卫生效时不会启动第二个分支，调用也不会被提前取消。
	select {
	case err := <-finished:
		t.Fatalf("the call finished with %v before the pinned node answered: a hedge branch canceled it", err)
	case <-time.After(200 * time.Millisecond):
	}
	if got := hitsHealthy.Load(); got != 0 {
		t.Fatalf("the other node was hit %d times inside a pinned session, want 0", got)
	}
	close(release)
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("the pinned call failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not finish after the pinned node answered")
	}
	if session.NodeID() != "n1" {
		t.Fatalf("session node = %q, want n1", session.NodeID())
	}
}

func TestHedgeRacesASlowNodeAgainstAnotherNodeOutsidePinnedSessions(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	slow, hitsSlow := hangingNode(t, "n1", entered, release)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, slow, healthy)
	var served selector.Node
	client := mustSelectorClient(t, sel, WithMiddlewares(servedNodeRecorder(&served), hedgingOnRetryable(20*time.Millisecond)))

	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	close(release)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want the hedge branch's result", resp, err)
	}
	if hitsSlow.Load() != 1 || hitsHealthy.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want the primary and one hedge", hitsSlow.Load(), hitsHealthy.Load())
	}
	if served == nil || served.ID() != "n2" {
		t.Fatalf("the outer middleware sees node %v, want the node that actually answered", served)
	}
	// 输掉比赛的分支被取消：按取消记账，不按节点故障罚分。
	var canceled, success int
	for _, info := range waitDones(t, rec, 2) {
		switch info.Outcome {
		case selector.OutcomeCanceled:
			canceled++
		case selector.OutcomeSuccess:
			success++
		}
	}
	if canceled != 1 || success != 1 {
		t.Fatalf("dones = %+v, want one canceled loser and one success", rec.doneList())
	}
}

// 同一个客户端上两层重试并存：Failover 管普通调用，DoPinned 管固定会话。会话内的一轮只打一次，
// 换节点完全由 DoPinned 重开一轮完成，不会在会话内再叠一层重试。
func TestFailoverAndDoPinnedComposeWithoutDoubleRetrying(t *testing.T) {
	broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, _ := newRecordingSelector(t, broken, healthy)
	client := mustSelectorClient(t, sel, WithMiddlewares(retryingFailover()))
	var trace roundTrace

	value, err := DoPinned(t.Context(), PinRetryOptions{}, func(ctx context.Context, session *PinSession) (string, error) {
		resp, err := client.CallRaw(ctx, "eth_blockNumber", nil)
		trace.round(session, err)
		if err != nil {
			return "", err
		}
		return string(resp.Result), nil
	})
	if err != nil || value != `"n2"` {
		t.Fatalf("DoPinned = (%q, %v), want the healthy node's result", value, err)
	}
	if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "n2"}) {
		t.Fatalf("pinned nodes per round = %v, want n1 then n2", ids)
	}
	if hitsBroken.Load() != 1 || hitsHealthy.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want a single attempt per round", hitsBroken.Load(), hitsHealthy.Load())
	}

	// 不带会话的调用照常由 Failover 换节点。
	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want Failover to move the unpinned call", resp, err)
	}
	if hitsBroken.Load() != 2 || hitsHealthy.Load() != 2 {
		t.Fatalf("hits = n1:%d n2:%d, want the unpinned call to try both nodes", hitsBroken.Load(), hitsHealthy.Load())
	}
}

// spareCoolingBalancer 在候选集不含 n1 时（对冲分支排除了正在跑的主节点）以「全部限流冷却」失败，
// 否则返回第一个候选节点，用来模拟备用节点正在冷却。
type spareCoolingBalancer struct{}

// Pick 在候选集不含 n1 时返回限流冷却的选点失败，否则返回第一个候选节点与一个什么都不做的 done。
func (spareCoolingBalancer) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if nodes[0].ID() != "n1" {
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	}
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

// countingBranches 返回记下每次进入 next 的次数的 Call 中间件。放在 Hedge 内层时，它数的是实际
// 启动的分支数。
func countingBranches(branches *atomic.Int32) kratos.Middleware {
	return func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			branches.Add(1)
			return next(ctx, req)
		}
	}
}

// 对冲分支选不出节点（唯一的节点被它自己排除，或备用节点正在冷却）时，IsRetryable 对选点失败给出
// false：这只是没有备用节点，不能当成「确定性错误」去取消仍在健康节点上的主分支。
func TestHedgeKeepsTheSlowPrimaryWhenTheHedgeBranchHasNoSpareNode(t *testing.T) {
	tests := []struct {
		name      string
		spares    int
		balancer  selector.Balancer
		wantPicks int
	}{
		{"hedge branch excludes the only node", 0, pickFirstBalancer{}, 1},
		{"spare node is cooling down", 1, spareCoolingBalancer{}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			slow, hitsSlow := hangingNode(t, "n1", entered, release)
			nodes := []selector.Node{slow}
			var hitsHealthy *atomic.Int32
			if tt.spares == 1 {
				healthy, hits := staticNode(t, "n2", `"n2"`)
				nodes, hitsHealthy = append(nodes, healthy), hits
			}
			rec := &doneRecorder{inner: tt.balancer}
			sel := selector.NewDefaultSelector(rec)
			sel.Apply(nodes)
			var branches atomic.Int32
			client := mustSelectorClient(t, sel,
				WithMiddlewares(hedgingOnRetryable(20*time.Millisecond), countingBranches(&branches)))

			finished := make(chan error, 1)
			go func() {
				finished <- callRawErr(t.Context(), client, "eth_blockNumber", nil)
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the request never reached the primary node")
			}
			// 对冲延迟早已过去，对冲分支已经选点失败：主分支不能被取消，调用也不能提前以选点失败收场。
			select {
			case err := <-finished:
				t.Fatalf("the call finished with %v while the healthy primary was still in flight", err)
			case <-time.After(200 * time.Millisecond):
			}
			if got := branches.Load(); got != 2 {
				t.Fatalf("branches started = %d, want the primary and one hedge", got)
			}
			if got := len(rec.pickList()); got != tt.wantPicks {
				t.Fatalf("picks that reached the balancer = %d, want %d", got, tt.wantPicks)
			}
			close(release)
			select {
			case err := <-finished:
				if err != nil {
					t.Fatalf("the primary call failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the call did not finish after the primary answered")
			}
			if hitsSlow.Load() != 1 {
				t.Fatalf("the primary node was hit %d times, want 1", hitsSlow.Load())
			}
			if hitsHealthy != nil && hitsHealthy.Load() != 0 {
				t.Fatalf("the cooling node was hit %d times, want 0", hitsHealthy.Load())
			}
		})
	}
}

// 主分支自己就选不出节点（节点池为空）时立即返回：不启动对冲分支，也不等对冲延迟。
func TestHedgeReturnsAtOnceWhenNoNodeCanBeSelected(t *testing.T) {
	sel, _ := newRecordingSelector(t)
	var branches atomic.Int32
	client := mustSelectorClient(t, sel, WithMiddlewares(hedgingOnRetryable(time.Hour), countingBranches(&branches)))

	start := time.Now()
	err := callRawErr(t.Context(), client, "eth_blockNumber", nil)
	var unavailable *selector.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonEmptyPool {
		t.Fatalf("error = %v, want the structured empty-pool reason", err)
	}
	if branches.Load() != 1 {
		t.Fatalf("branches started = %d, want the primary only: a hedge branch could not select a node either", branches.Load())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("an unselectable primary must return at once, took %s", elapsed)
	}
}

// 对冲分支带回确定性错误时维持原有语义：立即取消仍在慢节点上的主分支并原样返回，不等它应答。
func TestHedgeDeterministicHedgeErrorStillCancelsThePrimaryAndReturnsAtOnce(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	slow, hitsSlow := hangingNode(t, "n1", entered, release)
	invalid, hitsInvalid := rpcErrorNode(t, "n2", -32602)
	sel, _ := newRecordingSelector(t, slow, invalid)
	client := mustSelectorClient(t, sel, WithMiddlewares(hedgingOnRetryable(20*time.Millisecond)))

	finished := make(chan error, 1)
	go func() { finished <- callRawErr(t.Context(), client, "eth_getBalance", nil) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the request never reached the primary node")
	}
	// release 还开着：调用只能是因为对冲分支的确定性错误而结束。
	select {
	case err := <-finished:
		var rpcErr *RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
			t.Fatalf("error = %v, want the hedge branch's -32602", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the deterministic hedge error did not end the call")
	}
	close(release)
	if hitsSlow.Load() != 1 || hitsInvalid.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want the primary and one hedge", hitsSlow.Load(), hitsInvalid.Load())
	}
}
