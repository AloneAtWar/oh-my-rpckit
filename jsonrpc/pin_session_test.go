package jsonrpc

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// roundTrace 记录 DoPinned 每一轮传给 fn 的会话与那一轮 fn 返回的错误。
type roundTrace struct {
	sessions []*PinSession
	errs     []error
}

// round 在一轮结束时记下 session 与 fn 返回的 err。
func (t *roundTrace) round(session *PinSession, err error) {
	t.sessions = append(t.sessions, session)
	t.errs = append(t.errs, err)
}

// pinnedIDs 返回每一轮最终 Pin 的节点 ID，那一轮没有用到节点时是空串。
func (t *roundTrace) pinnedIDs() []string {
	ids := make([]string, 0, len(t.sessions))
	for _, session := range t.sessions {
		ids = append(ids, session.NodeID())
	}
	return ids
}

// coolingBalancer 让前 failures 次 Pick 以「全部节点限流冷却」失败，之后选第一个候选节点，用来模拟
// 换节点或稍后重试有意义的选点失败。
type coolingBalancer struct {
	failures int32
	picks    atomic.Int32
}

// Pick 按脚本以限流冷却失败，或返回第一个候选节点与一个什么都不做的 done。
func (b *coolingBalancer) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if b.picks.Add(1) <= b.failures {
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	}
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

// excludeList 返回至今每次 Pick 收到的 Exclude 组成的列表。Exclude 在到达 Balancer 之前就已生效：
// 候选集被排空的那次选点根本不会到达 Balancer，因此不会出现在这里。
func excludeList(rec *doneRecorder) [][]string {
	picks := rec.pickList()
	excludes := make([][]string, 0, len(picks))
	for _, pick := range picks {
		excludes = append(excludes, pick.Exclude)
	}
	return excludes
}

// excludesEqual 报告 got 是否依次等于 want（nil 与空切片视为相等）。
func excludesEqual(got [][]string, want ...[]string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			return false
		}
	}
	return true
}

func TestPinSessionStartsUnboundAndKeepsItsFirstNode(t *testing.T) {
	var nilSession *PinSession
	if nilSession.NodeID() != "" || NewPinSession().NodeID() != "" {
		t.Fatal("a session that has not selected yet must report no node")
	}
	nilSession.setNodeID("n1")
	session := NewPinSession()
	session.setNodeID("n1")
	session.setNodeID("n2")
	session.setNodeID("")
	if session.NodeID() != "n1" {
		t.Fatalf("session node = %q, want the first node n1", session.NodeID())
	}
}

func TestWithPinSessionMarksTheContextAsPinned(t *testing.T) {
	session := NewPinSession()
	ctx := WithPinSession(t.Context(), session)
	if got, ok := PinSessionFromContext(ctx); !ok || got != session {
		t.Fatalf("PinSessionFromContext = (%v, %t), want the session", got, ok)
	}
	// 会话还没有具体节点：只打守卫，不 Pin 任何节点 ID。
	if !selector.IsPinnedContext(ctx) || selector.ContextPinNodeID(ctx) != "" {
		t.Fatalf("a pin session must set the guard without pinning a concrete node: pinned=%t node=%q",
			selector.IsPinnedContext(ctx), selector.ContextPinNodeID(ctx))
	}
	// s 为 nil 时只打守卫，取出来是 nil 与 false。
	if got, ok := PinSessionFromContext(WithPinSession(t.Context(), nil)); ok || got != nil {
		t.Fatalf("PinSessionFromContext = (%v, %t), want no session", got, ok)
	}
	if _, ok := PinSessionFromContext(nil); ok {
		t.Fatal("a nil context must not carry a session")
	}
	if _, ok := PinSessionFromContext(t.Context()); ok {
		t.Fatal("a plain context must not carry a session")
	}
	if got, ok := PinSessionFromContext(WithPinSession(nil, session)); !ok || got != session {
		t.Fatalf("PinSessionFromContext = (%v, %t), want the session also with a nil parent context", got, ok)
	}
}

func TestDoPinnedReopensANewSessionOnAnotherNodeAfterAFailedRound(t *testing.T) {
	broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	third, hitsThird := staticNode(t, "n3", `"n3"`)
	sel, rec := newRecordingSelector(t, broken, healthy, third)
	client := mustSelectorClient(t, sel)
	// 调用方自己的 Exclude：整段调用都不碰 n3。
	ctx := selector.WithContextOptions(t.Context(), selector.WithExclude("n3"))
	var trace roundTrace

	value, err := DoPinned(ctx, PinRetryOptions{}, func(ctx context.Context, session *PinSession) (string, error) {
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
	// 每一轮都是一个新会话：第一轮 Pin 在坏节点上，第二轮换到了别的节点。
	if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "n2"}) {
		t.Fatalf("pinned nodes per round = %v, want n1 then n2", ids)
	}
	if len(trace.sessions) != 2 || trace.sessions[0] == trace.sessions[1] {
		t.Fatalf("sessions = %v, want a fresh session per round", trace.sessions)
	}
	// 本地排除集只作用于传给 fn 的 ctx，并追加在调用方自己的 Exclude 之后。
	if excludes := excludeList(rec); !excludesEqual(excludes, []string{"n3"}, []string{"n3", "n1"}) {
		t.Fatalf("excludes per selection = %v, want the caller's exclude kept and the failed node added after it", excludes)
	}
	if hitsBroken.Load() != 1 || hitsHealthy.Load() != 1 || hitsThird.Load() != 0 {
		t.Fatalf("hits = n1:%d n2:%d n3:%d, want one attempt on n1 and n2 each", hitsBroken.Load(), hitsHealthy.Load(), hitsThird.Load())
	}
}

func TestDoPinnedStopsAfterMaxAttemptsWithoutWaitingAfterTheLast(t *testing.T) {
	tests := []struct {
		name        string
		maxAttempts int
		wantRounds  int
		wantWaits   []int
	}{
		{"zero value means three attempts", 0, 3, []int{0, 1}},
		{"negative means three attempts", -1, 3, []int{0, 1}},
		{"explicit attempt count is honored", 2, 2, []int{0}},
		{"a single attempt never waits", 1, 1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var nodes []selector.Node
			for _, id := range []string{"n1", "n2", "n3"} {
				node, _ := statusNode(t, id, http.StatusBadGateway)
				nodes = append(nodes, node)
			}
			sel, _ := newRecordingSelector(t, nodes...)
			client := mustSelectorClient(t, sel)
			var trace roundTrace
			var waits []int

			_, err := DoPinned(t.Context(), PinRetryOptions{
				MaxAttempts: tt.maxAttempts,
				Backoff:     func(attempt int) time.Duration { waits = append(waits, attempt); return 0 },
			}, func(ctx context.Context, session *PinSession) (struct{}, error) {
				_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
				trace.round(session, err)
				return struct{}{}, err
			})
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadGateway {
				t.Fatalf("error = %v, want the last round's 502", err)
			}
			if len(trace.sessions) != tt.wantRounds {
				t.Fatalf("rounds = %d, want %d", len(trace.sessions), tt.wantRounds)
			}
			// 每一轮都换一个还没有失败过的节点。
			if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "n2", "n3"}[:tt.wantRounds]) {
				t.Fatalf("pinned nodes per round = %v, want a different node per round", ids)
			}
			// 轮间等待发生在两次失败的尝试之间，最后一轮失败后不再等待；attempt 从 0 起。
			if !slices.Equal(waits, tt.wantWaits) {
				t.Fatalf("backoff calls = %v, want %v", waits, tt.wantWaits)
			}
		})
	}
}

func TestDoPinnedStopsImmediatelyOnANonRetryableError(t *testing.T) {
	invalid, hitsInvalid := rpcErrorNode(t, "n1", -32602)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, _ := newRecordingSelector(t, invalid, healthy)
	client := mustSelectorClient(t, sel)
	var rounds, waits int

	_, err := DoPinned(t.Context(), PinRetryOptions{Backoff: func(int) time.Duration { waits++; return 0 }},
		func(ctx context.Context, _ *PinSession) (struct{}, error) {
			rounds++
			_, err := client.CallRaw(ctx, "eth_getBalance", nil)
			return struct{}{}, err
		})
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("error = %v, want the node's -32602", err)
	}
	// 换节点重试改变不了参数非法的事实：一轮都不多重开，也不等待。
	if rounds != 1 || waits != 0 || hitsInvalid.Load() != 1 || hitsHealthy.Load() != 0 {
		t.Fatalf("rounds=%d waits=%d hits=n1:%d n2:%d, want a single round with no wait", rounds, waits, hitsInvalid.Load(), hitsHealthy.Load())
	}
}

func TestDoPinnedShouldRetryDecidesForErrorsTheClientDidNotClassify(t *testing.T) {
	n1, hits1 := staticNode(t, "n1", `"n1"`)
	n2, hits2 := staticNode(t, "n2", `"n2"`)
	sel, _ := newRecordingSelector(t, n1, n2)
	client := mustSelectorClient(t, sel)
	// fn 自己的业务错误没有经过客户端分类。
	appErr := errors.New("transient application failure")
	var trace roundTrace
	fn := func(ctx context.Context, session *PinSession) (int, error) {
		resp, err := client.CallRaw(ctx, "eth_blockNumber", nil)
		trace.round(session, err)
		if err != nil {
			return 0, err
		}
		return len(resp.Result), appErr
	}

	// 默认判定是 IsRetryable：没有分类的错误不重试。
	_, err := DoPinned(t.Context(), PinRetryOptions{}, fn)
	if !errors.Is(err, appErr) || len(trace.sessions) != 1 {
		t.Fatalf("DoPinned = (%v, %d rounds), want the application error after a single round", err, len(trace.sessions))
	}

	// 调用方自己的判定可以让它重试：每一轮都换一个用过的节点。
	trace = roundTrace{}
	_, err = DoPinned(t.Context(), PinRetryOptions{MaxAttempts: 2, ShouldRetry: func(error) bool { return true }}, fn)
	if !errors.Is(err, appErr) {
		t.Fatalf("DoPinned = %v, want the application error", err)
	}
	if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "n2"}) {
		t.Fatalf("pinned nodes per round = %v, want a different node in each retried round", ids)
	}
	// 两次 DoPinned 合计：n1 两轮、n2 一轮。
	if hits1.Load() != 2 || hits2.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want the retried round on the other node", hits1.Load(), hits2.Load())
	}
}

// #57 的边界：本地排除集与调用方的 Exclude 一起把节点池排空（ReasonAllExcluded）时，只有本地确实
// 排除过节点的才清空本地排除集并立刻补跑；排空的那一轮没有发出请求，不占用尝试次数。单靠调用方的
// Exclude 就已排空的，补跑一轮也还是排空，必须立即返回。
func TestDoPinnedAllExcludedBoundary(t *testing.T) {
	retryAnything := func(error) bool { return true }

	t.Run("local exclusions are reset so the failed node gets another chance", func(t *testing.T) {
		flaky, hitsFlaky := scriptedNode(t, "n1", 1, `"n1"`)
		healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
		sel, rec := newRecordingSelector(t, flaky, healthy)
		client := mustSelectorClient(t, sel)
		// 调用方自己的 Exclude 把 n2 排除掉：本地再排除 n1 就没有节点可选了。
		ctx := selector.WithContextOptions(t.Context(), selector.WithExclude("n2"))
		var trace roundTrace

		// 只给两次尝试：排空的那一轮若算一次尝试，补跑的那一轮根本轮不到。
		value, err := DoPinned(ctx, PinRetryOptions{MaxAttempts: 2, ShouldRetry: retryAnything}, func(ctx context.Context, session *PinSession) (string, error) {
			resp, err := client.CallRaw(ctx, "eth_blockNumber", nil)
			trace.round(session, err)
			if err != nil {
				return "", err
			}
			return string(resp.Result), nil
		})
		if err != nil || value != `"n1"` {
			t.Fatalf("DoPinned = (%q, %v), want the fallback round to succeed on the recovered node", value, err)
		}
		// n1 失败 → 选点被排空（没有节点可 Pin）→ 清掉本地排除后回到 n1。
		var unavailable *selector.UnavailableError
		if len(trace.errs) != 3 || !errors.As(trace.errs[1], &unavailable) || unavailable.Reason != selector.ReasonAllExcluded || trace.errs[2] != nil {
			t.Fatalf("round errors = %v, want a failure, the all-excluded boundary, then success", trace.errs)
		}
		if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "", "n1"}) {
			t.Fatalf("pinned nodes per round = %v, want n1, none, n1", ids)
		}
		// 被排空的那次选点到不了 Balancer；补跑的那一轮只带着调用方自己的 Exclude。
		if excludes := excludeList(rec); !excludesEqual(excludes, []string{"n2"}, []string{"n2"}) {
			t.Fatalf("excludes per selection = %v, want the local exclusion dropped after the pool was emptied", excludes)
		}
		if hitsFlaky.Load() != 2 || hitsHealthy.Load() != 0 {
			t.Fatalf("hits = n1:%d n2:%d, want the failed node retried and the excluded node untouched", hitsFlaky.Load(), hitsHealthy.Load())
		}
	})

	t.Run("the caller's own exclude alone ends the loop immediately", func(t *testing.T) {
		n1, hits1 := staticNode(t, "n1", `"n1"`)
		n2, hits2 := staticNode(t, "n2", `"n2"`)
		sel, _ := newRecordingSelector(t, n1, n2)
		client := mustSelectorClient(t, sel)
		ctx := selector.WithContextOptions(t.Context(), selector.WithExclude("n1", "n2"))
		var rounds int

		// 即使调用方声明「任何错误都重试」，排空的也不是本地排除集：补跑一轮没有意义。
		_, err := DoPinned(ctx, PinRetryOptions{MaxAttempts: 5, ShouldRetry: retryAnything}, func(ctx context.Context, _ *PinSession) (struct{}, error) {
			rounds++
			_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
			return struct{}{}, err
		})
		var unavailable *selector.UnavailableError
		if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonAllExcluded {
			t.Fatalf("error = %v, want the structured all-excluded reason", err)
		}
		if rounds != 1 || hits1.Load() != 0 || hits2.Load() != 0 {
			t.Fatalf("rounds=%d hits=n1:%d n2:%d, want a single round that never reached a node", rounds, hits1.Load(), hits2.Load())
		}
	})

	// 两个节点都一直失败、预算是默认的三次：三次尝试都必须真的打出去，最后返回上游的真实错误。
	t.Run("every attempt of the budget is a real attempt on a two-node pool", func(t *testing.T) {
		n1, hits1 := statusNode(t, "n1", http.StatusBadGateway)
		n2, hits2 := statusNode(t, "n2", http.StatusBadGateway)
		sel, rec := newRecordingSelector(t, n1, n2)
		client := mustSelectorClient(t, sel)
		var trace roundTrace
		var waits []int

		_, err := DoPinned(t.Context(), PinRetryOptions{MaxAttempts: 3, Backoff: func(attempt int) time.Duration {
			waits = append(waits, attempt)
			return 0
		}}, func(ctx context.Context, session *PinSession) (struct{}, error) {
			_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
			trace.round(session, err)
			return struct{}{}, err
		})
		var httpErr *HTTPError
		var unavailable *selector.UnavailableError
		if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadGateway || errors.As(err, &unavailable) {
			t.Fatalf("error = %v, want the last attempt's real 502 rather than the all-excluded probe", err)
		}
		// n1 → n2 → 排空（没有请求发出）→ 清掉本地排除后按第三次尝试回到 n1。
		if len(trace.errs) != 4 || !errors.As(trace.errs[2], &unavailable) || unavailable.Reason != selector.ReasonAllExcluded {
			t.Fatalf("round errors = %v, want the third round to hit the all-excluded boundary", trace.errs)
		}
		if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "n2", "", "n1"}) {
			t.Fatalf("pinned nodes per round = %v, want n1, n2, none, then n1 again", ids)
		}
		// 被排空的那次选点到不了 Balancer：它只看到 n1、n2，然后是清空本地排除后的 n1。
		if excludes := excludeList(rec); !excludesEqual(excludes, nil, []string{"n1"}, nil) {
			t.Fatalf("excludes per selection = %v, want every node excluded once, then a clean slate", excludes)
		}
		// 等待只发生在两次真实尝试之间；排空的那一轮前后都不等。
		if !slices.Equal(waits, []int{0, 1}) {
			t.Fatalf("backoff calls = %v, want [0 1]", waits)
		}
		if hits1.Load() != 2 || hits2.Load() != 1 {
			t.Fatalf("hits = n1:%d n2:%d, want three real attempts", hits1.Load(), hits2.Load())
		}
	})

	t.Run("a one-node pool gets every attempt it was promised", func(t *testing.T) {
		only, hits := statusNode(t, "n1", http.StatusBadGateway)
		sel, _ := newRecordingSelector(t, only)
		client := mustSelectorClient(t, sel)
		var trace roundTrace

		_, err := DoPinned(t.Context(), PinRetryOptions{MaxAttempts: 2}, func(ctx context.Context, session *PinSession) (struct{}, error) {
			_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
			trace.round(session, err)
			return struct{}{}, err
		})
		var httpErr *HTTPError
		var unavailable *selector.UnavailableError
		if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadGateway || errors.As(err, &unavailable) {
			t.Fatalf("error = %v, want the second attempt's real 502 rather than the all-excluded probe", err)
		}
		if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "", "n1"}) {
			t.Fatalf("pinned nodes per round = %v, want n1, none, n1", ids)
		}
		if hits.Load() != 2 {
			t.Fatalf("n1 was hit %d times, want both promised attempts", hits.Load())
		}
	})
}

func TestDoPinnedDistinguishesSelectionFailuresThatRetryingCanFix(t *testing.T) {
	// 全部节点限流冷却：换节点或稍后重试有意义，选点失败的轮次不排除任何节点。
	t.Run("cooling nodes are retried without excluding anything", func(t *testing.T) {
		n1, hits := staticNode(t, "n1", `"n1"`)
		n2, _ := staticNode(t, "n2", `"n2"`)
		rec := &doneRecorder{inner: &coolingBalancer{failures: 2}}
		sel := selector.NewDefaultSelector(rec)
		sel.Apply([]selector.Node{n1, n2})
		client := mustSelectorClient(t, sel)
		var trace roundTrace

		_, err := DoPinned(t.Context(), PinRetryOptions{MaxAttempts: 5}, func(ctx context.Context, session *PinSession) (struct{}, error) {
			_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
			trace.round(session, err)
			return struct{}{}, err
		})
		if err != nil || len(trace.sessions) != 3 {
			t.Fatalf("DoPinned = (%v, %d rounds), want success on the third round", err, len(trace.sessions))
		}
		for _, excludes := range excludeList(rec) {
			if len(excludes) != 0 {
				t.Fatalf("a round that failed before selecting excluded nodes: %v", excludes)
			}
		}
		if hits.Load() != 1 {
			t.Fatalf("n1 was hit %d times, want 1", hits.Load())
		}
	})

	// 节点池为空、或没有节点满足过滤条件：换节点也选不出来，立即返回。
	tests := []struct {
		name   string
		reason selector.UnavailableReason
		ctx    func(*testing.T) context.Context
		nodes  int
	}{
		{"empty pool", selector.ReasonEmptyPool, func(t *testing.T) context.Context { return t.Context() }, 0},
		{"all filtered", selector.ReasonAllFiltered, func(t *testing.T) context.Context {
			return selector.WithContextOptions(t.Context(), selector.WithFilter(func(context.Context, selector.PickRequest, []selector.Node) []selector.Node {
				return nil
			}))
		}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var nodes []selector.Node
			for _, id := range []string{"n1", "n2"}[:tt.nodes] {
				node, _ := staticNode(t, id, `"`+id+`"`)
				nodes = append(nodes, node)
			}
			sel, _ := newRecordingSelector(t, nodes...)
			client := mustSelectorClient(t, sel)
			var rounds int

			_, err := DoPinned(tt.ctx(t), PinRetryOptions{MaxAttempts: 5, ShouldRetry: func(error) bool { return true }},
				func(ctx context.Context, _ *PinSession) (struct{}, error) {
					rounds++
					_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
					return struct{}{}, err
				})
			var unavailable *selector.UnavailableError
			if !errors.As(err, &unavailable) || unavailable.Reason != tt.reason {
				t.Fatalf("error = %v, want the structured %v reason", err, tt.reason)
			}
			if rounds != 1 {
				t.Fatalf("rounds = %d, want the loop to stop at once", rounds)
			}
		})
	}
}

func TestDoPinnedReopensWhenThePinnedNodeDisappears(t *testing.T) {
	n1, hits1 := staticNode(t, "n1", `"n1"`)
	n2, hits2 := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, n1, n2)
	client := mustSelectorClient(t, sel)
	var trace roundTrace

	value, err := DoPinned(t.Context(), PinRetryOptions{MaxAttempts: 3}, func(ctx context.Context, session *PinSession) (string, error) {
		first, err := client.CallRaw(ctx, "a", nil)
		if err != nil {
			trace.round(session, err)
			return "", err
		}
		if len(trace.sessions) == 0 {
			// 第一轮进行到一半，被 Pin 的节点下线：这个会话剩下的子调用不可能再成功。
			sel.Apply([]selector.Node{n2})
		}
		second, err := client.CallRaw(ctx, "b", nil)
		trace.round(session, err)
		if err != nil {
			return "", err
		}
		return string(first.Result) + "+" + string(second.Result), nil
	})
	if err != nil || value != `"n2"+"n2"` {
		t.Fatalf("DoPinned = (%q, %v), want the whole second round on the remaining node", value, err)
	}
	// 第一轮 Pin 在下线的节点上并以 ErrPinnedNodeUnavailable 结束，第二轮是新会话、新节点。
	if ids := trace.pinnedIDs(); !slices.Equal(ids, []string{"n1", "n2"}) {
		t.Fatalf("pinned nodes per round = %v, want n1 then n2", ids)
	}
	if excludes := excludeList(rec); !slices.Equal(excludes[len(excludes)-1], []string{"n1"}) {
		t.Fatalf("excludes per selection = %v, want the second round to skip the node that went away", excludes)
	}
	if hits1.Load() != 1 || hits2.Load() != 2 {
		t.Fatalf("hits = n1:%d n2:%d, want one request before the removal and both of the second round on n2", hits1.Load(), hits2.Load())
	}
}

func TestDoPinnedBackoffStopsWhenTheContextEnds(t *testing.T) {
	n1, _ := statusNode(t, "n1", http.StatusBadGateway)
	n2, _ := statusNode(t, "n2", http.StatusBadGateway)
	sel, _ := newRecordingSelector(t, n1, n2)
	client := mustSelectorClient(t, sel)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var rounds int

	done := make(chan error, 1)
	go func() {
		_, err := DoPinned(ctx, PinRetryOptions{
			MaxAttempts: 3,
			Backoff: func(int) time.Duration {
				// 等待刚开始 ctx 就结束：实现必须立即返回，而不是真等上一个小时。
				cancel()
				return time.Hour
			},
		}, func(ctx context.Context, _ *PinSession) (struct{}, error) {
			rounds++
			_, err := client.CallRaw(ctx, "eth_blockNumber", nil)
			return struct{}{}, err
		})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want the context error from the interrupted wait", err)
		}
		if rounds != 1 {
			t.Fatalf("rounds = %d, want no round after the interrupted wait", rounds)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DoPinned kept waiting after the context ended")
	}
}

func TestDoPinnedChecksTheContextBeforeEveryRoundAndToleratesNilInput(t *testing.T) {
	fn := func(ctx context.Context, session *PinSession) (int, error) {
		if ctx == nil {
			t.Error("fn got a nil context")
		}
		if got, ok := PinSessionFromContext(ctx); !ok || got != session || session == nil {
			t.Errorf("fn's context carries session %v (%t), want the round's session %v", got, ok, session)
		}
		return 7, nil
	}

	// 已经结束的 ctx：一轮都不开始，fn 一次都不调用。
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := DoPinned(canceled, PinRetryOptions{}, func(context.Context, *PinSession) (int, error) {
		t.Error("fn must not run once the context has ended")
		return 0, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the context error", err)
	}

	// ctx 为 nil 时按 context.Background 处理；fn 为 nil 时返回错误而不是 panic。
	if value, err := DoPinned(nil, PinRetryOptions{}, fn); err != nil || value != 7 {
		t.Fatalf("DoPinned(nil ctx) = (%d, %v), want (7, nil)", value, err)
	}
	if _, err := DoPinned[int](t.Context(), PinRetryOptions{}, nil); err == nil {
		t.Fatal("DoPinned with a nil function must fail")
	}
}
