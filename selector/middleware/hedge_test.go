package middleware

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
)

func TestHedgeNonIdempotentStraightThrough(t *testing.T) {
	var calls atomic.Int32
	sentinel := errors.New("write error")
	h := Hedge(WithHedgeDelay(time.Millisecond))(func(ctx context.Context, _ any) (any, error) {
		if ctx == nil {
			t.Error("expected normalized non-nil ctx")
		}
		calls.Add(1)
		return nil, sentinel
	})
	if _, err := h(nil, nil); !errors.Is(err, sentinel) || calls.Load() != 1 {
		t.Fatalf("non-idempotent request must pass straight through: err=%v calls=%d", err, calls.Load())
	}
}

func TestHedgeExcludesRunningPrimaryAndCancelsSlowBranch(t *testing.T) {
	b := balancer.New(balancer.WithCircuitThreshold(1))
	sel := selector.NewDefaultSelector(b)
	n1, n2 := newTestNode(t, "n1"), newTestNode(t, "n2")
	sel.Apply([]selector.Node{n1, n2})

	primarySelected := make(chan string, 1)
	primaryCanceled := make(chan struct{})
	var mu sync.Mutex
	var pickedIDs []string

	mw := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(5*time.Millisecond),
		WithMaxHedges(1),
	)

	outer := &selector.Peer{}
	ctx := selector.NewPeerContext(context.Background(), outer)
	handler := mw(func(ctx context.Context, _ any) (any, error) {
		node, done, err := sel.Select(ctx, selector.WithOperation("eth_call"))
		if err != nil {
			return nil, err
		}
		mu.Lock()
		pickedIDs = append(pickedIDs, node.ID())
		first := len(pickedIDs) == 1
		mu.Unlock()

		if first {
			primarySelected <- node.ID()
			<-ctx.Done()
			done(ctx, selector.DoneInfo{Err: ctx.Err(), Outcome: selector.OutcomeCanceled})
			close(primaryCanceled)
			return nil, ctx.Err()
		}
		done(ctx, selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: time.Millisecond})
		return "winner:" + node.ID(), nil
	})

	got, err := handler(ctx, nil)
	if err != nil {
		t.Fatalf("hedge failed: %v", err)
	}
	primaryID := <-primarySelected
	select {
	case <-primaryCanceled:
	case <-time.After(time.Second):
		t.Fatal("primary slow branch was not canceled after hedge won")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(pickedIDs) != 2 || pickedIDs[0] == pickedIDs[1] {
		t.Fatalf("hedge branch must exclude running primary node: picked=%v", pickedIDs)
	}
	if outer.Node() == nil || outer.Node().ID() == primaryID || got != "winner:"+outer.Node().ID() {
		t.Fatalf("outer peer not updated to hedge winner: got=%v outer=%v primary=%s", got, outer.Node(), primaryID)
	}
	// 主分支因 OutcomeCanceled 退出，不得触发熔断。
	for _, snap := range b.Snapshot() {
		if snap.Circuit != balancer.CircuitClosed {
			t.Fatalf("canceled primary branch should not trip circuit: %+v", snap)
		}
	}
}

func TestHedgeEarlyPrimaryFailureAndAllFail(t *testing.T) {
	primaryErr := errors.New("primary failed")
	hedgeErr := errors.New("hedge failed")
	var calls atomic.Int32
	start := time.Now()
	h := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(time.Hour),
		WithMaxHedges(1),
	)(func(context.Context, any) (any, error) {
		if calls.Add(1) == 1 {
			return nil, primaryErr
		}
		return nil, hedgeErr
	})
	_, err := h(context.Background(), nil)
	if !errors.Is(err, primaryErr) || calls.Load() != 2 {
		t.Fatalf("expected immediate hedge and primaryErr preference, err=%v calls=%d", err, calls.Load())
	}
	if time.Since(start) > time.Second {
		t.Fatalf("early primary failure should not wait for 1h hedge delay")
	}
}

func TestHedgeSkipsHedgingInsidePinnedSession(t *testing.T) {
	tests := []struct {
		name string
		ctx  func() context.Context
	}{
		{"explicit pin", func() context.Context {
			return selector.WithContextOptions(context.Background(), selector.WithPin("n1"))
		}},
		{"pin guard without a node id", func() context.Context { return selector.WithPinGuard(nil) }},
		{"pin guard inherited by a derived context", func() context.Context {
			return selector.WithContextOptions(selector.WithPinGuard(context.Background()), selector.WithOperation("eth_call"))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			sentinel := errors.New("primary failed")
			h := Hedge(
				WithIsIdempotent(func(context.Context, any) bool { return true }),
				WithHedgeDelay(time.Hour),
				WithMaxHedges(1),
				// 即使把 sentinel 判成可对冲，Pin 会话里也不得启动第二个分支。
				WithShouldHedgeOnError(func(error) bool { return true }),
			)(func(context.Context, any) (any, error) {
				calls.Add(1)
				return nil, sentinel
			})
			start := time.Now()
			if _, err := h(tt.ctx(), nil); !errors.Is(err, sentinel) {
				t.Fatalf("err = %v, want %v passed straight through", err, sentinel)
			}
			if calls.Load() != 1 {
				t.Fatalf("pinned session must run exactly one branch, got %d", calls.Load())
			}
			if time.Since(start) > time.Second {
				t.Fatal("pinned session must not wait for the hedge delay")
			}
		})
	}
}

func TestHedgeShouldHedgeOnErrorStopsOnDeterministicError(t *testing.T) {
	revert := errors.New("execution reverted")
	// 主分支带确定性错误立即返回：默认行为会立刻对冲；设置判定后不得再启动分支。
	var calls atomic.Int32
	h := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(time.Hour),
		WithMaxHedges(1),
		WithShouldHedgeOnError(func(err error) bool { return !errors.Is(err, revert) }),
	)(func(ctx context.Context, _ any) (any, error) {
		if calls.Add(1) == 1 {
			return nil, revert
		}
		return "hedge", nil
	})
	start := time.Now()
	got, err := h(context.Background(), nil)
	if got != nil || !errors.Is(err, revert) {
		t.Fatalf("got=%v err=%v, want the deterministic revert returned as is", got, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("deterministic error must not launch a hedge branch, calls=%d", calls.Load())
	}
	if time.Since(start) > time.Second {
		t.Fatal("deterministic error must return without waiting for the hedge delay")
	}
}

func TestHedgeShouldHedgeOnErrorStillHedgesRetryableError(t *testing.T) {
	transient := errors.New("upstream 502")
	var calls atomic.Int32
	h := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(time.Hour),
		WithMaxHedges(1),
		WithShouldHedgeOnError(func(err error) bool { return errors.Is(err, transient) }),
	)(func(context.Context, any) (any, error) {
		if calls.Add(1) == 1 {
			return nil, transient
		}
		return "hedge", nil
	})
	got, err := h(context.Background(), nil)
	if err != nil || got != "hedge" || calls.Load() != 2 {
		t.Fatalf("got=%v err=%v calls=%d, want the hedge branch to win", got, err, calls.Load())
	}
}

func TestHedgeStopsOnPinnedNodeUnavailableWithoutShouldHedge(t *testing.T) {
	// 未设置 WithShouldHedgeOnError 时，Pin 被拦截也恒不对冲：换节点只会再次被拦截。
	var calls atomic.Int32
	pinnedErr := fmt.Errorf("%w: %w", selector.ErrPinnedNodeUnavailable, &selector.UnavailableError{Reason: selector.ReasonRateLimited})
	h := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(time.Millisecond),
		WithMaxHedges(1),
	)(func(context.Context, any) (any, error) {
		calls.Add(1)
		return nil, pinnedErr
	})
	if _, err := h(context.Background(), nil); !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		t.Fatalf("err = %v, want ErrPinnedNodeUnavailable passed straight through", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("ErrPinnedNodeUnavailable must not launch a hedge branch, calls=%d", calls.Load())
	}
}

func TestHedgeNilShouldHedgeOnErrorKeepsDefaultBehavior(t *testing.T) {
	// WithShouldHedgeOnError(nil) 等价于默认：主分支失败后立即对冲。
	var calls atomic.Int32
	h := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(time.Hour),
		WithMaxHedges(1),
		WithShouldHedgeOnError(nil),
	)(func(context.Context, any) (any, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("primary failed")
		}
		return "hedge", nil
	})
	got, err := h(context.Background(), nil)
	if err != nil || got != "hedge" || calls.Load() != 2 {
		t.Fatalf("got=%v err=%v calls=%d, want the default early hedge", got, err, calls.Load())
	}
}

func TestHedgeDeterministicHedgeErrorCancelsPrimaryAndUpdatesOuterPeer(t *testing.T) {
	sel := selector.NewDefaultSelector(balancer.New())
	sel.Apply([]selector.Node{newTestNode(t, "n1"), newTestNode(t, "n2")})
	revert := errors.New("execution reverted")

	primaryStarted := make(chan struct{})
	primaryCanceled := make(chan struct{})
	var calls atomic.Int32
	h := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(5*time.Millisecond),
		WithMaxHedges(1),
		WithShouldHedgeOnError(func(err error) bool { return !errors.Is(err, revert) }),
	)(func(ctx context.Context, _ any) (any, error) {
		if calls.Add(1) == 1 {
			// 主分支挂起模拟慢节点，直到被取消。
			close(primaryStarted)
			<-ctx.Done()
			close(primaryCanceled)
			return nil, ctx.Err()
		}
		// 对冲分支选到另一个节点，并带回确定性错误。
		node, _, err := sel.Select(ctx)
		if err != nil {
			return nil, err
		}
		return node.ID(), revert
	})

	outer := &selector.Peer{}
	ctx := selector.NewPeerContext(context.Background(), outer)
	start := time.Now()
	got, err := h(ctx, nil)
	if got != nil || !errors.Is(err, revert) || calls.Load() != 2 {
		t.Fatalf("got=%v err=%v calls=%d, want the hedge revert without further branches", got, err, calls.Load())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("deterministic hedge error must return immediately, took %s", elapsed)
	}
	select {
	case <-primaryCanceled:
	case <-time.After(time.Second):
		t.Fatal("the in-flight primary branch was not canceled")
	}
	if outer.Node() == nil || outer.Node().ID() == "" {
		t.Fatalf("outer peer = %v, want the branch that returned the deterministic error", outer.Node())
	}
}

// firstBalancer 总是返回第一个候选节点，让测试可以确定主分支选到谁。
type firstBalancer struct{}

// Pick 返回第一个候选节点与一个什么都不做的 done。
func (firstBalancer) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

// coolingSpares 在候选集不含 n1 时（对冲分支排除了正在跑的主节点）以「全部限流冷却」失败，否则
// 选第一个候选节点，用来模拟备用节点正在冷却。
type coolingSpares struct{}

// Pick 在候选集不含 n1 时返回限流冷却的选点失败，否则返回第一个候选节点。
func (coolingSpares) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if nodes[0].ID() != "n1" {
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	}
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

// 对冲分支选不出节点只说明没有备用节点：它既不能取消仍在途的主分支，也不能让调用以选点失败收场。
func TestHedgeKeepsTheSlowPrimaryWhenTheHedgeBranchCannotSelectANode(t *testing.T) {
	tests := []struct {
		name        string
		defaults    []selector.SelectOption
		nodeIDs     []string
		balancer    selector.Balancer
		wantReason  selector.UnavailableReason
		wantPinned  bool
		hedgeOnFail bool
	}{
		{name: "hedge branch excludes the only node", nodeIDs: []string{"n1"}, balancer: firstBalancer{},
			wantReason: selector.ReasonAllExcluded},
		{name: "spare node is cooling down", nodeIDs: []string{"n1", "n2"}, balancer: coolingSpares{},
			wantReason: selector.ReasonRateLimited},
		{name: "pinned node is excluded for the hedge branch", defaults: []selector.SelectOption{selector.WithPin("n1")},
			nodeIDs: []string{"n1", "n2"}, balancer: firstBalancer{}, wantPinned: true},
		// 未设置判定函数（默认行为）时同样不得取消主分支。
		{name: "default behavior without a predicate", nodeIDs: []string{"n1"}, balancer: firstBalancer{},
			wantReason: selector.ReasonAllExcluded, hedgeOnFail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sel := selector.NewDefaultSelector(tt.balancer, tt.defaults...)
			nodes := make([]selector.Node, 0, len(tt.nodeIDs))
			for _, id := range tt.nodeIDs {
				nodes = append(nodes, newTestNode(t, id))
			}
			sel.Apply(nodes)

			primaryStarted := make(chan struct{})
			release := make(chan struct{})
			spareFailed := make(chan error, 1)
			var calls atomic.Int32
			shouldHedge := WithShouldHedgeOnError(func(error) bool { return false })
			if tt.hedgeOnFail {
				// 显式传入 nil 选项与不设置等价。
				shouldHedge = WithShouldHedgeOnError(nil)
			}
			handler := Hedge(
				WithIsIdempotent(func(context.Context, any) bool { return true }),
				WithHedgeDelay(5*time.Millisecond),
				WithMaxHedges(1),
				shouldHedge,
			)(func(ctx context.Context, _ any) (any, error) {
				calls.Add(1)
				node, _, err := sel.Select(ctx, selector.WithOperation("eth_call"))
				if err != nil {
					// 对冲分支：选不出节点。
					spareFailed <- err
					return nil, err
				}
				// 主分支在一个健康的慢节点上，直到测试放行才成功。
				close(primaryStarted)
				select {
				case <-release:
				case <-ctx.Done():
				}
				return "winner:" + node.ID(), nil
			})

			type outcome struct {
				got any
				err error
			}
			done := make(chan outcome, 1)
			go func() {
				got, err := handler(context.Background(), nil)
				done <- outcome{got, err}
			}()
			select {
			case <-primaryStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("the primary branch never selected its node")
			}
			var spareErr error
			select {
			case spareErr = <-spareFailed:
			case <-time.After(5 * time.Second):
				t.Fatal("the hedge branch never ran")
			}
			var unavailable *selector.UnavailableError
			if tt.wantPinned {
				if !errors.Is(spareErr, selector.ErrPinnedNodeUnavailable) {
					t.Fatalf("hedge branch error = %v, want ErrPinnedNodeUnavailable", spareErr)
				}
			} else if !errors.As(spareErr, &unavailable) || unavailable.Reason != tt.wantReason {
				t.Fatalf("hedge branch error = %v, want the structured %v reason", spareErr, tt.wantReason)
			}
			// 对冲延迟早已过去：选点失败不能取消主分支，调用也不能提前以选点失败收场。
			select {
			case o := <-done:
				t.Fatalf("the call finished with (%v, %v) while the primary was still in flight", o.got, o.err)
			case <-time.After(100 * time.Millisecond):
			}
			close(release)
			select {
			case o := <-done:
				if o.err != nil || o.got != "winner:n1" {
					t.Fatalf("got=%v err=%v, want the slow primary to win", o.got, o.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the call did not finish after the primary was released")
			}
			if calls.Load() != 2 {
				t.Fatalf("branches ran = %d, want the primary and exactly one hedge", calls.Load())
			}
		})
	}
}

// 主分支自己就选不出节点时立即返回：不启动对冲分支（它同样选不出），也不等对冲延迟。
func TestHedgeReturnsAtOnceWhenThePrimaryCannotSelectANode(t *testing.T) {
	pickNothing := selector.WithFilter(func(context.Context, selector.PickRequest, []selector.Node) []selector.Node { return nil })
	tests := []struct {
		name        string
		defaults    []selector.SelectOption
		nodes       []string
		check       func(*testing.T, error)
		hedgeOnFail bool
	}{
		{name: "empty pool", check: func(t *testing.T, err error) {
			var unavailable *selector.UnavailableError
			if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonEmptyPool {
				t.Fatalf("err = %v, want the empty-pool reason", err)
			}
		}},
		{name: "all filtered", defaults: []selector.SelectOption{pickNothing}, nodes: []string{"n1"},
			check: func(t *testing.T, err error) {
				var unavailable *selector.UnavailableError
				if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonAllFiltered {
					t.Fatalf("err = %v, want the all-filtered reason", err)
				}
			}},
		{name: "pinned node is gone", defaults: []selector.SelectOption{selector.WithPin("gone")}, nodes: []string{"n1"},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
					t.Fatalf("err = %v, want ErrPinnedNodeUnavailable", err)
				}
			}},
		{name: "default behavior without a predicate", check: func(t *testing.T, err error) {
			if !errors.Is(err, selector.ErrNoAvailable) {
				t.Fatalf("err = %v, want the selection failure", err)
			}
		}, hedgeOnFail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sel := selector.NewDefaultSelector(firstBalancer{}, tt.defaults...)
			for _, id := range tt.nodes {
				sel.Apply([]selector.Node{newTestNode(t, id)})
			}
			shouldHedge := WithShouldHedgeOnError(func(error) bool { return false })
			if tt.hedgeOnFail {
				shouldHedge = WithShouldHedgeOnError(nil)
			}
			var calls atomic.Int32
			handler := Hedge(
				WithIsIdempotent(func(context.Context, any) bool { return true }),
				WithHedgeDelay(time.Hour),
				WithMaxHedges(1),
				shouldHedge,
			)(func(ctx context.Context, _ any) (any, error) {
				calls.Add(1)
				_, _, err := sel.Select(ctx, selector.WithOperation("eth_call"))
				return nil, err
			})

			start := time.Now()
			got, err := handler(context.Background(), nil)
			if got != nil {
				t.Fatalf("got = %v, want no value without a node", got)
			}
			tt.check(t, err)
			if calls.Load() != 1 {
				t.Fatalf("branches ran = %d, want the primary only: a hedge branch could not select a node either", calls.Load())
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("an unselectable primary must return at once, took %s", elapsed)
			}
		})
	}
}

// 对冲分支选不出节点、主分支随后也失败时，返回主分支的真实错误，而不是对冲分支的选点失败。
func TestHedgePrefersThePrimaryErrorWhenNoSpareNodeWasAvailable(t *testing.T) {
	sel := selector.NewDefaultSelector(firstBalancer{})
	sel.Apply([]selector.Node{newTestNode(t, "n1")})
	primaryErr := errors.New("upstream 502")
	spareFailed := make(chan struct{})
	var calls atomic.Int32
	handler := Hedge(
		WithIsIdempotent(func(context.Context, any) bool { return true }),
		WithHedgeDelay(5*time.Millisecond),
		WithMaxHedges(1),
		WithShouldHedgeOnError(func(error) bool { return true }),
	)(func(ctx context.Context, _ any) (any, error) {
		calls.Add(1)
		if _, _, err := sel.Select(ctx, selector.WithOperation("eth_call")); err != nil {
			close(spareFailed)
			return nil, err
		}
		<-spareFailed
		return nil, primaryErr
	})

	got, err := handler(context.Background(), nil)
	if got != nil || !errors.Is(err, primaryErr) || errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("got=%v err=%v, want the primary's own error rather than the hedge branch's selection failure", got, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("branches ran = %d, want the primary and exactly one hedge", calls.Load())
	}
}
