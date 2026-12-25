package middleware

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
	kratos "github.com/go-kratos/kratos/v3/middleware"
)

var _ kratos.Middleware = Failover()

func newTestNode(t *testing.T, id string, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	n, err := selector.NewNode(id, "http", "http://"+id, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestFailoverExcludesFailedNodeAndVendorWithSelector(t *testing.T) {
	sel := selector.NewDefaultSelector(balancer.New())
	n1 := newTestNode(t, "a1", selector.WithMetadata(map[string]string{"vendor": "alchemy"}))
	n2 := newTestNode(t, "a2", selector.WithMetadata(map[string]string{"vendor": "alchemy"}))
	n3 := newTestNode(t, "q1", selector.WithMetadata(map[string]string{"vendor": "quicknode"}))
	sel.Apply([]selector.Node{n1, n2, n3})

	// 使用自定义 ExcludeFunc 排除同厂商节点，首轮选到 alchemy 失败后第二轮直接跳到 quicknode。
	transient := errors.New("upstream 502")
	var seen []string
	mw := Failover(
		WithMaxAttempts(3),
		WithShouldRetry(func(err error) bool { return errors.Is(err, transient) }),
		WithExcludeFunc(func(node selector.Node) []selector.SelectOption {
			vendor := node.Metadata()["vendor"]
			return []selector.SelectOption{
				selector.WithExclude(node.ID()),
				selector.WithFilter(selector.FilterFunc(func(cand selector.Node) bool {
					return cand.Metadata()["vendor"] != vendor
				})),
			}
		}),
	)

	outer := &selector.Peer{}
	ctx := selector.NewPeerContext(context.Background(), outer)
	handler := mw(func(ctx context.Context, _ any) (any, error) {
		node, done, err := sel.Select(ctx, selector.WithOperation("eth_call"))
		if err != nil {
			return nil, err
		}
		seen = append(seen, node.ID())
		if node.Metadata()["vendor"] == "alchemy" {
			done(ctx, selector.DoneInfo{Outcome: selector.OutcomeNodeError, Err: transient})
			return nil, transient
		}
		done(ctx, selector.DoneInfo{Outcome: selector.OutcomeSuccess})
		return node.ID(), nil
	})

	got, err := handler(ctx, nil)
	if err != nil || got != "q1" || outer.Node() == nil || outer.Node().ID() != "q1" {
		t.Fatalf("got=%v err=%v outer=%v seen=%v", got, err, outer.Node(), seen)
	}
	if len(seen) != 2 || seen[1] != "q1" {
		t.Fatalf("expected vendor failover to q1 on attempt 2, seen=%v", seen)
	}
}

func TestFailoverStopConditionsAndNoFinalSleep(t *testing.T) {
	stopErrs := []error{
		&selector.UnavailableError{Reason: selector.ReasonEmptyPool},
		&selector.UnavailableError{Reason: selector.ReasonAllFiltered},
		&selector.UnavailableError{Reason: selector.ReasonAllExcluded},
		selector.ErrPinnedNodeUnavailable,
	}
	for _, stopErr := range stopErrs {
		var calls, sleeps atomic.Int32
		h := Failover(
			WithMaxAttempts(3),
			WithAllExcludedPolicy(AllExcludedStop),
			WithFailoverSleep(func(context.Context, time.Duration) error { sleeps.Add(1); return nil }),
		)(func(context.Context, any) (any, error) {
			calls.Add(1)
			return nil, stopErr
		})
		if _, err := h(context.Background(), nil); !errors.Is(err, stopErr) || calls.Load() != 1 || sleeps.Load() != 0 {
			t.Fatalf("err=%v calls=%d sleeps=%d", err, calls.Load(), sleeps.Load())
		}
	}

	// 可重试错误耗尽 MaxAttempts 时，末次尝试失败后不得再 sleep。
	var sleeps atomic.Int32
	h := Failover(
		WithMaxAttempts(2),
		WithBackoff(func(int) time.Duration { return time.Second }),
		WithFailoverSleep(func(context.Context, time.Duration) error { sleeps.Add(1); return nil }),
	)(func(context.Context, any) (any, error) {
		return nil, &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	})
	if _, err := h(context.Background(), nil); err == nil || sleeps.Load() != 1 {
		t.Fatalf("expected exactly 1 sleep between 2 attempts, got err=%v sleeps=%d", err, sleeps.Load())
	}
}

func TestFailoverAllExcludedResetAndRateLimitBudget(t *testing.T) {
	sel := selector.NewDefaultSelector(balancer.New())
	only := newTestNode(t, "only")
	sel.Apply([]selector.Node{only})

	transient := errors.New("temporary")
	var attempts atomic.Int32
	h := Failover(
		WithMaxAttempts(4),
		WithShouldRetry(func(err error) bool { return errors.Is(err, transient) }),
		WithAllExcludedPolicy(AllExcludedResetAndRetry),
		WithFailoverSleep(func(context.Context, time.Duration) error { return nil }),
	)(func(ctx context.Context, _ any) (any, error) {
		n := attempts.Add(1)
		node, done, err := sel.Select(ctx)
		if err != nil {
			return nil, err
		}
		if n == 1 {
			done(ctx, selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable})
			return nil, transient
		}
		done(ctx, selector.DoneInfo{Outcome: selector.OutcomeSuccess})
		return node.ID(), nil
	})
	// 第 1 次命中 only 失败 -> 第 2 次 ReasonAllExcluded 触发清空 -> 第 3 次重选 only 成功。
	got, err := h(context.Background(), nil)
	if err != nil || got != "only" || attempts.Load() != 3 {
		t.Fatalf("got=%v err=%v attempts=%d", got, err, attempts.Load())
	}

	// RetryAfter 超过 ctx 剩余 deadline 时立即失败不空等。
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(5*time.Millisecond))
	defer cancel()
	var slept atomic.Bool
	h2 := Failover(
		WithMaxAttempts(2),
		WithMaxRetryAfter(time.Second),
		WithFailoverSleep(func(context.Context, time.Duration) error { slept.Store(true); return nil }),
	)(func(context.Context, any) (any, error) {
		return nil, &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	})
	if _, err := h2(ctx, nil); err == nil || slept.Load() {
		t.Fatalf("expected fast fail without sleep when RetryAfter > deadline, err=%v slept=%v", err, slept.Load())
	}

	// 睡眠期间 ctx 取消应返回 ctx.Err()。
	cancelCtx, cancel2 := context.WithCancel(context.Background())
	h3 := Failover(
		WithMaxAttempts(2),
		WithFailoverSleep(func(ctx context.Context, _ time.Duration) error {
			cancel2()
			return ctx.Err()
		}),
	)(func(context.Context, any) (any, error) {
		return nil, &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	})
	if _, err := h3(cancelCtx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestFailoverSkipsCrossNodeRetriesInsidePinnedSession(t *testing.T) {
	transient := errors.New("upstream 502")

	// 每个 case 都是一段绑定单节点的会话：子 RPC 经 context 固定节点，失败后由外层重开一轮。
	tests := []struct {
		name string
		ctx  func() context.Context
	}{
		{"explicit pin", func() context.Context {
			return selector.WithContextOptions(context.Background(), selector.WithPin("n1"))
		}},
		{"pin guard without a node id", func() context.Context { return selector.WithPinGuard(nil) }},
		{"pin guard inherited by a derived context", func() context.Context {
			return selector.WithContextOptions(selector.WithPinGuard(context.Background()), selector.WithExclude("n2"))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// 每个 case 用全新的 selector：上一个 case 回灌的错误会改变均衡器的打分。
			sel := selector.NewDefaultSelector(balancer.New())
			sel.Apply([]selector.Node{newTestNode(t, "n1"), newTestNode(t, "n2")})
			var calls, sleeps atomic.Int32
			// 即使把 ErrPinnedNodeUnavailable 也判成可重试，守卫也必须让 Failover 只跑一次。
			shouldRetry := func(err error) bool { return true }
			h := Failover(
				WithMaxAttempts(3),
				WithShouldRetry(shouldRetry),
				WithFailoverSleep(func(context.Context, time.Duration) error { sleeps.Add(1); return nil }),
			)(func(ctx context.Context, _ any) (any, error) {
				calls.Add(1)
				node, done, err := sel.Select(ctx, selector.WithOperation("eth_call"))
				if err != nil {
					return nil, err
				}
				done(ctx, selector.DoneInfo{Outcome: selector.OutcomeNodeError, Err: transient})
				// 带 Pin 的会话即使没有显式 Pin 节点，守卫也不会让第二次尝试跑到别的节点上。
				return node.ID(), transient
			})

			outer := &selector.Peer{}
			got, err := h(selector.NewPeerContext(tt.ctx(), outer), nil)
			if !errors.Is(err, transient) || errors.Is(err, selector.ErrPinnedNodeUnavailable) {
				t.Fatalf("err = %v, want the underlying %v intact and not ErrPinnedNodeUnavailable", err, transient)
			}
			if calls.Load() != 1 || sleeps.Load() != 0 {
				t.Fatalf("pinned session must run exactly one attempt without sleeping: calls=%d sleeps=%d", calls.Load(), sleeps.Load())
			}
			if node, _ := got.(string); node != "n1" {
				t.Fatalf("attempted node = %v, want n1", got)
			}
			if outer.Node() == nil || outer.Node().ID() != "n1" {
				t.Fatalf("outer peer = %v, want the attempted node n1", outer.Node())
			}
		})
	}
}

func TestFailoverOutsidePinnedSessionStillFailsOver(t *testing.T) {
	// 对照组：同样的失败与重试判定，普通 context 仍然排除失败节点换节点重试。
	sel := selector.NewDefaultSelector(balancer.New())
	sel.Apply([]selector.Node{newTestNode(t, "n1"), newTestNode(t, "n2")})
	transient := errors.New("upstream 502")
	always := func(error) bool { return true }
	var attempted []string
	h := Failover(
		WithMaxAttempts(2),
		WithShouldRetry(always),
		WithFailoverSleep(func(context.Context, time.Duration) error { return nil }),
	)(func(ctx context.Context, _ any) (any, error) {
		node, done, err := sel.Select(ctx, selector.WithOperation("eth_call"))
		if err != nil {
			return nil, err
		}
		attempted = append(attempted, node.ID())
		done(ctx, selector.DoneInfo{Outcome: selector.OutcomeNodeError, Err: transient})
		return nil, transient
	})

	outer := &selector.Peer{}
	_, err := h(selector.NewPeerContext(context.Background(), outer), nil)
	if !errors.Is(err, transient) {
		t.Fatalf("err = %v, want the last transient error", err)
	}
	if attempted == nil || len(attempted) != 2 || attempted[0] != "n1" || attempted[1] != "n2" {
		t.Fatalf("attempted = %v, want n1 then n2", attempted)
	}
	if outer.Node() == nil || outer.Node().ID() != "n2" {
		t.Fatalf("outer peer = %v, want the second node n2 after failing over", outer.Node())
	}
}

func TestFailoverPinnedSessionKeepsUnavailableErrorIntact(t *testing.T) {
	// Pin 的节点被 Exclude 拦截时，错误本身就是 ErrPinnedNodeUnavailable，守卫路径必须原样返回它，
	// 且不 sleep、不重试，调用方据 errors.Is 判定「重开一轮」。
	var calls, sleeps atomic.Int32
	h := Failover(
		WithMaxAttempts(3),
		WithAllExcludedPolicy(AllExcludedResetAndRetry),
		WithShouldRetry(func(error) bool { return true }),
		WithFailoverSleep(func(context.Context, time.Duration) error { sleeps.Add(1); return nil }),
	)(func(context.Context, any) (any, error) {
		calls.Add(1)
		return nil, fmt.Errorf("%w: %w", selector.ErrPinnedNodeUnavailable, &selector.UnavailableError{Reason: selector.ReasonAllExcluded})
	})

	ctx := selector.WithContextOptions(selector.WithPinGuard(context.Background()), selector.WithPin("gone"))
	_, err := h(ctx, nil)
	if !errors.Is(err, selector.ErrPinnedNodeUnavailable) || !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("err = %v, want ErrPinnedNodeUnavailable wrapping the unavailable reason", err)
	}
	if calls.Load() != 1 || sleeps.Load() != 0 {
		t.Fatalf("calls=%d sleeps=%d, want a single attempt without sleeping", calls.Load(), sleeps.Load())
	}
	if unavailableReason, ok := unavailableError(err); !ok || unavailableReason.Reason != selector.ReasonAllExcluded {
		t.Fatalf("the wrapped *UnavailableError must survive the bypass: %v", err)
	}
}
