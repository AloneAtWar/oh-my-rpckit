package balancer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

type tierStub struct {
	errs     []error
	applied  bool
	reported bool
}

func (s *tierStub) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if len(s.errs) == 0 {
		return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
	}
	e := s.errs[0]
	s.errs = s.errs[1:]
	return nil, nil, e
}

func (s *tierStub) Apply([]selector.Node)                                     { s.applied = true }
func (s *tierStub) Report(context.Context, string, string, selector.DoneInfo) { s.reported = true }

func TestTieredBalancerOverflowAndAggregation(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	inner := New(WithClock(func() time.Time { return now }), WithCircuitThreshold(1), WithCircuitOpenDuration(30*time.Second))
	tierFn := func(n selector.Node) int {
		if n.Metadata()["tier"] == "paid" {
			return 1
		}
		return 0
	}
	var fallbacks [][2]int
	tiered := NewTiered(inner, tierFn, WithOnTierFallback(func(_ selector.PickRequest, from, to int, _ error) {
		fallbacks = append(fallbacks, [2]int{from, to})
	}))
	sel := selector.NewDefaultSelector(tiered)

	freeNode := testNode(t, "free-1", selector.WithMetadata(map[string]string{"tier": "free"}))
	paidNode := testNode(t, "paid-1", selector.WithMetadata(map[string]string{"tier": "paid"}))
	sel.Apply([]selector.Node{freeNode, paidNode})

	// 正常优先选中 Tier 0。
	picked, done, err := sel.Select(context.Background(), selector.WithOperation("eth_call"))
	if err != nil || picked.ID() != "free-1" {
		t.Fatalf("expected free-1, got node=%v err=%v", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeRateLimited, RetryAfter: 5 * time.Second})

	// Tier 0 冷却后无缝溢流至 Tier 1，并触发 OnTierFallback(0 -> 1)。
	picked, done, err = sel.Select(context.Background(), selector.WithOperation("eth_call"))
	if err != nil || picked.ID() != "paid-1" {
		t.Fatalf("expected overflow to paid-1, got node=%v err=%v", picked, err)
	}
	if len(fallbacks) != 1 || fallbacks[0] != [2]int{0, 1} {
		t.Fatalf("unexpected fallbacks: %+v", fallbacks)
	}
	// Tier 1 熔断后，跨层聚合应保留 Tier 0 的 ReasonRateLimited(5s) 而非 Tier 1 的 ReasonCircuitOpen。
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	_, _, err = sel.Select(context.Background(), selector.WithOperation("eth_call"))
	var u *selector.UnavailableError
	if !errors.As(err, &u) || u.Reason != selector.ReasonRateLimited || u.RetryAfter != 5*time.Second {
		t.Fatalf("expected aggregated ReasonRateLimited(5s), got %v", err)
	}
}

func TestTieredBalancerAggregateCopiesWithoutMutation(t *testing.T) {
	a, b := testNode(t, "a"), testNode(t, "b")
	first := &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: 3 * time.Second}
	second := &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: time.Second}
	stub := &tierStub{errs: []error{first, second}}
	tier := NewTiered(stub, func(n selector.Node) int {
		if n.ID() == "a" {
			return 0
		}
		return 1
	})
	tier.Apply([]selector.Node{a, b})
	tier.Report(context.Background(), "a", "", selector.DoneInfo{})
	if !stub.applied || !stub.reported {
		t.Fatal("Apply/Report forwarding failed")
	}
	_, _, err := tier.Pick(context.Background(), selector.PickRequest{}, []selector.Node{a, b})
	var u *selector.UnavailableError
	if !errors.As(err, &u) || u.RetryAfter != time.Second {
		t.Fatalf("expected min RetryAfter=1s, got %v", err)
	}
	if first.RetryAfter != 3*time.Second {
		t.Fatalf("aggregateUnavailable must not mutate original error pointer: got %v", first.RetryAfter)
	}
}

func TestTieredBalancerStopsOnNonUnavailableCancelAndNil(t *testing.T) {
	tier := NewTiered(nil, nil)
	if _, _, err := tier.Pick(context.Background(), selector.PickRequest{}, nil); !errors.Is(err, errNilTieredBalancer) {
		t.Fatalf("expected errNilTieredBalancer, got %v", err)
	}

	sentinel := errors.New("config error")
	stub := &tierStub{errs: []error{sentinel}}
	var fallbackCalled bool
	tier = NewTiered(stub, func(n selector.Node) int {
		if n.ID() == "a" {
			return 0
		}
		return 1
	}, WithOnTierFallback(func(selector.PickRequest, int, int, error) { fallbackCalled = true }))
	if _, _, err := tier.Pick(context.Background(), selector.PickRequest{}, []selector.Node{testNode(t, "a"), testNode(t, "b")}); !errors.Is(err, sentinel) || fallbackCalled {
		t.Fatalf("non-ErrNoAvailable must not overflow: err=%v fallback=%v", err, fallbackCalled)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stub2 := &tierStub{errs: []error{&selector.UnavailableError{Reason: selector.ReasonRateLimited}}}
	tier2 := NewTiered(stub2, func(n selector.Node) int {
		if n.ID() == "a" {
			return 0
		}
		return 1
	}, WithOnTierFallback(func(selector.PickRequest, int, int, error) { fallbackCalled = true }))
	if _, _, err := tier2.Pick(ctx, selector.PickRequest{}, []selector.Node{testNode(t, "a"), testNode(t, "b")}); err == nil || fallbackCalled {
		t.Fatalf("canceled ctx must not overflow: err=%v fallback=%v", err, fallbackCalled)
	}
}

// Report 原样转发 Operation：空 Operation 经 TieredBalancer 到达内部的 *Balancer 时仍是节点级反馈，
// 非空 Operation 仍是 Operation 级的。
func TestTieredBalancerForwardsNodeLevelReports(t *testing.T) {
	inner, _ := frozenBalancer(WithCircuitThreshold(2))
	tier := NewTiered(inner, nil)

	tier.Report(context.Background(), "a", "", nodeFault)
	tier.Report(context.Background(), "b", "eth_call", nodeFault)
	if a, b := nodeSnapshotOf(t, inner, "a"), nodeSnapshotOf(t, inner, "b"); a.NodeFaults != 1 || a.ConsecutiveFailures != 0 || b.NodeFaults != 0 || b.ConsecutiveFailures != 1 {
		t.Fatalf("a = %+v, b = %+v, want the empty op recorded on the node and eth_call on the operation", a, b)
	}
	tier.Report(context.Background(), "a", "", nodeFault)
	if got := nodeSnapshotOf(t, inner, "a"); got.Circuit != CircuitOpen || got.NodePenalty != 2 {
		t.Fatalf("node a = %+v, want the forwarded node-level reports to trip the inner balancer", got)
	}
}
