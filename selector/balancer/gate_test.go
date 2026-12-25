package balancer

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

func TestChainCandidateGatesNilSingleOrderShortCircuitAndSnapshotSafety(t *testing.T) {
	if got := ChainCandidateGates(); got != nil {
		t.Fatal("ChainCandidateGates() = non-nil, want nil")
	}
	if got := ChainCandidateGates(nil, nil); got != nil {
		t.Fatal("ChainCandidateGates(nil, nil) = non-nil, want nil")
	}

	var singleCalls int
	single := func(_ context.Context, _ selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		singleCalls++
		return candidates, nil
	}
	only := ChainCandidateGates(nil, single, nil)
	if only == nil {
		t.Fatal("single non-nil gate returned nil")
	}
	views := []NodeView{{Node: testNode(t, "a")}, {Node: testNode(t, "b")}, {Node: testNode(t, "c")}}
	if out, err := only(context.Background(), selector.PickRequest{}, views); err != nil || len(out) != 3 || singleCalls != 1 {
		t.Fatalf("single gate = (len=%d, err=%v, calls=%d), want (3, nil, 1)", len(out), err, singleCalls)
	}

	// 按顺序执行、跳过 nil，且构造后修改入参切片不影响已生成的组合门禁。
	var order []string
	dropC := func(_ context.Context, _ selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		order = append(order, "dropC")
		return candidates[:2], nil
	}
	dropB := func(_ context.Context, _ selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		order = append(order, "dropB")
		return candidates[:1], nil
	}
	input := []CandidateGate{nil, dropC, nil, dropB}
	chained := ChainCandidateGates(input...)
	input[1] = nil
	out, err := chained(context.Background(), selector.PickRequest{}, views)
	if err != nil || len(out) != 1 || out[0].Node.ID() != "a" || !slices.Equal(order, []string{"dropC", "dropB"}) {
		t.Fatalf("chained = (out=%+v, err=%v, order=%v), want [a], nil, [dropC dropB]", out, err, order)
	}

	// 返回非 nil 错误时立即短路，保留原始 *UnavailableError。
	var neverCalled bool
	customErr := &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: 2 * time.Second, Detail: "custom"}
	failGate := func(context.Context, selector.PickRequest, []NodeView) ([]NodeView, *selector.UnavailableError) {
		return nil, customErr
	}
	tailGate := func(_ context.Context, _ selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		neverCalled = true
		return candidates, nil
	}
	out, err = ChainCandidateGates(failGate, tailGate)(context.Background(), selector.PickRequest{}, views)
	if len(out) != 0 || err != customErr || neverCalled {
		t.Fatalf("error short-circuit = (out=%v, err=%v, tail=%t), want (nil, customErr, false)", out, err, neverCalled)
	}

	// 返回空切片但 err == nil 时立即短路并补齐 ReasonAllFiltered。
	emptyGate := func(context.Context, selector.PickRequest, []NodeView) ([]NodeView, *selector.UnavailableError) {
		return nil, nil
	}
	out, err = ChainCandidateGates(emptyGate, tailGate)(context.Background(), selector.PickRequest{}, views)
	if len(out) != 0 || err == nil || err.Reason != selector.ReasonAllFiltered || neverCalled {
		t.Fatalf("empty short-circuit = (out=%v, err=%v, tail=%t), want (nil, ReasonAllFiltered, false)", out, err, neverCalled)
	}
}

// 端到端验证推荐组合：单个 Balancer 上经 ChainCandidateGates 把 NewWatermarkGate 排在自定义分层门禁之前。
// 正常时免费节点优先（即使付费节点更快）；免费节点整体相对付费节点滞后超过 MaxLag 时自动切流付费节点；
// 经 WithPin + BypassKey 探活并以 OutcomeObserved 回灌刷新水位后，流量自动切回免费节点。
func TestChainCandidateGatesCrossTierWatermarkAndCustomTierGate(t *testing.T) {
	observedKey := selector.NewAttrKey[uint64]("observed_height")
	minKey := selector.NewAttrKey[uint64]("min_height")
	bypassKey := selector.NewAttrKey[bool]("bypass_watermark")

	tierOf := func(n selector.Node) int {
		if n.Metadata()["tier"] == "paid" {
			return 1
		}
		return 0
	}
	// 下游按需自写的最小分层门禁：在已通过水位门禁的候选中只保留最小非空层级。
	tierGate := func(_ context.Context, _ selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		minTier := tierOf(candidates[0].Node)
		for _, c := range candidates[1:] {
			if tier := tierOf(c.Node); tier < minTier {
				minTier = tier
			}
		}
		kept := make([]NodeView, 0, len(candidates))
		for _, c := range candidates {
			if tierOf(c.Node) == minTier {
				kept = append(kept, c)
			}
		}
		return kept, nil
	}

	b, _ := frozenBalancer(
		WithStateUpdater(func(prev any, _ string, info selector.DoneInfo) any {
			if h, ok := selector.GetAttr(info.Attrs, observedKey); ok {
				return h
			}
			return prev
		}),
		WithCandidateGate(ChainCandidateGates(
			NewWatermarkGate(WatermarkGateConfig{
				AttrKey:       minKey,
				BypassKey:     bypassKey,
				Read:          func(v NodeView) (uint64, bool) { h, ok := v.CustomState.(uint64); return h, ok },
				MaxLag:        3,
				UnknownPolicy: UnknownReject,
			}),
			tierGate,
		)),
	)
	sel := selector.NewDefaultSelector(b)
	free1 := testNode(t, "free-1", selector.WithMetadata(map[string]string{"tier": "free"}))
	free2 := testNode(t, "free-2", selector.WithMetadata(map[string]string{"tier": "free"}))
	paid1 := testNode(t, "paid-1", selector.WithMetadata(map[string]string{"tier": "paid"}))
	sel.Apply([]selector.Node{free1, free2, paid1})

	// 付费节点明显更快（10ms vs 30ms），验证正常情况下分层门禁仍拦住付费节点。
	b.Report(context.Background(), "free-1", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 30 * time.Millisecond})
	b.Report(context.Background(), "free-2", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 30 * time.Millisecond})
	b.Report(context.Background(), "paid-1", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	reportHeight := func(id string, h uint64) {
		sel.Report(context.Background(), id, "eth_blockNumber", selector.DoneInfo{
			Outcome: selector.OutcomeObserved,
			Attrs:   selector.NewAttrs(observedKey.Value(h)),
		})
	}

	// 1. 全部在 109：虽然 paid-1 延迟更低，仍优先选免费节点。
	reportHeight("free-1", 109)
	reportHeight("free-2", 109)
	reportHeight("paid-1", 109)
	picked, done, err := sel.Select(context.Background(), selector.WithOperation("eth_call"))
	if err != nil || tierOf(picked) != 0 {
		t.Fatalf("healthy pool picked (%v, %v), want a free tier-0 node", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 30 * time.Millisecond})

	// 2. 免费节点整体停在 100，付费节点推进到 109：WatermarkGate 看到全局最高 109，踢掉免费层，自动切流 paid-1。
	reportHeight("free-1", 100)
	reportHeight("free-2", 100)
	reportHeight("paid-1", 109)
	picked, done, err = sel.Select(context.Background(), selector.WithOperation("eth_call"))
	if err != nil || picked.ID() != "paid-1" {
		t.Fatalf("lagging free tier picked (%v, %v), want overflow to paid-1", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})

	// 3. free-1 链上追回后，定向探活经 WithPin + BypassKey 放行（即使带目标水位要求）并以 OutcomeObserved 回灌 109，流量立刻切回 free-1。
	if _, _, err := sel.Select(context.Background(), selector.WithPin("free-1"), selector.WithAttr(minKey, 109)); !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		t.Fatalf("pinned lagging free-1 without bypass = %v, want ErrPinnedNodeUnavailable", err)
	}
	probed, done, err := sel.Select(context.Background(), selector.WithPin("free-1"), selector.WithAttr(minKey, 109), selector.WithAttr(bypassKey, true))
	if err != nil || probed.ID() != "free-1" {
		t.Fatalf("bypassed probe picked (%v, %v), want free-1", probed, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeObserved, Attrs: selector.NewAttrs(observedKey.Value(109))})

	picked, done, err = sel.Select(context.Background(), selector.WithOperation("eth_call"))
	if err != nil || picked.ID() != "free-1" {
		t.Fatalf("recovered pool picked (%v, %v), want free-1 back in tier 0", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 30 * time.Millisecond})
}
