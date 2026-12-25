package balancer

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

func TestWatermarkGateTargetLagOverflowAndUnknownPolicies(t *testing.T) {
	key := selector.NewAttrKey[uint64]("min_height")
	nodes := []NodeView{{Node: testNode(t, "a")}, {Node: testNode(t, "b")}, {Node: testNode(t, "c")}, {Node: testNode(t, "u")}}
	vals := map[string]uint64{"a": 100, "b": 90, "c": 96}
	read := func(v NodeView) (uint64, bool) { x, ok := vals[v.Node.ID()]; return x, ok }

	// 严格模式：拒绝未知节点 u、滞后超 5 的 b、以及低于目标 95 的节点。
	gate := NewWatermarkGate(WatermarkGateConfig{AttrKey: key, Read: read, MaxLag: 5, UnknownPolicy: UnknownReject})
	out, err := gate(context.Background(), selector.PickRequest{Attrs: selector.NewAttrs(key.Value(95))}, nodes)
	if err != nil || len(out) != 2 || out[0].Node.ID() != "a" || out[1].Node.ID() != "c" {
		t.Fatalf("unexpected filtered nodes: out=%+v err=%v", out, err)
	}

	// 全不满足目标返回 ReasonAllFiltered + Detail。
	out, err = gate(context.Background(), selector.PickRequest{Attrs: selector.NewAttrs(key.Value(200))}, nodes)
	if len(out) != 0 || err == nil || err.Reason != selector.ReasonAllFiltered || err.Detail == "" {
		t.Fatalf("expected ReasonAllFiltered with detail, got out=%v err=%v", out, err)
	}

	// math.MaxUint64 边界下不发生加法溢出。
	maxNodes := []NodeView{{Node: testNode(t, "hi")}, {Node: testNode(t, "lo")}}
	maxRead := func(v NodeView) (uint64, bool) {
		if v.Node.ID() == "hi" {
			return math.MaxUint64, true
		}
		return math.MaxUint64 - 10, true
	}
	maxGate := NewWatermarkGate(WatermarkGateConfig{Read: maxRead, MaxLag: 5, UnknownPolicy: UnknownReject})
	out, err = maxGate(context.Background(), selector.PickRequest{}, maxNodes)
	if err != nil || len(out) != 1 || out[0].Node.ID() != "hi" {
		t.Fatalf("MaxUint64 boundary failed: out=%+v err=%v", out, err)
	}

	// UnknownAllow 放行未知节点；Read == nil 安全透传。
	allow := NewWatermarkGate(WatermarkGateConfig{Read: func(NodeView) (uint64, bool) { return 0, false }, UnknownPolicy: UnknownAllow})
	if out, err = allow(context.Background(), selector.PickRequest{}, nodes); err != nil || len(out) != 4 {
		t.Fatalf("UnknownAllow failed: len=%d err=%v", len(out), err)
	}
	nilRead := NewWatermarkGate(WatermarkGateConfig{})
	if out, err = nilRead(context.Background(), selector.PickRequest{}, nodes); err != nil || len(out) != 4 {
		t.Fatalf("nil Read failed: len=%d err=%v", len(out), err)
	}
}

func TestWatermarkGateEndToEndWithDefaultSelector(t *testing.T) {
	observedKey := selector.NewAttrKey[uint64]("observed_height")
	minKey := selector.NewAttrKey[uint64]("min_height")

	b := New(
		WithStateUpdater(func(prev any, _ string, info selector.DoneInfo) any {
			if h, ok := selector.GetAttr(info.Attrs, observedKey); ok {
				return h
			}
			return prev
		}),
		WithCandidateGate(NewWatermarkGate(WatermarkGateConfig{
			AttrKey: minKey,
			Read: func(v NodeView) (uint64, bool) {
				h, ok := v.CustomState.(uint64)
				return h, ok
			},
			MaxLag:        5,
			UnknownPolicy: UnknownReject,
		})),
	)
	sel := selector.NewDefaultSelector(b)
	n1, n2 := testNode(t, "n1"), testNode(t, "n2")
	sel.Apply([]selector.Node{n1, n2})

	sel.Report(context.Background(), "n1", "", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Attrs: selector.NewAttrs(observedKey.Value(100))})
	sel.Report(context.Background(), "n2", "", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Attrs: selector.NewAttrs(observedKey.Value(110))})

	// 查 latest（不带 minKey）时，n1 落后 10 > MaxLag(5)，应只选 n2。
	picked, done, err := sel.Select(context.Background(), selector.WithOperation("eth_call"))
	if err != nil || picked.ID() != "n2" {
		t.Fatalf("expected freshest node n2, got node=%v err=%v", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess})

	// 查 120 高于所有节点，应报 ReasonAllFiltered。
	if _, _, err := sel.Select(context.Background(), selector.WithAttr(minKey, 120)); !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("expected ErrNoAvailable, got %v", err)
	}
}

func TestWatermarkGateBypassKeyUnblocksPinnedProbes(t *testing.T) {
	observedKey := selector.NewAttrKey[uint64]("observed_height")
	minKey := selector.NewAttrKey[uint64]("min_height")
	bypassKey := selector.NewAttrKey[bool]("bypass_watermark")

	b, _ := frozenBalancer(
		WithCircuitThreshold(1),
		WithStateUpdater(func(prev any, _ string, info selector.DoneInfo) any {
			if h, ok := selector.GetAttr(info.Attrs, observedKey); ok {
				return h
			}
			return prev
		}),
		WithCandidateGate(NewWatermarkGate(WatermarkGateConfig{
			AttrKey:       minKey,
			BypassKey:     bypassKey,
			Read:          func(v NodeView) (uint64, bool) { h, ok := v.CustomState.(uint64); return h, ok },
			MaxLag:        3,
			UnknownPolicy: UnknownReject,
		})),
	)
	sel := selector.NewDefaultSelector(b)
	n1, n2, n3 := testNode(t, "n1"), testNode(t, "n2"), testNode(t, "n3")
	sel.Apply([]selector.Node{n1, n2, n3})

	// n1 在 109，n2 未知水位，n3 处于熔断态。
	sel.Report(context.Background(), "n1", "", selector.DoneInfo{Outcome: selector.OutcomeObserved, Attrs: selector.NewAttrs(observedKey.Value(109))})
	sel.Report(context.Background(), "n3", "", selector.DoneInfo{Outcome: selector.OutcomeNodeError})

	// 不带 bypass（或 bypass=false）时，软 Pin 到未知水位节点 n2 会被水位门禁拦成 ErrPinnedNodeUnavailable。
	if _, _, err := sel.Select(context.Background(), selector.WithPin("n2")); !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		t.Fatalf("pinned unknown node without bypass = %v, want ErrPinnedNodeUnavailable", err)
	}
	if _, _, err := sel.Select(context.Background(), selector.WithPin("n2"), selector.WithAttr(bypassKey, false)); !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		t.Fatalf("pinned unknown node with bypass=false = %v, want ErrPinnedNodeUnavailable", err)
	}

	// 带 bypass=true 时（即使同时携带更高 target）放行定向探活；探活以 OutcomeObserved 回灌水位后 n2 自动恢复参与正常选点。
	picked, done, err := sel.Select(context.Background(), selector.WithPin("n2"), selector.WithAttr(bypassKey, true), selector.WithAttr(minKey, 200))
	if err != nil || picked.ID() != "n2" {
		t.Fatalf("pinned probe with bypass=true = (%v, %v), want n2", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeObserved, Attrs: selector.NewAttrs(observedKey.Value(109))})

	// n2 水位已刷新到 109，常规请求（不带 bypass）可命中 n2。
	picked, done, err = sel.Select(context.Background(), selector.WithOperation("eth_call"), selector.WithExclude("n1"), selector.WithAttr(minKey, 109))
	if err != nil || picked.ID() != "n2" {
		t.Fatalf("recovered n2 select = (%v, %v), want n2", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess})

	// BypassKey 只跳过水位门禁，不能绕过基础熔断门禁：熔断中的 n3 仍返回 ErrPinnedNodeUnavailable + ReasonCircuitOpen。
	_, _, err = sel.Select(context.Background(), selector.WithPin("n3"), selector.WithAttr(bypassKey, true))
	var u *selector.UnavailableError
	if !errors.Is(err, selector.ErrPinnedNodeUnavailable) || !errors.As(err, &u) || u.Reason != selector.ReasonCircuitOpen {
		t.Fatalf("bypass on open-circuit node = %v, want ErrPinnedNodeUnavailable + ReasonCircuitOpen", err)
	}
}
