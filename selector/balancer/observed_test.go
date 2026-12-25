package balancer

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// 带外 OutcomeObserved（无论 op 是否为空串、无论是否配置 OpNormalizer）只触发 StateUpdater，
// 不创建或污染 state.ops，不改动连续失败、节点级罚分/故障、冷却或熔断状态。
func TestBalancerReportOutcomeObservedUpdatesOnlyCustomState(t *testing.T) {
	heightKey := selector.NewAttrKey[uint64]("test.height")
	var seenOps []string
	b, advance := frozenBalancer(
		WithCircuitThreshold(2),
		WithCircuitOpenDuration(30*time.Second),
		WithOpNormalizer(func(op string) string {
			if op == "eth_blockNumber" {
				return "probe"
			}
			return op
		}),
		WithStateUpdater(func(prev any, op string, info selector.DoneInfo) any {
			seenOps = append(seenOps, op)
			if h, ok := selector.GetAttr(info.Attrs, heightKey); ok {
				return h
			}
			return prev
		}),
	)

	n1 := testNode(t, "n1")
	sel := selector.NewDefaultSelector(NewTiered(b, func(selector.Node) int { return 0 }))
	sel.Apply([]selector.Node{n1})

	// 先在 n1 上累计 Operation 级失败、缺数据与节点级故障，再验证纯观测回灌不会冲掉任何一项。
	b.Report(context.Background(), "n1", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	b.Report(context.Background(), "n1", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable})
	b.Report(context.Background(), "n1", "", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	before := nodeSnapshotOf(t, b, "n1")
	if before.ConsecutiveFailures != 1 || before.NodeFaults != 1 || before.NodePenalty != 1 || len(before.Ops) != 1 {
		t.Fatalf("setup snapshot = %+v, want 1 op failure, 1 node fault, penalty 1 and only eth_call op", before)
	}

	// 带 op 名的纯观测（经 DefaultSelector -> TieredBalancer -> Balancer 转发）。
	sel.Report(context.Background(), "n1", "eth_blockNumber", selector.DoneInfo{
		Outcome:  selector.OutcomeObserved,
		Duration: 5 * time.Millisecond,
		Attrs:    selector.NewAttrs(heightKey.Value(103)),
	})
	// 空 op 名的节点级纯观测。
	sel.Report(context.Background(), "n1", "", selector.DoneInfo{
		Outcome: selector.OutcomeObserved,
		Attrs:   selector.NewAttrs(heightKey.Value(104)),
	})

	after := nodeSnapshotOf(t, b, "n1")
	if after.CustomState != uint64(104) {
		t.Fatalf("CustomState = %v, want 104", after.CustomState)
	}
	if after.ConsecutiveFailures != 1 || after.NodeFaults != 1 || after.NodePenalty != 1 || after.Circuit != CircuitClosed {
		t.Fatalf("snapshot = %+v, want OutcomeObserved to leave all health counters untouched", after)
	}
	if len(after.Ops) != 1 || after.Ops[0].Operation != "eth_call" || after.Ops[0].Samples != 1 || after.Ops[0].UnavailableRate != 1 {
		t.Fatalf("Ops = %+v, want no probe/empty op slot created and eth_call stats unchanged", after.Ops)
	}
	// StateUpdater 看到规范化后的 op（probe）与空串。
	if !slices.Equal(seenOps[len(seenOps)-2:], []string{"probe", ""}) {
		t.Fatalf("updater ops tail = %q, want [probe \"\"]", seenOps)
	}

	// 熔断并进入 HalfOpen 后，带外 OutcomeObserved 仍只更新 CustomState，不关闭半开熔断。
	b.Report(context.Background(), "n1", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	if got := nodeSnapshotOf(t, b, "n1").Circuit; got != CircuitOpen {
		t.Fatalf("circuit = %v, want CircuitOpen after reaching threshold", got)
	}
	advance(31 * time.Second)
	b.Report(context.Background(), "n1", "eth_blockNumber", selector.DoneInfo{
		Outcome: selector.OutcomeObserved,
		Attrs:   selector.NewAttrs(heightKey.Value(109)),
	})
	if got := nodeSnapshotOf(t, b, "n1"); got.Circuit != CircuitHalfOpen || got.CustomState != uint64(109) || len(got.Ops) != 1 {
		t.Fatalf("half-open snapshot = %+v, want CircuitHalfOpen kept, CustomState=109, no extra op slot", got)
	}

	// 未知节点按需创建状态并写入 CustomState，不创建任何 op 槽位。
	b.Report(context.Background(), "lazy", "eth_blockNumber", selector.DoneInfo{
		Outcome: selector.OutcomeObserved,
		Attrs:   selector.NewAttrs(heightKey.Value(200)),
	})
	if got := nodeSnapshotOf(t, b, "lazy"); got.CustomState != uint64(200) || len(got.Ops) != 0 || got.Circuit != CircuitClosed {
		t.Fatalf("lazy snapshot = %+v, want CustomState=200 and zero ops", got)
	}
}

// 带内 DoneFunc 收到 OutcomeObserved（例如 ResultInspector 把探活应答覆写为纯观测）时，
// 正确释放 inflight 与 halfInflight，执行 StateUpdater，但不采样延迟/错误/缺数据，也不关闭半开熔断。
func TestBalancerInBandOutcomeObservedReleasesInflightWithoutMutatingHealth(t *testing.T) {
	heightKey := selector.NewAttrKey[uint64]("test.height")
	b, advance := frozenBalancer(
		WithCircuitThreshold(2),
		WithCircuitOpenDuration(10*time.Second),
		WithHalfOpenMaxInflight(1),
		WithStateUpdater(func(prev any, _ string, info selector.DoneInfo) any {
			if h, ok := selector.GetAttr(info.Attrs, heightKey); ok {
				return h
			}
			return prev
		}),
	)
	n1 := testNode(t, "n1")
	b.Apply([]selector.Node{n1})

	// 累积 1 次失败（未熔断），再做一次带内 OutcomeObserved：不采样延迟、不清零连续失败。
	b.Report(context.Background(), "n1", "eth_blockNumber", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	_, done, err := b.Pick(context.Background(), selector.PickRequest{Operation: "eth_blockNumber"}, []selector.Node{n1})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	done(context.Background(), selector.DoneInfo{
		Outcome:  selector.OutcomeObserved,
		Duration: 2 * time.Millisecond,
		Attrs:    selector.NewAttrs(heightKey.Value(105)),
	})
	snap := nodeSnapshotOf(t, b, "n1")
	op, ok := opSnapshotOf(snap, "eth_blockNumber")
	if !ok || op.Inflight != 0 || snap.Inflight != 0 || op.Latency != 0 || op.Samples != 1 || op.UnavailableRate != 0 {
		t.Fatalf("in-band observed op = %+v (node inflight=%d), want inflight 0, no latency sample and no unavail bump", op, snap.Inflight)
	}
	if snap.ConsecutiveFailures != 1 || snap.CustomState != uint64(105) {
		t.Fatalf("snapshot = %+v, want ConsecutiveFailures=1 preserved and CustomState=105", snap)
	}

	// 再错一次触发熔断，过期进入 HalfOpen 后，带内 OutcomeObserved 释放 halfInflight 但不把熔断关回 Closed。
	b.Report(context.Background(), "n1", "eth_blockNumber", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	if got := nodeSnapshotOf(t, b, "n1").Circuit; got != CircuitOpen {
		t.Fatalf("circuit = %v, want CircuitOpen", got)
	}
	advance(11 * time.Second)
	_, done, err = b.Pick(context.Background(), selector.PickRequest{Operation: "eth_blockNumber"}, []selector.Node{n1})
	if err != nil {
		t.Fatalf("half-open Pick: %v", err)
	}
	done(context.Background(), selector.DoneInfo{
		Outcome: selector.OutcomeObserved,
		Attrs:   selector.NewAttrs(heightKey.Value(108)),
	})
	if got := nodeSnapshotOf(t, b, "n1"); got.Circuit != CircuitHalfOpen || got.Inflight != 0 || got.CustomState != uint64(108) {
		t.Fatalf("after half-open observed = %+v, want CircuitHalfOpen kept, inflight 0, CustomState=108", got)
	}
	// halfInflight 已归零：下一次 HalfOpen 探测仍能被选中，且真正成功后才关回 Closed。
	_, done, err = b.Pick(context.Background(), selector.PickRequest{Operation: "eth_blockNumber"}, []selector.Node{n1})
	if err != nil {
		t.Fatalf("second half-open Pick after observed probe: %v", err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	if got := nodeSnapshotOf(t, b, "n1").Circuit; got != CircuitClosed {
		t.Fatalf("circuit = %v, want CircuitClosed after genuine success", got)
	}
}
