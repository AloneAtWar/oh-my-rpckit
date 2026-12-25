package balancer

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// nodeFault 与 nodeOK 是节点级反馈的两种结论：带外 Report 传入空 Operation 时，前者记节点级故障，后者复位。
var (
	nodeFault = selector.DoneInfo{Outcome: selector.OutcomeNodeError}
	nodeOK    = selector.DoneInfo{Outcome: selector.OutcomeSuccess}
)

// 一次节点级故障立刻让节点在全部 Operation 上让位，默认阈值下不熔断；单个 Operation 的成功不清零它；
// 罚分按熔断时长半衰期衰减，连续故障数静默超过熔断时长后归零。
func TestBalancerNodeReportFaultDemotesEveryOperationUntilItDecays(t *testing.T) {
	b, advance := frozenBalancer()
	pool := []selector.Node{testNode(t, "a"), testNode(t, "b"), testNode(t, "c")}
	ops := []string{"eth_getBlockByNumber", "eth_getBlockReceipts"}
	measured := selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 50 * time.Millisecond}
	for _, op := range ops {
		for _, node := range pool {
			b.Report(context.Background(), node.ID(), op, measured)
		}
	}

	b.Report(context.Background(), "b", "", nodeFault)
	snapshot := nodeSnapshotOf(t, b, "b")
	if snapshot.NodePenalty != 1 || snapshot.NodeFaults != 1 || snapshot.ConsecutiveFailures != 0 || snapshot.Circuit != CircuitClosed {
		t.Fatalf("node b snapshot = %+v, want penalty 1, one node fault and no op-level failure", snapshot)
	}
	if got := snapshot.Ops; len(got) != len(ops) || slices.ContainsFunc(got, func(op OpSnapshot) bool { return op.Operation == "" }) {
		t.Fatalf("node b ops = %+v, want only the measured operations and no empty-op bucket", got)
	}
	// 三个节点延迟相同，b 的分数是别人的 5 倍：两种 Operation 各选 3 次，b 一次都不当选。
	var got []string
	for _, op := range []string{"eth_getBlockByNumber", "eth_getBlockReceipts", "eth_getBlockReceipts", "eth_getBlockByNumber", "eth_getBlockReceipts", "eth_getBlockByNumber"} {
		got = append(got, pickDone(t, b, pool, op, measured))
	}
	if slices.Contains(got, "b") {
		t.Fatalf("picks = %v, want the demoted node b never picked", got)
	}

	// 单个 Operation 的成功（只让 b 一个节点可选，成功就落在它身上）不清零节点级状态。
	pickDone(t, b, pool[1:2], "eth_getBlockByNumber", measured)
	if snapshot = nodeSnapshotOf(t, b, "b"); snapshot.NodeFaults != 1 || snapshot.NodePenalty != 1 {
		t.Fatalf("node b snapshot = %+v, want the node-level state to survive an op-level success", snapshot)
	}

	// 罚分每 30s 减半；静默恰好一个熔断时长时连续故障数还在，超过之后归零。
	advance(30 * time.Second)
	if snapshot = nodeSnapshotOf(t, b, "b"); snapshot.NodePenalty != 0.5 || snapshot.NodeFaults != 1 {
		t.Fatalf("node b snapshot = %+v, want penalty 0.5 and the fault streak intact after exactly one half-life", snapshot)
	}
	advance(30 * time.Second)
	if snapshot = nodeSnapshotOf(t, b, "b"); snapshot.NodePenalty != 0.25 || snapshot.NodeFaults != 0 {
		t.Fatalf("node b snapshot = %+v, want penalty 0.25 and the fault streak lapsed", snapshot)
	}
	advance(30 * time.Minute)
	if snapshot = nodeSnapshotOf(t, b, "b"); snapshot.NodePenalty != 0 {
		t.Fatalf("node b snapshot = %+v, want the fully decayed penalty clamped to 0", snapshot)
	}
}

// 节点级连续故障数达到阈值时熔断，哪怕每次故障之间这个节点的 RPC 都成功；熔断按既有的 HalfOpen 流程恢复，
// 探针成功也不会清零还在衰减的节点级罚分。
func TestBalancerNodeFaultsTripTheCircuitAtTheDefaultThreshold(t *testing.T) {
	type transition struct {
		from, to Circuit
	}
	var transitions []transition
	b, advance := frozenBalancer(WithOnCircuitChange(func(_ string, from, to Circuit) {
		transitions = append(transitions, transition{from: from, to: to})
	}))
	n1 := testNode(t, "n1")
	only := []selector.Node{n1}
	measured := selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 50 * time.Millisecond}

	for i := 1; i < 5; i++ {
		b.Report(context.Background(), "n1", "", nodeFault)
		pickDone(t, b, only, "eth_getBlockByNumber", measured)
		if got := nodeSnapshotOf(t, b, "n1").NodeFaults; got != i {
			t.Fatalf("node faults after %d reports = %d, want %d: op-level successes must not reset the streak", i, got, i)
		}
	}
	if got := nodeSnapshotOf(t, b, "n1").Circuit; got != CircuitClosed {
		t.Fatalf("circuit = %v after 4 node faults, want still closed at the default threshold 5", got)
	}

	// 第 5 次故障熔断：连续故障数与 Operation 级连续失败数清零，罚分封顶在 nodePenaltyMax。
	b.Report(context.Background(), "n1", "", nodeFault)
	snapshot := nodeSnapshotOf(t, b, "n1")
	if snapshot.Circuit != CircuitOpen || snapshot.NodeFaults != 0 || snapshot.ConsecutiveFailures != 0 || snapshot.NodePenalty != nodePenaltyMax {
		t.Fatalf("node n1 snapshot = %+v, want an open circuit, counters reset and the penalty capped", snapshot)
	}
	if _, _, err := b.Pick(context.Background(), selector.PickRequest{Operation: "eth_getBlockByNumber"}, only); !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("Pick on an open circuit = %v, want ErrNoAvailable", err)
	}

	// 熔断到期进入 HalfOpen，探针成功回到 Closed。
	advance(31 * time.Second)
	if got := pickDone(t, b, only, "eth_getBlockByNumber", measured); got != "n1" {
		t.Fatalf("half-open probe picked %s, want n1", got)
	}
	if snapshot = nodeSnapshotOf(t, b, "n1"); snapshot.Circuit != CircuitClosed || snapshot.NodeFaults != 0 || snapshot.NodePenalty <= 1 || snapshot.NodePenalty >= 2 {
		t.Fatalf("node n1 snapshot = %+v, want a closed circuit and the penalty still decaying from one half-life", snapshot)
	}
	want := []transition{{CircuitClosed, CircuitOpen}, {CircuitOpen, CircuitHalfOpen}, {CircuitHalfOpen, CircuitClosed}}
	if !slices.Equal(transitions, want) {
		t.Fatalf("transitions = %+v, want %+v", transitions, want)
	}
}

// 节点级连续故障只在静默超过熔断时长后归零：隔了很久的零星故障不累加成误熔断。
func TestBalancerNodeFaultStreakLapsesAfterAQuietWindow(t *testing.T) {
	b, advance := frozenBalancer(WithCircuitThreshold(3))
	b.Report(context.Background(), "n1", "", nodeFault)
	b.Report(context.Background(), "n1", "", nodeFault)

	advance(31 * time.Second)
	b.Report(context.Background(), "n1", "", nodeFault)
	if got := nodeSnapshotOf(t, b, "n1"); got.NodeFaults != 1 || got.Circuit != CircuitClosed {
		t.Fatalf("node n1 snapshot = %+v, want the streak restarted at 1 after the quiet window", got)
	}
	for range 2 {
		b.Report(context.Background(), "n1", "", nodeFault)
	}
	if got := nodeSnapshotOf(t, b, "n1"); got.Circuit != CircuitOpen {
		t.Fatalf("node n1 snapshot = %+v, want the circuit open once the restarted streak reaches the threshold", got)
	}
}

// 节点级成功清零罚分、连续故障数、Operation 级连续失败数与冷却退避，并把 HalfOpen 收回 Closed；
// 节点级限流与 Operation 级限流走同一套冷却。
func TestBalancerNodeReportSuccessResetsNodeState(t *testing.T) {
	var waits []time.Duration
	var cooled string
	b, advance := frozenBalancer(WithCircuitThreshold(2), WithOnCooldown(func(id string, wait time.Duration) {
		cooled, waits = id, append(waits, wait)
	}))
	limited := selector.DoneInfo{Outcome: selector.OutcomeRateLimited}

	b.Report(context.Background(), "n1", "", limited)
	b.Report(context.Background(), "n1", "", limited)
	if cooled != "n1" || !slices.Equal(waits, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("cooldowns = %s %v, want n1 cooled for 1s then 2s by node-level rate limiting", cooled, waits)
	}
	b.Report(context.Background(), "n1", "", nodeFault)
	b.Report(context.Background(), "n1", "", nodeFault)
	if got := nodeSnapshotOf(t, b, "n1"); got.Circuit != CircuitOpen || got.NodePenalty != 2 {
		t.Fatalf("node n1 snapshot = %+v, want an open circuit with penalty 2", got)
	}
	// 熔断之后这个节点上又记了一次 Operation 级故障，连续失败数是 1。
	b.Report(context.Background(), "n1", "eth_call", nodeFault)

	advance(31 * time.Second)
	b.Report(context.Background(), "n1", "", nodeOK)
	if got := nodeSnapshotOf(t, b, "n1"); got.Circuit != CircuitClosed || got.NodePenalty != 0 || got.NodeFaults != 0 || got.ConsecutiveFailures != 0 {
		t.Fatalf("node n1 snapshot = %+v, want every counter reset and the half-open circuit closed by a node-level success", got)
	}
	// 冷却退避已被节点级成功复位：下一次限流重新从 1s 起。
	b.Report(context.Background(), "n1", "", limited)
	if waits[len(waits)-1] != time.Second {
		t.Fatalf("last cooldown = %v, want the backoff restarted from 1s", waits[len(waits)-1])
	}
}

// 取消、缺数据与不支持没有节点级语义，什么都不记；OutcomeAuto 按 Err 推断，未登记过的节点按需创建状态。
func TestBalancerNodeReportIgnoresCanceledDataUnavailableAndUnsupported(t *testing.T) {
	var unsupportedHook int
	b, advance := frozenBalancer(WithCircuitThreshold(1), WithOnUnsupported(func(string, string, time.Time) { unsupportedHook++ }))
	untouched := func(id string) {
		t.Helper()
		if got := nodeSnapshotOf(t, b, id); got.NodePenalty != 0 || got.NodeFaults != 0 || got.ConsecutiveFailures != 0 ||
			got.Circuit != CircuitClosed || !got.CooldownUntil.IsZero() || len(got.Ops) != 0 {
			t.Fatalf("node %s snapshot = %+v, want no state at all", id, got)
		}
	}
	for _, outcome := range []selector.Outcome{selector.OutcomeCanceled, selector.OutcomeDataUnavailable, selector.OutcomeUnsupported, selector.OutcomeObserved} {
		b.Report(context.Background(), "n1", "", selector.DoneInfo{Outcome: outcome})
	}
	untouched("n1")
	if unsupportedHook != 0 {
		t.Fatalf("OnUnsupported called %d times, want none: a node-level report has no operation to blacklist", unsupportedHook)
	}

	b.Report(context.Background(), "lazy", "", selector.DoneInfo{Err: context.Canceled})
	untouched("lazy")
	// OutcomeAuto 带非取消的错误是节点级故障：阈值取 1，这一下就熔断。
	b.Report(context.Background(), "lazy", "", selector.DoneInfo{Err: errors.New("502 bad gateway")})
	if got := nodeSnapshotOf(t, b, "lazy"); got.Circuit != CircuitOpen || got.NodePenalty != 1 || got.NodeFaults != 0 {
		t.Fatalf("node lazy snapshot = %+v, want OutcomeAuto with a non-canceled error recorded as a node fault", got)
	}
	// OutcomeAuto 不带错误是节点级成功：罚分清零，HalfOpen 收回 Closed。
	advance(31 * time.Second)
	b.Report(context.Background(), "lazy", "", selector.DoneInfo{})
	untouched("lazy")
}

// 节点级反馈与 WithMaxTrackedOps 溢出的空桶严格隔离：溢出的 Operation 记在 ops[""] 上，节点级反馈不碰它；
// Pick 时空 Operation 的带内记账仍是 Operation 级的。
func TestBalancerNodeReportIsIsolatedFromTheMaxOpsOverflowBucket(t *testing.T) {
	b, _ := frozenBalancer(WithMaxTrackedOps(1))
	n1 := testNode(t, "n1")
	overflow := func() OpSnapshot {
		t.Helper()
		op, ok := opSnapshotOf(nodeSnapshotOf(t, b, "n1"), "")
		if !ok {
			t.Fatal("node n1 has no empty-op bucket")
		}
		return op
	}

	b.Report(context.Background(), "n1", "a", nodeFault)
	b.Report(context.Background(), "n1", "b", nodeFault)
	if op := overflow(); op.Samples != 1 || op.ErrorRate != 1 {
		t.Fatalf("empty-op bucket = %+v, want the overflowed operation b recorded on it", op)
	}
	if got := nodeSnapshotOf(t, b, "n1").NodeFaults; got != 0 {
		t.Fatalf("node faults = %d, want 0: the overflowed operation is still an op-level report", got)
	}

	b.Report(context.Background(), "n1", "", nodeFault)
	if op := overflow(); op.Samples != 1 || op.ErrorRate != 1 {
		t.Fatalf("empty-op bucket = %+v, want it untouched by a node-level report", op)
	}
	if got := nodeSnapshotOf(t, b, "n1"); got.NodeFaults != 1 || got.NodePenalty != 1 {
		t.Fatalf("node n1 snapshot = %+v, want the node-level report recorded on the node", got)
	}

	if got := pickDone(t, b, []selector.Node{n1}, "", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond}); got != "n1" {
		t.Fatalf("picked %s, want n1", got)
	}
	if op := overflow(); op.Samples != 3 || op.Latency != 0.01 {
		t.Fatalf("empty-op bucket = %+v, want the in-band success of an empty-operation pick recorded on it", op)
	}
	if got := nodeSnapshotOf(t, b, "n1"); got.NodeFaults != 1 || got.NodePenalty != 1 {
		t.Fatalf("node n1 snapshot = %+v, want the in-band success to leave the node-level state alone", got)
	}
}

// WithStateUpdater 对节点级反馈同样生效，它看到的 Operation 是空串。
func TestBalancerNodeReportRunsStateUpdaterWithEmptyOp(t *testing.T) {
	var seen []string
	b, _ := frozenBalancer(WithStateUpdater(func(_ any, op string, _ selector.DoneInfo) any {
		seen = append(seen, op)
		return len(seen)
	}))
	b.Report(context.Background(), "n1", "read", nodeOK)
	b.Report(context.Background(), "n1", "", nodeFault)
	if !slices.Equal(seen, []string{"read", ""}) {
		t.Fatalf("updater saw operations %q, want the op-level one then the empty op", seen)
	}
	if got := nodeSnapshotOf(t, b, "n1").CustomState; got != 2 {
		t.Fatalf("custom state = %v, want it updated by both reports", got)
	}
}
