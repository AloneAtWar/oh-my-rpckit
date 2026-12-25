package balancer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

func testNode(t *testing.T, id string, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	node, err := selector.NewNode(id, "https", "https://secret-key@"+id+".example.com", opts...)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestBalancerEmptyPoolAndOutcomes(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := New(
		WithClock(func() time.Time { return now }),
		WithCircuitThreshold(2),
		WithCircuitOpenDuration(10*time.Second),
		WithUnsupportedTTL(5*time.Second),
	)
	if _, _, err := b.Pick(context.Background(), selector.PickRequest{Operation: "eth_call"}, nil); !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("expected ErrNoAvailable on empty pool, got %v", err)
	} else {
		var u *selector.UnavailableError
		if !errors.As(err, &u) || u.Reason != selector.ReasonEmptyPool {
			t.Fatalf("expected ReasonEmptyPool, got %v", err)
		}
	}

	node := testNode(t, "n1")
	b.Apply([]selector.Node{node})

	// OutcomeCanceled 与 OutcomeDataUnavailable 不累计连续失败，也不触发熔断。
	_, done, err := b.Pick(context.Background(), selector.PickRequest{Operation: "read"}, []selector.Node{node})
	if err != nil {
		t.Fatal(err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeCanceled})
	// 重复调用 DoneFunc 必须幂等，不触发二次记账。
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	if got := b.Snapshot()[0]; got.ConsecutiveFailures != 0 || got.Inflight != 0 {
		t.Fatalf("unexpected state after canceled + duplicate done: %+v", got)
	}

	b.Report(context.Background(), "n1", "read", selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable})
	if got := b.Snapshot()[0]; got.ConsecutiveFailures != 0 || got.Circuit != CircuitClosed {
		t.Fatalf("OutcomeDataUnavailable should not penalize node: %+v", got)
	}

	// OutcomeAuto：context.Canceled 记为取消，其余错误记为节点故障。
	_, done, err = b.Pick(context.Background(), selector.PickRequest{Operation: "read"}, []selector.Node{node})
	if err != nil {
		t.Fatal(err)
	}
	done(context.Background(), selector.DoneInfo{Err: context.Canceled})
	if b.Snapshot()[0].ConsecutiveFailures != 0 {
		t.Fatal("OutcomeAuto + context.Canceled should not increment failures")
	}

	// OutcomeUnsupported 仅按 (node, op) 拉黑，不误杀其他操作，到期自动恢复。
	var unsupportedOp string
	b2 := New(
		WithClock(func() time.Time { return now }),
		WithUnsupportedTTL(5*time.Second),
		WithOnUnsupported(func(_, op string, _ time.Time) { unsupportedOp = op }),
	)
	b2.Apply([]selector.Node{node})
	b2.Report(context.Background(), "n1", "debug_trace", selector.DoneInfo{Outcome: selector.OutcomeUnsupported})
	if unsupportedOp != "debug_trace" {
		t.Fatalf("OnUnsupported hook not called: %q", unsupportedOp)
	}
	if _, _, err := b2.Pick(context.Background(), selector.PickRequest{Operation: "eth_call"}, []selector.Node{node}); err != nil {
		t.Fatalf("other op should remain healthy: %v", err)
	}
	if _, _, err := b2.Pick(context.Background(), selector.PickRequest{Operation: "debug_trace"}, []selector.Node{node}); !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("unsupported op should be blocked, got %v", err)
	}
	now = now.Add(6 * time.Second)
	if _, _, err := b2.Pick(context.Background(), selector.PickRequest{Operation: "debug_trace"}, []selector.Node{node}); err != nil {
		t.Fatalf("unsupported op should recover after TTL: %v", err)
	}
}

func TestBalancerCircuitBreakerHalfOpenAndHooks(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	type transition struct {
		id       string
		from, to Circuit
	}
	var transitions []transition
	var b *Balancer
	b = New(
		WithClock(func() time.Time { return now }),
		WithCircuitThreshold(2),
		WithCircuitOpenDuration(10*time.Second),
		WithHalfOpenMaxInflight(1),
		WithOnCircuitChange(func(id string, from, to Circuit) {
			transitions = append(transitions, transition{id: id, from: from, to: to})
			// 验证 Hook 在锁外执行，反向调用 Snapshot 不死锁。
			_ = b.Snapshot()
		}),
	)

	node := testNode(t, "n1")
	b.Apply([]selector.Node{node})

	// 两次连续故障触发 Closed -> Open。
	b.Report(context.Background(), "n1", "op", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	b.Report(context.Background(), "n1", "op", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	if _, _, err := b.Pick(context.Background(), selector.PickRequest{Operation: "op"}, []selector.Node{node}); !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("expected circuit open error, got %v", err)
	} else {
		var u *selector.UnavailableError
		if !errors.As(err, &u) || u.Reason != selector.ReasonCircuitOpen {
			t.Fatalf("expected ReasonCircuitOpen, got %v", err)
		}
	}

	// 推进时钟触发 Open -> HalfOpen，半开态仅放行 1 个并发探针。
	now = now.Add(11 * time.Second)
	_, probeDone, err := b.Pick(context.Background(), selector.PickRequest{Operation: "op"}, []selector.Node{node})
	if err != nil {
		t.Fatalf("expected first half-open probe to pass, got %v", err)
	}
	if _, _, err := b.Pick(context.Background(), selector.PickRequest{Operation: "op"}, []selector.Node{node}); !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("second concurrent half-open probe should be rejected, got %v", err)
	}

	// 探针失败立刻重回 Open。
	probeDone(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	if b.Snapshot()[0].Circuit != CircuitOpen {
		t.Fatalf("expected circuit to reopen after probe failure")
	}

	// 再次到期进入 HalfOpen，探针成功后恢复 Closed。
	now = now.Add(11 * time.Second)
	_, probeDone2, err := b.Pick(context.Background(), selector.PickRequest{Operation: "op"}, []selector.Node{node})
	if err != nil {
		t.Fatalf("expected second half-open probe to pass, got %v", err)
	}
	probeDone2(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 20 * time.Millisecond})
	if b.Snapshot()[0].Circuit != CircuitClosed {
		t.Fatalf("expected circuit closed after probe success")
	}

	want := []transition{
		{id: "n1", from: CircuitClosed, to: CircuitOpen},
		{id: "n1", from: CircuitOpen, to: CircuitHalfOpen},
		{id: "n1", from: CircuitHalfOpen, to: CircuitOpen},
		{id: "n1", from: CircuitOpen, to: CircuitHalfOpen},
		{id: "n1", from: CircuitHalfOpen, to: CircuitClosed},
	}
	if len(transitions) != len(want) {
		t.Fatalf("transitions=%+v, want %+v", transitions, want)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("transition[%d]=%+v, want %+v", i, transitions[i], want[i])
		}
	}

	// 验证仅通过 Report 懒创建的节点在到期时也会触发 Open -> HalfOpen Hook。
	b.Report(context.Background(), "lazy-node", "op", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	b.Report(context.Background(), "lazy-node", "op", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	now = now.Add(11 * time.Second)
	_ = b.Snapshot()
	last := transitions[len(transitions)-1]
	if last.id != "lazy-node" || last.from != CircuitOpen || last.to != CircuitHalfOpen {
		t.Fatalf("expected lazy-node Open->HalfOpen hook, got %+v", last)
	}
}

func TestBalancerCooldownRetryAfterAndBackoff(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var cooldownWaits []time.Duration
	b := New(
		WithClock(func() time.Time { return now }),
		WithCooldownBase(time.Second),
		WithCooldownMax(3*time.Second),
		WithOnCooldown(func(_ string, wait time.Duration) { cooldownWaits = append(cooldownWaits, wait) }),
	)
	a, c := testNode(t, "a"), testNode(t, "c")
	b.Apply([]selector.Node{a, c})

	// 显式 RetryAfter 优先。
	b.Report(context.Background(), "a", "op", selector.DoneInfo{Outcome: selector.OutcomeRateLimited, RetryAfter: 5 * time.Second})
	// 未提供 RetryAfter 走指数退避（1s）。
	b.Report(context.Background(), "c", "op", selector.DoneInfo{Outcome: selector.OutcomeRateLimited})

	_, _, err := b.Pick(context.Background(), selector.PickRequest{Operation: "op"}, []selector.Node{a, c})
	var u *selector.UnavailableError
	if !errors.As(err, &u) || u.Reason != selector.ReasonRateLimited || u.RetryAfter != time.Second {
		t.Fatalf("expected shortest RetryAfter=1s, got err=%v", err)
	}

	// 连续限流退避翻倍并封顶 3s：1s -> 2s -> 3s。
	b.Report(context.Background(), "c", "op", selector.DoneInfo{Outcome: selector.OutcomeRateLimited})
	b.Report(context.Background(), "c", "op", selector.DoneInfo{Outcome: selector.OutcomeRateLimited})
	wantWaits := []time.Duration{5 * time.Second, time.Second, 2 * time.Second, 3 * time.Second}
	if len(cooldownWaits) != len(wantWaits) {
		t.Fatalf("cooldownWaits=%v, want %v", cooldownWaits, wantWaits)
	}
	for i := range wantWaits {
		if cooldownWaits[i] != wantWaits[i] {
			t.Fatalf("cooldownWaits[%d]=%v, want %v", i, cooldownWaits[i], wantWaits[i])
		}
	}
}

func TestBalancerColdStartInflightAndHeterogeneousSubsets(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := New(WithClock(func() time.Time { return now }))
	n1, n2, n3 := testNode(t, "n1"), testNode(t, "n2"), testNode(t, "n3")
	all := []selector.Node{n1, n2, n3}
	b.Apply(all)

	// 冷启动并发 6 个在途请求应按 inflight 均匀分散到 3 台节点（各 2 个），不惊群砸单机。
	counts := map[string]int{}
	dones := make([]selector.DoneFunc, 0, 6)
	for i := 0; i < 6; i++ {
		picked, done, err := b.Pick(context.Background(), selector.PickRequest{Operation: "trace"}, all)
		if err != nil {
			t.Fatal(err)
		}
		counts[picked.ID()]++
		dones = append(dones, done)
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		if counts[id] != 2 {
			t.Fatalf("cold-start burst not spread evenly: %+v", counts)
		}
	}
	for _, done := range dones {
		done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 50 * time.Millisecond})
	}

	// 异构子集交替 Pick 不得重置未入选节点的统计状态。
	b.Report(context.Background(), "n3", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	_, d, err := b.Pick(context.Background(), selector.PickRequest{Operation: "read"}, []selector.Node{n1, n2})
	if err != nil {
		t.Fatal(err)
	}
	d(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 200 * time.Millisecond})

	// 回到全量池时，n3 历史 10ms 画像仍在，应被优先选中。
	picked, d2, err := b.Pick(context.Background(), selector.PickRequest{Operation: "read"}, all)
	if err != nil {
		t.Fatal(err)
	}
	d2(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	if picked.ID() != "n3" {
		t.Fatalf("expected n3 to retain fast latency across subset switches, got %s", picked.ID())
	}
}

func TestBalancerEWMAOpIsolationAndMaxTrackedOps(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := New(
		WithClock(func() time.Time { return now }),
		WithEWMAAlpha(0.5),
		WithUnsupportedTTL(10*time.Second),
		WithMaxTrackedOps(2),
		WithOpNormalizer(func(op string) string {
			if op == "alias_read" {
				return "read"
			}
			return op
		}),
	)
	n1, n2 := testNode(t, "n1"), testNode(t, "n2")
	b.Apply([]selector.Node{n1, n2})

	// 先错后成功时，latencySamples 独立于 errorSamples，首个成功延迟不被 0 拉低。
	b.Report(context.Background(), "n1", "alias_read", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	b.Report(context.Background(), "n1", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 100 * time.Millisecond})
	// 带外 Report Duration=0 不污染延迟 EWMA。
	b.Report(context.Background(), "n1", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess})
	var readOp OpSnapshot
	for _, snap := range b.Snapshot() {
		if snap.NodeID == "n1" {
			for _, o := range snap.Ops {
				if o.Operation == "read" {
					readOp = o
				}
			}
		}
	}
	if readOp.Latency < 0.099 || readOp.Latency > 0.101 {
		t.Fatalf("expected exact first latency sample 0.1s, got %v", readOp.Latency)
	}

	// 超过 MaxTrackedOps=2 时，新陌生 op 退化到默认空桶而不无限增长。
	b.Report(context.Background(), "n1", "op1", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	for i := 0; i < 10; i++ {
		b.Report(context.Background(), "n1", fmt.Sprintf("spam_%d", i), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	}
	for _, snap := range b.Snapshot() {
		if snap.NodeID == "n1" && len(snap.Ops) > 3 {
			t.Fatalf("tracked ops exceeded cap + default bucket: %d", len(snap.Ops))
		}
	}
}

func TestBalancerApplyCleanupSoftPinAndSnapshot(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := New(WithClock(func() time.Time { return now }), WithMaxInflight(1))
	sel := selector.NewDefaultSelector(b)
	n1, n2 := testNode(t, "n1"), testNode(t, "n2")
	sel.Apply([]selector.Node{n1, n2})

	// 发起在途请求后下线 n1，请求结束回调 DoneFunc 不得把 n1 复活进 Snapshot。
	pinned, done, err := sel.Select(context.Background(), selector.WithPin("n1"), selector.WithOperation("read"))
	if err != nil || pinned.ID() != "n1" {
		t.Fatalf("soft pin failed: node=%v err=%v", pinned, err)
	}
	// 满载时再软 Pin n1 应返回 ErrPinnedNodeUnavailable + ReasonRateLimited。
	if _, _, err := sel.Select(context.Background(), selector.WithPin("n1"), selector.WithOperation("read")); !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		t.Fatalf("expected ErrPinnedNodeUnavailable when maxed inflight, got %v", err)
	}
	sel.Apply([]selector.Node{n2})
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})

	snaps := b.Snapshot()
	if len(snaps) != 1 || snaps[0].NodeID != "n2" {
		t.Fatalf("removed node n1 should not be resurrected: %+v", snaps)
	}
	// 快照不得暴露含凭据的 Address。
	if strings.Contains(fmt.Sprintf("%+v", snaps), "secret-key") {
		t.Fatalf("snapshot must not leak node address: %+v", snaps)
	}
}

func TestBalancerConcurrentPickRace(t *testing.T) {
	nodes := []selector.Node{testNode(t, "a"), testNode(t, "b"), testNode(t, "c")}
	b := New(WithMaxInflight(4), WithCircuitThreshold(3))
	b.Apply(nodes)
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			n, d, err := b.Pick(context.Background(), selector.PickRequest{Operation: "op"}, nodes)
			if err == nil {
				outcome := selector.OutcomeSuccess
				if idx%7 == 0 {
					outcome = selector.OutcomeNodeError
				}
				d(context.Background(), selector.DoneInfo{Outcome: outcome, Duration: 5 * time.Millisecond})
				if n == nil {
					t.Error("nil node")
				}
			}
			_ = b.Snapshot()
		}(i)
	}
	wg.Wait()
}

// TestBalancerGateDoesNotResurrectRemovedNode 验证 gate 执行期间被 Apply 移除的节点不会在 commitPick 被复活。
func TestBalancerGateDoesNotResurrectRemovedNode(t *testing.T) {
	n1, n2 := testNode(t, "n1"), testNode(t, "n2")
	var b *Balancer
	b = New(WithCandidateGate(func(_ context.Context, _ selector.PickRequest, views []NodeView) ([]NodeView, *selector.UnavailableError) {
		b.Apply([]selector.Node{n2})
		return views, nil
	}))
	b.Apply([]selector.Node{n1, n2})
	picked, done, err := b.Pick(context.Background(), selector.PickRequest{Operation: "read"}, []selector.Node{n1, n2})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if picked.ID() != "n2" {
		t.Fatalf("picked = %q, want n2", picked.ID())
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess})
	snaps := b.Snapshot()
	if len(snaps) != 1 || snaps[0].NodeID != "n2" {
		t.Fatalf("removed node n1 resurrected in Snapshot: %+v", snaps)
	}
}

// TestBalancerOverflowOpUnsupportedDoesNotPoisonOtherOps 验证超过 MaxTrackedOps 的陌生 op 报 Unsupported
// 不会把共享空桶拉黑、误杀后续其他未追踪的 op。
func TestBalancerOverflowOpUnsupportedDoesNotPoisonOtherOps(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := New(WithClock(func() time.Time { return now }), WithMaxTrackedOps(1), WithUnsupportedTTL(5*time.Minute))
	n1 := testNode(t, "n1")
	b.Apply([]selector.Node{n1})
	b.Report(context.Background(), "n1", "tracked_op", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: time.Millisecond})
	b.Report(context.Background(), "n1", "overflow_bad_op", selector.DoneInfo{Outcome: selector.OutcomeUnsupported})
	picked, done, err := b.Pick(context.Background(), selector.PickRequest{Operation: "overflow_other_op"}, []selector.Node{n1})
	if err != nil || picked.ID() != "n1" {
		t.Fatalf("overflowed op poisoned other ops: picked=%v err=%v", picked, err)
	}
	done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeSuccess})
}
