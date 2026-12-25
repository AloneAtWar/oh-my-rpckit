package balancer

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// frozenBalancer 返回时钟冻结的 Balancer 与推进时钟的函数：选点不依赖墙钟前进，时间衰减由测试显式推进。
func frozenBalancer(opts ...Option) (*Balancer, func(time.Duration)) {
	now := time.Unix(1_700_000_000, 0)
	advance := func(d time.Duration) { now = now.Add(d) }
	return New(append([]Option{WithClock(func() time.Time { return now })}, opts...)...), advance
}

// pickDone 以 Operation op 在 nodes 里选一个节点，立刻以 info 回灌，返回选中节点的 ID。
func pickDone(t *testing.T, b *Balancer, nodes []selector.Node, op string, info selector.DoneInfo) string {
	t.Helper()
	return pickAs(t, b, nodes, op, func(selector.Node) selector.DoneInfo { return info })
}

// pickAs 以 Operation op 在 nodes 里选一个节点，立刻以 reply 对选中节点的回答回灌，返回选中节点的 ID。
func pickAs(t *testing.T, b *Balancer, nodes []selector.Node, op string, reply func(selector.Node) selector.DoneInfo) string {
	t.Helper()
	node, done, err := b.Pick(context.Background(), selector.PickRequest{Operation: op}, nodes)
	if err != nil {
		t.Fatalf("Pick(%q): %v", op, err)
	}
	done(context.Background(), reply(node))
	return node.ID()
}

// nodeSnapshotOf 返回 Balancer 快照里 id 的那一项。
func nodeSnapshotOf(t *testing.T, b *Balancer, id string) NodeSnapshot {
	t.Helper()
	for _, snapshot := range b.Snapshot() {
		if snapshot.NodeID == id {
			return snapshot
		}
	}
	t.Fatalf("balancer snapshot has no node %q", id)
	return NodeSnapshot{}
}

// opSnapshotOf 返回节点快照里 op 的那一项，没有时返回 false。
func opSnapshotOf(snapshot NodeSnapshot, op string) (OpSnapshot, bool) {
	for _, item := range snapshot.Ops {
		if item.Operation == op {
			return item, true
		}
	}
	return OpSnapshot{}, false
}

// assertFloat 断言 got 与 want 在 1e-9 内相等。
func assertFloat(t *testing.T, what string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

// 节点都没有延迟样本时不再按入池顺序固定选前者：打平手按 lastPickSeq 轮转，从未被选中的优先。
// [bad, healthy] 的首轮落在 bad 上，它秒回 null 后缺数据率升到 1、分数放大 5 倍，第二轮一定轮到 healthy；
// healthy 量出的 100ms 成为 bad 的探索基线，此后 bad 的分数是 healthy 的 5 倍，流量稳定落在 healthy 上，
// 而 bad 一个延迟样本都不留。
func TestBalancerUnsampledNodesRotateSoTheHealthyPeerIsProbed(t *testing.T) {
	b, _ := frozenBalancer()
	bad, healthy := testNode(t, "bad"), testNode(t, "healthy")
	pool := []selector.Node{bad, healthy}
	unavailable := selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable}
	success := selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 100 * time.Millisecond}

	got := []string{pickDone(t, b, pool, "read", unavailable)}
	for range 6 {
		got = append(got, pickDone(t, b, pool, "read", success))
	}
	if want := []string{"bad", "healthy", "healthy", "healthy", "healthy", "healthy", "healthy"}; !slices.Equal(got, want) {
		t.Fatalf("picks = %v, want %v", got, want)
	}
	op, ok := opSnapshotOf(nodeSnapshotOf(t, b, "bad"), "read")
	if !ok || op.Latency != 0 || op.Samples != 0 || op.ErrorRate != 0 || op.UnavailableRate != 1 {
		t.Fatalf("bad node read snapshot = %+v (%t), want no sample and UnavailableRate 1", op, ok)
	}
	healthyOp, _ := opSnapshotOf(nodeSnapshotOf(t, b, "healthy"), "read")
	assertFloat(t, "healthy latency", healthyOp.Latency, 0.1)
}

// 整池都回缺数据（追链头时区块还没出）时每个节点的分数同步放大，打平手按 lastPickSeq 干净轮转；
// 缺数据既不累计连续失败，也不触发熔断或冷却，阈值取 1 也一样。
func TestBalancerAllUnavailablePoolRotatesWithoutCircuitOrCooldown(t *testing.T) {
	b, _ := frozenBalancer(WithCircuitThreshold(1))
	pool := []selector.Node{testNode(t, "n1"), testNode(t, "n2"), testNode(t, "n3")}
	unavailable := selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable}

	var got []string
	for range 12 {
		got = append(got, pickDone(t, b, pool, "eth_getBlockByNumber", unavailable))
	}
	want := []string{"n1", "n2", "n3", "n1", "n2", "n3", "n1", "n2", "n3", "n1", "n2", "n3"}
	if !slices.Equal(got, want) {
		t.Fatalf("picks = %v, want %v", got, want)
	}
	for _, node := range pool {
		snapshot := nodeSnapshotOf(t, b, node.ID())
		op, _ := opSnapshotOf(snapshot, "eth_getBlockByNumber")
		if snapshot.Circuit != CircuitClosed || snapshot.ConsecutiveFailures != 0 || !snapshot.CooldownUntil.IsZero() {
			t.Fatalf("node %s snapshot = %+v, want an eligible node: data unavailable must not circuit or cool down", node.ID(), snapshot)
		}
		if op.Samples != 0 || op.Latency != 0 || op.UnavailableRate != 1 {
			t.Fatalf("node %s snapshot = %+v, want no sample and UnavailableRate 1", node.ID(), op)
		}
	}
}

// 探索基线取候选集里已有延迟样本者的中位数（偶数个取中间两个的平均），没有样本时回退到 50ms。
func TestExplorationBaselineIsTheMedianOfSampledCandidates(t *testing.T) {
	sampled := func(latencies ...float64) []candidate {
		out := make([]candidate, 0, len(latencies)+1)
		for _, latency := range latencies {
			out = append(out, candidate{item: &opState{latency: latency, latencySamples: 1}})
		}
		// 无样本的候选（latencySamples 为零）不参与统计。
		return append(out, candidate{item: &opState{}})
	}
	for _, tt := range []struct {
		name      string
		latencies []float64
		want      float64
	}{
		{"no sampled candidate falls back to 50ms", nil, explorationLatency},
		{"one sampled candidate", []float64{0.1}, 0.1},
		{"two sampled candidates average the middle", []float64{0.1, 0.3}, 0.2},
		{"odd count takes the middle", []float64{0.9, 0.1, 0.3}, 0.3},
		{"even count averages the middle two", []float64{0.4, 0.1, 0.9, 0.2}, 0.3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assertFloat(t, "explorationBaseline", explorationBaseline(sampled(tt.latencies...)), tt.want)
		})
	}
}

// score：有样本按自己的延迟、无样本按基线，再乘上并发、错误率、缺数据率与节点级罚分的放大倍率，除以权重
// （未设置 InitialWeight 的节点权重是 100）。
func TestScoreFormula(t *testing.T) {
	for _, tt := range []struct {
		name     string
		state    nodeState
		item     opState
		weight   int64
		baseline float64
		want     float64
	}{
		{"sampled latency", nodeState{}, opState{latency: 0.1, latencySamples: 1}, 100, 0.5, 0.001},
		{"unsampled uses the baseline", nodeState{}, opState{}, 100, 0.5, 0.005},
		{"inflight", nodeState{totalInflight: 2}, opState{latency: 0.1, latencySamples: 1}, 100, 0.05, 0.003},
		{"error rate", nodeState{}, opState{latency: 0.1, latencySamples: 1, errorRate: 0.5}, 100, 0.05, 0.003},
		{"data unavailable rate", nodeState{}, opState{latency: 0.1, latencySamples: 1, unavailRate: 1}, 100, 0.05, 0.005},
		{"node penalty", nodeState{nodePenalty: 1}, opState{latency: 0.1, latencySamples: 1}, 100, 0.05, 0.005},
		{"weight", nodeState{}, opState{latency: 0.1, latencySamples: 1}, 50, 0.05, 0.002},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := candidate{state: &tt.state, item: &tt.item, weight: tt.weight}
			assertFloat(t, "score", score(c, tt.baseline), tt.want)
		})
	}
}

// 无样本节点的探索基线跟着同候选集已量出的延迟走，不再写死 50ms。
func TestBalancerUnsampledNodeFollowsTheMedianOfSampledPeers(t *testing.T) {
	unavailable := selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable}
	t.Run("a node that only answers null is probed once, then yields to a slower measured peer", func(t *testing.T) {
		b, _ := frozenBalancer()
		slow, fresh := testNode(t, "slow"), testNode(t, "fresh")
		measured := selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 300 * time.Millisecond}
		b.Report(context.Background(), "slow", "read", measured)
		reply := func(node selector.Node) selector.DoneInfo {
			if node.ID() == "fresh" {
				return unavailable
			}
			return measured
		}

		// 首轮打平手落在入池靠前的 slow；第二轮从未被选中的 fresh 优先，它的基线是 slow 的 300ms；探测到它
		// 只回缺数据之后分数放大 5 倍，让位给 slow。
		var got []string
		for range 4 {
			got = append(got, pickAs(t, b, []selector.Node{slow, fresh}, "read", reply))
		}
		if want := []string{"slow", "fresh", "slow", "slow"}; !slices.Equal(got, want) {
			t.Fatalf("picks = %v, want %v", got, want)
		}
	})
	t.Run("a measured newcomer competes on its own latency", func(t *testing.T) {
		b, _ := frozenBalancer()
		slow, fast, fresh := testNode(t, "slow"), testNode(t, "fast"), testNode(t, "fresh")
		b.Report(context.Background(), "slow", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 300 * time.Millisecond})
		b.Report(context.Background(), "fast", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 100 * time.Millisecond})

		// 三者同池时 fast 的 100ms 最低。
		if got := pickDone(t, b, []selector.Node{slow, fast, fresh}, "read", selector.DoneInfo{Outcome: selector.OutcomeCanceled}); got != "fast" {
			t.Fatalf("first pick = %s, want fast", got)
		}
		// 排除 fast 后只剩 slow 与 fresh：打平手（fresh 的基线是 slow 的 300ms），入池靠前的 fresh 被探测并量出
		// 200ms，此后按它自己的延迟稳定胜过 slow。
		two := []selector.Node{fresh, slow}
		var got []string
		for range 3 {
			got = append(got, pickDone(t, b, two, "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 200 * time.Millisecond}))
		}
		if want := []string{"fresh", "fresh", "fresh"}; !slices.Equal(got, want) {
			t.Fatalf("picks = %v, want %v", got, want)
		}
	})
}

// 缺数据率 EWMA：缺数据升、成功衰减，第一个样本直接取值；它不计入 Samples、不采样延迟、不累计连续失败。
func TestBalancerDataUnavailableRateEWMA(t *testing.T) {
	b, _ := frozenBalancer(WithCircuitThreshold(1))
	unavailable := selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable}
	success := selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 50 * time.Millisecond}
	read := func(id string) OpSnapshot {
		t.Helper()
		op, _ := opSnapshotOf(nodeSnapshotOf(t, b, id), "read")
		return op
	}

	// 从未成功的节点第一次缺数据就是 1，之后再缺仍是 1。
	b.Report(context.Background(), "n1", "read", unavailable)
	b.Report(context.Background(), "n1", "read", unavailable)
	op := read("n1")
	assertFloat(t, "unavailable rate", op.UnavailableRate, 1)
	if op.Samples != 0 || op.Latency != 0 || op.ErrorRate != 0 {
		t.Fatalf("snapshot = %+v, want no sample at all", op)
	}
	// 成功按 alpha 衰减：1 -> 0.8 -> 0.64。
	b.Report(context.Background(), "n1", "read", success)
	b.Report(context.Background(), "n1", "read", success)
	op = read("n1")
	assertFloat(t, "unavailable rate", op.UnavailableRate, 0.64)
	if op.Samples != 4 {
		t.Fatalf("samples = %d, want 4 (a latency and an error sample per success)", op.Samples)
	}

	// 一直成功的节点缺数据一次只抬到 alpha（0.2），而不是 1；下一次成功回落到 0.16。
	for range 10 {
		b.Report(context.Background(), "n2", "read", success)
	}
	b.Report(context.Background(), "n2", "read", unavailable)
	assertFloat(t, "unavailable rate after ten successes and one null", read("n2").UnavailableRate, 0.2)
	b.Report(context.Background(), "n2", "read", success)
	assertFloat(t, "unavailable rate after the next success", read("n2").UnavailableRate, 0.16)
}

// DefaultScore 与内置公式逐项一致：score(c, baseline) 就是把候选拷贝成 ScoreInput 后交给 DefaultScore，
// 所以 WithScoreFunc 的自定义函数可以以它为基础再缩放。
func TestDefaultScoreMatchesTheBuiltinScore(t *testing.T) {
	for _, tt := range []struct {
		name     string
		state    nodeState
		item     opState
		weight   int64
		baseline float64
		want     float64
	}{
		{"sampled latency", nodeState{}, opState{latency: 0.1, latencySamples: 1}, 100, 0.5, 0.001},
		{"unsampled uses the baseline", nodeState{}, opState{}, 100, 0.5, 0.005},
		{"inflight", nodeState{totalInflight: 2}, opState{latency: 0.1, latencySamples: 1}, 100, 0.05, 0.003},
		{"error rate", nodeState{}, opState{latency: 0.1, latencySamples: 1, errorRate: 0.5}, 100, 0.05, 0.003},
		{"data unavailable rate", nodeState{}, opState{latency: 0.1, latencySamples: 1, unavailRate: 1}, 100, 0.05, 0.005},
		{"node penalty", nodeState{nodePenalty: 1}, opState{latency: 0.1, latencySamples: 1}, 100, 0.05, 0.005},
		{"weight", nodeState{}, opState{latency: 0.1, latencySamples: 1}, 50, 0.05, 0.002},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := candidate{state: &tt.state, item: &tt.item, weight: tt.weight}
			assertFloat(t, "score", score(c, tt.baseline), tt.want)
			assertFloat(t, "DefaultScore", DefaultScore(scoreInput(c, "read", tt.baseline)), tt.want)
		})
	}

	// 并发、错误率、缺数据率与节点级罚分同时生效，权重摊薄分数。
	all := ScoreInput{Weight: 50, Inflight: 2, Latency: 0.1, LatencySamples: 1, ErrorRate: 0.5, UnavailableRate: 1, NodePenalty: 1, ExplorationBase: 0.5}
	assertFloat(t, "DefaultScore with every factor", DefaultScore(all), 0.1*3*3*5*5/50)

	// 非正权重按 1 处理：零值 ScoreInput 得到有限的 0，而不是 +Inf 或 NaN，自定义打分直接以它为基础也不会失手。
	assertFloat(t, "DefaultScore with a zero-value input", DefaultScore(ScoreInput{Weight: 0}), 0)
	assertFloat(t, "DefaultScore with a negative weight", DefaultScore(ScoreInput{Weight: -5, ExplorationBase: 0.05}), 0.05)
	assertFloat(t, "DefaultScore with zero weight and a baseline", DefaultScore(ScoreInput{Weight: 0, ExplorationBase: 0.05}), 0.05)
}

// scoreInput 把候选在选点时刻的状态逐字段拷贝成只读输入：节点、规范化后的 Operation、权重、两级在途数、
// 延迟与错误率、已结算的节点级罚分、探索基线，以及 StateUpdater 写入的 CustomState。
func TestScoreInputMirrorsTheCandidateState(t *testing.T) {
	var inputs []ScoreInput
	b, _ := frozenBalancer(
		WithOpNormalizer(func(op string) string {
			if op == "Subscribe" {
				return "stream"
			}
			return op
		}),
		WithStateUpdater(func(_ any, op string, _ selector.DoneInfo) any { return "custom:" + op }),
		WithScoreFunc(func(in ScoreInput) float64 {
			inputs = append(inputs, in)
			return DefaultScore(in)
		}),
	)
	n1 := testNode(t, "n1")
	b.Apply([]selector.Node{n1})
	b.Report(context.Background(), "n1", "", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	b.Report(context.Background(), "n1", "Subscribe", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 100 * time.Millisecond})
	b.Report(context.Background(), "n1", "Subscribe", selector.DoneInfo{Outcome: selector.OutcomeNodeError})

	// 打分发生在本次选点计入在途之前：第一次选点看到的是此前已有的负载，也就是零。
	if got := pickDone(t, b, []selector.Node{n1}, "Subscribe", selector.DoneInfo{Outcome: selector.OutcomeCanceled}); got != "n1" {
		t.Fatalf("pick = %s, want n1", got)
	}
	if len(inputs) != 1 {
		t.Fatalf("score func was called %d times, want once for the single eligible candidate", len(inputs))
	}
	in := inputs[0]
	if in.Node == nil || in.Node.ID() != "n1" || in.Operation != "stream" || in.Weight != 100 {
		t.Fatalf("ScoreInput identity = %+v, want node n1, operation stream and weight 100", in)
	}
	if in.Inflight != 0 || in.OpInflight != 0 {
		t.Fatalf("ScoreInput inflight = %d / %d, want 0 / 0 before this pick is counted", in.Inflight, in.OpInflight)
	}
	assertFloat(t, "Latency", in.Latency, 0.1)
	assertFloat(t, "ErrorRate", in.ErrorRate, 0.2)
	assertFloat(t, "NodePenalty", in.NodePenalty, 1)
	assertFloat(t, "ExplorationBase", in.ExplorationBase, 0.1)
	if in.LatencySamples != 1 || in.UnavailableRate != 0 {
		t.Fatalf("ScoreInput samples = %+v, want one latency sample and no unavailable rate", in)
	}
	if in.CustomState != "custom:stream" {
		t.Fatalf("ScoreInput CustomState = %v, want the state left by the StateUpdater", in.CustomState)
	}

	// 一个尚未回灌的选点挂在途上时，下一次打分看到节点级与 Operation 级在途数各为 1。
	// 挂起的那个选点自己也打了一次分，所以这里是第 3 份输入。
	_, pending, err := b.Pick(context.Background(), selector.PickRequest{Operation: "Subscribe"}, []selector.Node{n1})
	if err != nil {
		t.Fatalf("pending Pick: %v", err)
	}
	pickDone(t, b, []selector.Node{n1}, "Subscribe", selector.DoneInfo{Outcome: selector.OutcomeCanceled})
	if calls := len(inputs); calls != 3 || inputs[2].Inflight != 1 || inputs[2].OpInflight != 1 {
		last := inputs[calls-1]
		t.Fatalf("ScoreInput calls = %d, last inflight = %d / %d, want 3 calls and 1 / 1 on the last", calls, last.Inflight, last.OpInflight)
	}
	pending(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeCanceled})
}

// WithScoreFunc 整体替换内置公式：选点只看自定义函数的返回值，内置的延迟、错误率与罚分都不再参与。
func TestBalancerWithScoreFuncReplacesTheBuiltinFormula(t *testing.T) {
	b, _ := frozenBalancer(WithScoreFunc(func(in ScoreInput) float64 {
		if in.Node.ID() == "slow" {
			return 1
		}
		return 2
	}))
	fast, slow := testNode(t, "fast"), testNode(t, "slow")
	pool := []selector.Node{fast, slow}
	// 内置公式下 fast 的 10ms 远胜 slow 的 1s，且 slow 还背着一次节点故障；自定义打分让 slow 恒当选。
	b.Report(context.Background(), "fast", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	b.Report(context.Background(), "slow", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: time.Second})
	b.Report(context.Background(), "slow", "read", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	for range 3 {
		if got := pickDone(t, b, pool, "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond}); got != "slow" {
			t.Fatalf("pick = %s, want slow: the custom score must decide", got)
		}
	}
}

// 自定义打分只看到通过健康门禁的候选：冷却中的节点不参与打分，也不会当选。
func TestBalancerWithScoreFuncSkipsGatedCandidates(t *testing.T) {
	var scored []string
	b, _ := frozenBalancer(WithScoreFunc(func(in ScoreInput) float64 {
		scored = append(scored, in.Node.ID())
		return 1
	}))
	cooled, ready := testNode(t, "cooled"), testNode(t, "ready")
	pool := []selector.Node{cooled, ready}
	b.Report(context.Background(), "cooled", "read", selector.DoneInfo{Outcome: selector.OutcomeRateLimited, RetryAfter: time.Minute})
	if got := pickDone(t, b, pool, "read", selector.DoneInfo{Outcome: selector.OutcomeCanceled}); got != "ready" {
		t.Fatalf("pick = %s, want ready", got)
	}
	if !slices.Equal(scored, []string{"ready"}) {
		t.Fatalf("scored candidates = %v, want only ready: a cooled node never reaches the score func", scored)
	}
}

// 自定义打分返回 NaN / ±Inf 的候选按极大代价处理：输给任何有限分数，-Inf 也不会因为「更小」而胜出；
// 全部候选都非有限时仍按平手轮转选出节点，Pick 不会因为打分函数失手而选不出。
func TestBalancerCustomScoreFallsBackOnNaNAndInf(t *testing.T) {
	success := selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond}
	t.Run("a finite score beats every non-finite one", func(t *testing.T) {
		b, _ := frozenBalancer(WithScoreFunc(func(in ScoreInput) float64 {
			switch in.Node.ID() {
			case "nan":
				return math.NaN()
			case "posinf":
				return math.Inf(1)
			case "neginf":
				return math.Inf(-1)
			}
			return 1
		}))
		pool := []selector.Node{testNode(t, "nan"), testNode(t, "posinf"), testNode(t, "neginf"), testNode(t, "finite")}
		for range 4 {
			if got := pickDone(t, b, pool, "read", success); got != "finite" {
				t.Fatalf("pick = %s, want finite: non-finite scores must lose to any finite score", got)
			}
		}
	})
	t.Run("all non-finite still picks by rotation", func(t *testing.T) {
		b, _ := frozenBalancer(WithScoreFunc(func(ScoreInput) float64 { return math.NaN() }))
		pool := []selector.Node{testNode(t, "a"), testNode(t, "b")}
		var got []string
		for range 4 {
			got = append(got, pickDone(t, b, pool, "read", success))
		}
		if want := []string{"a", "b", "a", "b"}; !slices.Equal(got, want) {
			t.Fatalf("picks = %v, want %v: a broken score func must not make Pick fail", got, want)
		}
	})
}

// WithScoreFunc(nil) 被忽略，保持内置公式：延迟 10ms 的 fast 仍然胜过 1s 的 slow。
func TestWithScoreFuncNilKeepsTheBuiltinFormula(t *testing.T) {
	b, _ := frozenBalancer(WithScoreFunc(nil))
	fast, slow := testNode(t, "fast"), testNode(t, "slow")
	pool := []selector.Node{fast, slow}
	b.Report(context.Background(), "fast", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond})
	b.Report(context.Background(), "slow", "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: time.Second})
	for range 2 {
		if got := pickDone(t, b, pool, "read", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Duration: 10 * time.Millisecond}); got != "fast" {
			t.Fatalf("pick = %s, want fast under the builtin formula", got)
		}
	}
}
