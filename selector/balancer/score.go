package balancer

import (
	"math"
	"slices"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// 本文件是选点打分的落点：commitPick 先对候选做健康门禁，再给通过门禁的候选打分，分数最低的当选。

const (
	// explorationLatency 是探索基线的兜底值（50ms）：候选集里没有任何延迟样本时，无样本节点按它比较。
	explorationLatency = 0.05
	// scorePenaltyWeight 是错误率、缺数据率与节点级罚分放大分数的权重：比率为 1 时分数放大到 5 倍。
	scorePenaltyWeight = 4.0
)

// ScoreInput 是交给 ScoreFunc 的一次候选打分输入，全部是选点时刻的只读值拷贝，打分函数不得修改
// Node.Metadata 或阻塞。没有延迟样本时 Latency 无意义，应改用 ExplorationBase。
type ScoreInput struct {
	// Node 是候选节点。
	Node selector.Node
	// Operation 是规范化后的操作名。
	Operation string
	// Weight 是节点权重，未设置 InitialWeight 时为 100。
	Weight int64
	// Inflight 是该节点所有操作的在途总数。
	Inflight int64
	// OpInflight 是该节点在 Operation 上的在途数。
	OpInflight int64
	// Latency 是 Operation 的延迟 EWMA，单位秒。
	Latency float64
	// LatencySamples 是延迟样本数，为零表示 Latency 尚无样本。
	LatencySamples int64
	// ErrorRate 是 Operation 的错误率 EWMA。
	ErrorRate float64
	// UnavailableRate 是 Operation 的缺数据率 EWMA。
	UnavailableRate float64
	// NodePenalty 是快照时刻已结算的节点级罚分。
	NodePenalty float64
	// ExplorationBase 是无延迟样本节点的探索基线，单位秒。
	ExplorationBase float64
	// CustomState 是 StateUpdater 写入的自定义状态。
	CustomState any
}

// ScoreFunc 给一个通过健康门禁的候选打分：返回值是运行代价，越低越优先。它在 Balancer 内部锁内被
// 调用，必须并发安全、不得阻塞，也不得回调同一个 Balancer。
type ScoreFunc func(ScoreInput) float64

// candidate 是通过健康门禁、参与打分的一个候选节点。
type candidate struct {
	node   selector.Node
	state  *nodeState
	item   *opState
	weight int64
}

func (b *Balancer) commitPick(views []NodeView, op string, now time.Time) (selector.Node, time.Time, bool, reasonCounts, time.Duration, []stateEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var counts reasonCounts
	var shortest time.Duration
	eligible := make([]candidate, 0, len(views))
	for _, view := range views {
		if view.Node == nil {
			continue
		}
		state := b.nodes[view.Node.ID()]
		if state == nil {
			continue
		}
		state.node = view.Node
		b.expireLocked(view.Node.ID(), state, now)
		resolvedOp, _ := b.opLocked(state, op, now)
		item := state.ops[resolvedOp]
		if b.gatedLocked(state, item, now, &counts, &shortest) {
			continue
		}
		weight := int64(100)
		if ptr := view.Node.InitialWeight(); ptr != nil && *ptr > 0 {
			weight = *ptr
		}
		b.settleNodeLocked(state, now)
		eligible = append(eligible, candidate{node: view.Node, state: state, item: item, weight: weight})
	}
	if len(eligible) == 0 {
		return nil, time.Time{}, false, counts, shortest, b.takePendingLocked()
	}
	baseline := explorationBaseline(eligible)
	custom := b.cfg.scoreFn
	var chosen candidate
	var chosenSeq uint64
	best := math.MaxFloat64
	for i, c := range eligible {
		s := score(c, baseline)
		if custom != nil {
			s = finiteScore(custom(scoreInput(c, op, baseline)))
		}
		// 平手时选最久未被选中的：从未被选中（lastPickSeq 为零）的优先，其次 lastPickSeq 最小的。
		if i == 0 || s < best || (s == best && c.item.lastPickSeq < chosenSeq) {
			best, chosen, chosenSeq = s, c, c.item.lastPickSeq
		}
	}
	b.pickSeq++
	chosen.item.lastPickSeq = b.pickSeq
	chosen.item.inflight++
	chosen.state.totalInflight++
	if chosen.state.circuit == CircuitHalfOpen {
		chosen.state.halfInflight++
	}
	return chosen.node, now, chosen.state.circuit == CircuitHalfOpen, counts, shortest, b.takePendingLocked()
}

// gatedLocked 是候选节点的基本健康门禁：冷却、熔断、能力黑名单与并发上限。被拦下的节点记入 counts
// （冷却时顺带记下最短剩余时间）并返回 true。
func (b *Balancer) gatedLocked(state *nodeState, item *opState, now time.Time, counts *reasonCounts, shortest *time.Duration) bool {
	switch {
	case state.cooldownUntil.After(now):
		counts.cooldown++
		if d := state.cooldownUntil.Sub(now); *shortest == 0 || d < *shortest {
			*shortest = d
		}
		return true
	case state.circuit == CircuitOpen:
		counts.circuit++
		return true
	case item.unsupportedUntil.After(now):
		counts.unsupported++
		return true
	case b.cfg.maxInflight > 0 && state.totalInflight >= b.cfg.maxInflight:
		counts.inflight++
		return true
	case state.circuit == CircuitHalfOpen && state.halfInflight >= b.cfg.halfOpenMax:
		counts.inflight++
		return true
	}
	return false
}

// explorationBaseline 返回这次选点里无样本节点的探索基线：通过门禁的候选中已有延迟样本者的延迟中位数
// （偶数个取中间两个的平均），一个都没有时回退到 50ms。新入池的节点因此总有机会被探测，但不会永久压过
// 比 50ms 慢的健康节点。
func explorationBaseline(eligible []candidate) float64 {
	var sampled []float64
	for _, c := range eligible {
		if c.item.latencySamples > 0 {
			sampled = append(sampled, c.item.latency)
		}
	}
	if len(sampled) == 0 {
		return explorationLatency
	}
	slices.Sort(sampled)
	middle := len(sampled) / 2
	if len(sampled)%2 == 1 {
		return sampled[middle]
	}
	return (sampled[middle-1] + sampled[middle]) / 2
}

// DefaultScore 是内置打分公式，也是 WithScoreFunc 未配置时 commitPick 使用的公式。它返回候选的运行
// 代价，越低越优先：
// 延迟 × (1 + 并发) × (1 + 错误率×4) × (1 + 缺数据率×4) × (1 + 节点级罚分×4) ÷ 权重。
// 没有延迟样本的节点按探索基线 in.ExplorationBase 参与比较（此时 in.Latency 是 0）。自定义 ScoreFunc
// 可以以它为基础再缩放：非正权重按 1 处理，直接传入零值的 Weight 也不会得到 +Inf 或 NaN。
func DefaultScore(in ScoreInput) float64 {
	latency := in.Latency
	if in.LatencySamples == 0 {
		latency = in.ExplorationBase
	}
	return latency * (1 + float64(in.Inflight)) *
		(1 + in.ErrorRate*scorePenaltyWeight) *
		(1 + in.UnavailableRate*scorePenaltyWeight) *
		(1 + in.NodePenalty*scorePenaltyWeight) /
		float64(max(in.Weight, 1))
}

// score 返回候选在内置公式下的运行代价；未配置 ScoreFunc 时 commitPick 直接走这里，不经过打分回调。
func score(c candidate, baseline float64) float64 {
	return DefaultScore(scoreInput(c, "", baseline))
}

// scoreInput 把候选在选点时刻的状态拷贝成交给 ScoreFunc 的只读输入。
func scoreInput(c candidate, op string, baseline float64) ScoreInput {
	return ScoreInput{
		Node:            c.node,
		Operation:       op,
		Weight:          c.weight,
		Inflight:        c.state.totalInflight,
		OpInflight:      c.item.inflight,
		Latency:         c.item.latency,
		LatencySamples:  c.item.latencySamples,
		ErrorRate:       c.item.errorRate,
		UnavailableRate: c.item.unavailRate,
		NodePenalty:     c.state.nodePenalty,
		ExplorationBase: baseline,
		CustomState:     c.state.custom,
	}
}

// finiteScore 把自定义打分返回的 NaN 与 ±Inf 回退为极大代价：这样的候选输给任何有限分数，
// 只有全部候选都非有限时才会按平手轮转当选，Pick 不会因为打分函数失手而选不出节点。
func finiteScore(s float64) float64 {
	if math.IsNaN(s) || math.IsInf(s, 0) {
		return math.MaxFloat64
	}
	return s
}
