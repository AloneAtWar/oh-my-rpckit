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
	var chosen candidate
	var chosenSeq uint64
	best := math.MaxFloat64
	for _, c := range eligible {
		// 平手时选最久未被选中的：从未被选中（lastPickSeq 为零）的优先，其次 lastPickSeq 最小的。
		if s := score(c, baseline); s < best || (s == best && c.item.lastPickSeq < chosenSeq) {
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

// score 返回候选的运行代价，越低越优先：
// 延迟 × (1 + 并发) × (1 + 错误率×4) × (1 + 缺数据率×4) × (1 + 节点级罚分×4) ÷ 权重。
// 没有延迟样本的节点按探索基线 baseline 参与比较。
func score(c candidate, baseline float64) float64 {
	latency := c.item.latency
	if c.item.latencySamples == 0 {
		latency = baseline
	}
	return latency * (1 + float64(c.state.totalInflight)) *
		(1 + c.item.errorRate*scorePenaltyWeight) *
		(1 + c.item.unavailRate*scorePenaltyWeight) *
		(1 + c.state.nodePenalty*scorePenaltyWeight) /
		float64(c.weight)
}
