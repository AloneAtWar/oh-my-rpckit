package balancer

import (
	"context"
	"math"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// 本文件是节点级带外反馈的落点：Report(ctx, nodeID, "", info) 传入空 Operation，表示这次观测属于节点本身
// 而不是某一个 RPC method——典型来源是 EVM 拉块阶段的同节点视图不一致（dialect.WithReporter）。
//
// 节点级故障记两样东西，都不属于任何 Operation：
//   - 时间衰减的节点级罚分：每次故障加一，按 circuitDuration 半衰期指数衰减，放大该节点全部 Operation 的
//     选点分数（见 score）。一次故障就是 5 倍，坏节点立即让位；偶发的一次重组错配在一两分钟内自然衰减回去。
//   - 独立的节点级连续故障数：不被单个 Operation 的成功清零，静默超过 circuitDuration 自动归零，达到
//     threshold 时熔断。
//
// 节点级反馈不创建 state.ops[""]：那个空桶属于 WithMaxTrackedOps 溢出的 Operation（见 opLocked）。

const (
	// nodePenaltyMax 是节点级罚分的水位上限：默认阈值下第 5 次故障就熔断，累不到这里；阈值调高时
	// 罚分最多把分数放大到 17 倍。
	nodePenaltyMax = 4.0
	// nodePenaltyEpsilon 是结算后的罚分下限，低于它直接归零。
	nodePenaltyEpsilon = 1e-9
)

func (b *Balancer) recordNodeReport(_ context.Context, nodeID string, info selector.DoneInfo) {
	now := b.cfg.clock()
	outcome := info.Outcome
	if outcome == selector.OutcomeAuto {
		outcome = inferOutcome(info.Err)
	}
	b.mu.Lock()
	state := b.ensureLocked(nodeID, nil)
	b.expireLocked(nodeID, state, now)
	pending := b.takePendingLocked()
	event := b.applyNodeOutcome(state, outcome, info, nodeID, now)
	if b.cfg.updater != nil {
		state.custom = b.cfg.updater(state.custom, "", info)
	}
	b.mu.Unlock()
	b.emit(pending)
	b.fire(event)
}

// applyNodeOutcome 把一次节点级反馈记到节点上。取消、缺数据、不支持与纯观测没有节点级健康语义，什么都不记。
func (b *Balancer) applyNodeOutcome(state *nodeState, outcome selector.Outcome, info selector.DoneInfo, nodeID string, now time.Time) stateEvent {
	switch outcome {
	case selector.OutcomeSuccess:
		return b.nodeSuccess(state, nodeID)
	case selector.OutcomeNodeError:
		return b.nodeFault(state, nodeID, now)
	case selector.OutcomeRateLimited:
		return b.cooldown(state, info.RetryAfter, nodeID, now)
	}
	return stateEvent{}
}

func (b *Balancer) nodeFault(state *nodeState, nodeID string, now time.Time) stateEvent {
	b.settleNodeLocked(state, now)
	state.nodePenalty = min(nodePenaltyMax, state.nodePenalty+1)
	state.nodeFaults++
	state.nodePenaltyAt, state.nodeFaultAt = now, now
	if state.circuit != CircuitHalfOpen && state.nodeFaults < b.cfg.threshold {
		return stateEvent{}
	}
	event := stateEvent{circuit: true, id: nodeID, from: state.circuit, to: CircuitOpen}
	state.circuit, state.circuitUntil = CircuitOpen, now.Add(b.cfg.circuitDuration)
	state.nodeFaults, state.continuous = 0, 0
	return event
}

func (*Balancer) nodeSuccess(state *nodeState, nodeID string) stateEvent {
	state.nodePenalty, state.nodePenaltyAt = 0, time.Time{}
	state.nodeFaults, state.nodeFaultAt = 0, time.Time{}
	state.continuous, state.cooldownStreak = 0, 0
	if state.circuit != CircuitHalfOpen {
		return stateEvent{}
	}
	state.circuit, state.circuitUntil = CircuitClosed, time.Time{}
	return stateEvent{circuit: true, id: nodeID, from: CircuitHalfOpen, to: CircuitClosed}
}

// settleNodeLocked 把节点级状态结算到 now：罚分按半衰期衰减到位，连续故障数在静默超过 circuitDuration 后归零。
func (b *Balancer) settleNodeLocked(state *nodeState, now time.Time) {
	if state.nodePenalty > 0 && now.After(state.nodePenaltyAt) {
		state.nodePenalty = decayNodePenalty(state.nodePenalty, now.Sub(state.nodePenaltyAt), b.cfg.circuitDuration)
		state.nodePenaltyAt = now
	}
	if state.nodeFaults > 0 && now.Sub(state.nodeFaultAt) > b.cfg.circuitDuration {
		state.nodeFaults, state.nodeFaultAt = 0, time.Time{}
	}
}

// decayNodePenalty 返回罚分经过 elapsed 之后的剩余值：每过一个 halfLife 减半，微小值归零。
func decayNodePenalty(penalty float64, elapsed, halfLife time.Duration) float64 {
	decayed := penalty * math.Pow(0.5, float64(elapsed)/float64(halfLife))
	if decayed < nodePenaltyEpsilon {
		return 0
	}
	return decayed
}
