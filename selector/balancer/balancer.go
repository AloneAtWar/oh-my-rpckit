package balancer

import (
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// Builder 构造独立的 Balancer。
type Builder struct{ opts []Option }

// NewBuilder 返回 BalancerBuilder。
func NewBuilder(opts ...Option) selector.BalancerBuilder { return &Builder{opts: slices.Clone(opts)} }

// Build 按选项创建新的 Balancer。
func (b *Builder) Build() selector.Balancer { return New(b.opts...) }

// Balancer 是按节点与操作维护状态的有状态均衡器。
type Balancer struct {
	mu      sync.Mutex
	cfg     config
	nodes   map[string]*nodeState
	pending []stateEvent
	// pickSeq 是成功选点的单调序号：每次 commitPick 加一，记到当选 Operation 的 lastPickSeq 上。
	pickSeq uint64
}

type nodeState struct {
	node           selector.Node
	ops            map[string]*opState
	custom         any
	totalInflight  int64
	continuous     int
	cooldownUntil  time.Time
	cooldownStreak int
	circuit        Circuit
	circuitUntil   time.Time
	halfInflight   int64
	// nodePenalty 是节点级罚分在 nodePenaltyAt 这一刻的水位，读取前先结算（见 node_penalty.go）。
	nodePenalty   float64
	nodePenaltyAt time.Time
	// nodeFaults 是节点级连续故障数，只由节点级反馈增减，不被单个 Operation 的成功清零。
	nodeFaults  int
	nodeFaultAt time.Time
}

type opState struct {
	inflight         int64
	latency          float64
	errorRate        float64
	latencySamples   int64
	errorSamples     int64
	unsupportedUntil time.Time
	lastUsed         time.Time
	// unavailRate 是 OutcomeDataUnavailable 比例的 EWMA，只参与打分；unavailSamples 独立于
	// latencySamples 与 errorSamples，所以只回过缺数据的节点在快照里 Samples 仍为零。
	unavailRate    float64
	unavailSamples int64
	// lastPickSeq 是这个 Operation 最近一次当选时的 pickSeq，零表示从未被选中。
	lastPickSeq uint64
}

// New 创建 Balancer。
func New(opts ...Option) *Balancer {
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Balancer{cfg: cfg, nodes: make(map[string]*nodeState)}
}

// Apply 用全量拓扑同步节点，移除的节点状态随拓扑下线清理。
func (b *Balancer) Apply(nodes []selector.Node) {
	b.mu.Lock()
	keep := make(map[string]selector.Node, len(nodes))
	for _, node := range nodes {
		if node != nil {
			keep[node.ID()] = node
		}
	}
	for id := range b.nodes {
		if _, ok := keep[id]; !ok {
			delete(b.nodes, id)
		}
	}
	for id, node := range keep {
		state := b.nodes[id]
		if state == nil {
			state = &nodeState{ops: make(map[string]*opState)}
			b.nodes[id] = state
		}
		state.node = node
	}
	b.mu.Unlock()
}

// Report 记录一次带外反馈，未知节点按需创建状态。op 传入空串时是节点级反馈：它属于节点本身而不是某个
// Operation，记到节点级罚分与连续故障数上，对所有 Operation 的选点生效（见 node_penalty.go）。
// info.Outcome 为 OutcomeObserved 时仅执行 StateUpdater 更新自定义状态，不创建或污染 Operation 统计，
// 也不改变延迟、错误率、连续失败、冷却与熔断状态。
func (b *Balancer) Report(ctx context.Context, nodeID, op string, info selector.DoneInfo) {
	if nodeID == "" {
		return
	}
	if op == "" {
		b.recordNodeReport(ctx, nodeID, info)
		return
	}
	b.record(ctx, nodeID, op, info, time.Time{}, false, false)
}

// Pick 从候选集中选择运行代价最低的节点，并返回幂等记账回调。
func (b *Balancer) Pick(ctx context.Context, req selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if len(nodes) == 0 {
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonEmptyPool}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now, op := b.cfg.clock(), b.normalize(req.Operation)
	b.mu.Lock()
	views, counts, shortest := b.eligibleLocked(nodes, op, now)
	events := b.takePendingLocked()
	b.mu.Unlock()
	b.emit(events)
	if len(views) == 0 {
		return nil, nil, unavailable(counts, shortest)
	}
	if b.cfg.gate != nil {
		filtered, gateErr := b.cfg.gate(ctx, req, slices.Clone(views))
		if len(filtered) == 0 {
			if gateErr == nil {
				gateErr = &selector.UnavailableError{Reason: selector.ReasonAllFiltered}
			}
			return nil, nil, gateErr
		}
		views = filtered
	}
	selected, start, pickedHalfOpen, commitCounts, commitShortest, commitEvents := b.commitPick(views, op, now)
	b.emit(commitEvents)
	if selected == nil {
		return nil, nil, unavailable(commitCounts, commitShortest)
	}
	var once atomic.Bool
	return selected, func(doneCtx context.Context, info selector.DoneInfo) {
		if once.CompareAndSwap(false, true) {
			b.record(doneCtx, selected.ID(), op, info, start, true, pickedHalfOpen)
		}
	}, nil
}

// Snapshot 返回按 NodeID 排序的只读状态快照。
func (b *Balancer) Snapshot() []NodeSnapshot {
	b.mu.Lock()
	now := b.cfg.clock()
	out := make([]NodeSnapshot, 0, len(b.nodes))
	for id, state := range b.nodes {
		b.expireLocked(id, state, now)
		b.settleNodeLocked(state, now)
		ops := make([]OpSnapshot, 0, len(state.ops))
		for operation, item := range state.ops {
			ops = append(ops, OpSnapshot{Operation: operation, Inflight: item.inflight, Latency: item.latency, ErrorRate: item.errorRate, Samples: item.latencySamples + item.errorSamples, UnsupportedUntil: item.unsupportedUntil, UnavailableRate: item.unavailRate})
		}
		sort.Slice(ops, func(i, j int) bool { return ops[i].Operation < ops[j].Operation })
		out = append(out, NodeSnapshot{NodeID: id, Inflight: state.totalInflight, Circuit: state.circuit, ConsecutiveFailures: state.continuous, CooldownUntil: state.cooldownUntil, CircuitUntil: state.circuitUntil, CustomState: state.custom, Ops: ops, NodePenalty: state.nodePenalty, NodeFaults: state.nodeFaults})
	}
	events := b.takePendingLocked()
	b.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	b.emit(events)
	return out
}

func (b *Balancer) normalize(op string) string {
	if b.cfg.normalize != nil {
		return b.cfg.normalize(op)
	}
	return op
}
func (b *Balancer) ensureLocked(id string, node selector.Node) *nodeState {
	state := b.nodes[id]
	if state == nil {
		state = &nodeState{node: node, ops: make(map[string]*opState)}
		b.nodes[id] = state
	}
	if node != nil {
		state.node = node
	}
	return state
}
func (b *Balancer) opLocked(state *nodeState, op string, now time.Time) (string, bool) {
	if item, ok := state.ops[op]; ok {
		item.lastUsed = now
		return op, false
	}
	overflow := false
	if b.cfg.maxOps > 0 && len(state.ops) >= b.cfg.maxOps {
		for key, item := range state.ops {
			if item.inflight == 0 && !item.unsupportedUntil.After(now) && now.Sub(item.lastUsed) > b.cfg.unsupportedTTL {
				delete(state.ops, key)
			}
		}
		if len(state.ops) >= b.cfg.maxOps {
			op = ""
			overflow = true
		}
	}
	if state.ops[op] == nil {
		state.ops[op] = &opState{}
	}
	state.ops[op].lastUsed = now
	return op, overflow
}
func (b *Balancer) eligibleLocked(nodes []selector.Node, op string, now time.Time) ([]NodeView, reasonCounts, time.Duration) {
	var views []NodeView
	var counts reasonCounts
	var shortest time.Duration
	for _, node := range nodes {
		if node == nil {
			continue
		}
		state := b.ensureLocked(node.ID(), node)
		b.expireLocked(node.ID(), state, now)
		resolvedOp, _ := b.opLocked(state, op, now)
		if b.gatedLocked(state, state.ops[resolvedOp], now, &counts, &shortest) {
			continue
		}
		views = append(views, NodeView{Node: node, Inflight: state.totalInflight, Circuit: state.circuit, CustomState: state.custom})
	}
	return views, counts, shortest
}

type reasonCounts struct{ cooldown, inflight, circuit, unsupported int }

func (b *Balancer) expireLocked(id string, state *nodeState, now time.Time) {
	if !state.cooldownUntil.IsZero() && !state.cooldownUntil.After(now) {
		state.cooldownUntil, state.cooldownStreak = time.Time{}, 0
	}
	if state.circuit == CircuitOpen && !state.circuitUntil.After(now) {
		state.circuit, state.halfInflight = CircuitHalfOpen, 0
		if id != "" {
			b.pending = append(b.pending, stateEvent{circuit: true, id: id, from: CircuitOpen, to: CircuitHalfOpen})
		}
	}
}
func (b *Balancer) takePendingLocked() []stateEvent {
	events := b.pending
	b.pending = nil
	return events
}
func (b *Balancer) emit(events []stateEvent) {
	for _, event := range events {
		b.fire(event)
	}
}

// fire 在锁外触发 event 对应的状态回调；event 每次只表示一种转换。
func (b *Balancer) fire(event stateEvent) {
	switch {
	case event.circuit && b.cfg.hooks.OnCircuitChange != nil:
		b.cfg.hooks.OnCircuitChange(event.id, event.from, event.to)
	case event.cooldown && b.cfg.hooks.OnCooldown != nil:
		b.cfg.hooks.OnCooldown(event.id, event.wait)
	case event.unsupported && b.cfg.hooks.OnUnsupported != nil:
		b.cfg.hooks.OnUnsupported(event.id, event.op, event.until)
	}
}
func unavailable(c reasonCounts, shortest time.Duration) *selector.UnavailableError {
	switch {
	case c.cooldown > 0:
		return &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: shortest}
	case c.inflight > 0:
		return &selector.UnavailableError{Reason: selector.ReasonRateLimited, Detail: "max inflight reached"}
	case c.circuit > 0:
		return &selector.UnavailableError{Reason: selector.ReasonCircuitOpen}
	case c.unsupported > 0:
		return &selector.UnavailableError{Reason: selector.ReasonAllFiltered}
	default:
		return &selector.UnavailableError{Reason: selector.ReasonAllFiltered}
	}
}

type stateEvent struct {
	circuit     bool
	id          string
	from, to    Circuit
	cooldown    bool
	wait        time.Duration
	unsupported bool
	op          string
	until       time.Time
}

func (b *Balancer) record(_ context.Context, nodeID, op string, info selector.DoneInfo, start time.Time, inflight, pickedHalfOpen bool) {
	now := b.cfg.clock()
	outcome := info.Outcome
	if outcome == selector.OutcomeAuto {
		outcome = inferOutcome(info.Err)
	}
	var event stateEvent
	b.mu.Lock()
	state := b.nodes[nodeID]
	if state == nil {
		if inflight {
			b.mu.Unlock()
			return
		}
		state = b.ensureLocked(nodeID, nil)
	}
	b.expireLocked(nodeID, state, now)
	pending := b.takePendingLocked()
	// 带外纯观测反馈不碰 Operation 槽位与健康统计，只刷新自定义状态。
	if outcome == selector.OutcomeObserved && !inflight {
		if b.cfg.updater != nil {
			state.custom = b.cfg.updater(state.custom, b.normalize(op), info)
		}
		b.mu.Unlock()
		b.emit(pending)
		return
	}
	op, overflow := b.opLocked(state, b.normalize(op), now)
	item := state.ops[op]
	if inflight && item.inflight > 0 {
		item.inflight--
		state.totalInflight--
		if pickedHalfOpen && state.halfInflight > 0 {
			state.halfInflight--
		}
	}
	duration := info.Duration
	if duration <= 0 && inflight {
		duration = now.Sub(start)
	}
	event = b.applyOutcome(state, item, outcome, info, duration, nodeID, op, overflow, now)
	if b.cfg.updater != nil {
		state.custom = b.cfg.updater(state.custom, op, info)
	}
	b.mu.Unlock()
	b.emit(pending)
	b.fire(event)
}

func (b *Balancer) applyOutcome(state *nodeState, item *opState, outcome selector.Outcome, info selector.DoneInfo, duration time.Duration, nodeID, op string, overflow bool, now time.Time) stateEvent {
	var event stateEvent
	switch outcome {
	case selector.OutcomeSuccess:
		if duration > 0 {
			b.updateLatencyEWMA(item, duration.Seconds())
		}
		b.updateErrorEWMA(item, 0)
		b.updateUnavailEWMA(item, 0)
		state.continuous, state.cooldownStreak = 0, 0
		if state.circuit == CircuitHalfOpen {
			event = stateEvent{circuit: true, id: nodeID, from: state.circuit, to: CircuitClosed}
			state.circuit, state.circuitUntil = CircuitClosed, time.Time{}
			state.nodeFaults, state.nodeFaultAt = 0, time.Time{}
		}
	case selector.OutcomeNodeError:
		b.updateErrorEWMA(item, 1)
		state.continuous++
		if state.circuit == CircuitHalfOpen || state.continuous >= b.cfg.threshold {
			event = stateEvent{circuit: true, id: nodeID, from: state.circuit, to: CircuitOpen}
			state.circuit, state.circuitUntil, state.continuous = CircuitOpen, now.Add(b.cfg.circuitDuration), 0
		}
	case selector.OutcomeRateLimited:
		event = b.cooldown(state, info.RetryAfter, nodeID, now)
	case selector.OutcomeUnsupported:
		if !overflow {
			item.unsupportedUntil = now.Add(b.cfg.unsupportedTTL)
			event = stateEvent{unsupported: true, id: nodeID, op: op, until: item.unsupportedUntil}
		}
	case selector.OutcomeDataUnavailable:
		// 缺数据只软降权：不采样延迟、不累计连续失败、不触发熔断或冷却。
		b.updateUnavailEWMA(item, 1)
	}
	return event
}

// cooldown 让节点进入限流冷却：显式 RetryAfter 优先，否则按 cooldownStreak 指数退避。
func (b *Balancer) cooldown(state *nodeState, retryAfter time.Duration, nodeID string, now time.Time) stateEvent {
	state.cooldownStreak++
	wait := retryAfter
	if wait <= 0 {
		wait = backoff(b.cfg.cooldownBase, state.cooldownStreak-1, b.cfg.cooldownMax)
	}
	state.cooldownUntil = now.Add(wait)
	return stateEvent{cooldown: true, id: nodeID, wait: wait}
}
func (b *Balancer) updateLatencyEWMA(item *opState, value float64) {
	if item.latencySamples == 0 {
		item.latency = value
	} else {
		item.latency = b.cfg.alpha*value + (1-b.cfg.alpha)*item.latency
	}
	item.latencySamples++
}
func (b *Balancer) updateErrorEWMA(item *opState, value float64) {
	if item.errorSamples == 0 {
		item.errorRate = value
	} else {
		item.errorRate = b.cfg.alpha*value + (1-b.cfg.alpha)*item.errorRate
	}
	item.errorSamples++
}
func (b *Balancer) updateUnavailEWMA(item *opState, value float64) {
	if item.unavailSamples == 0 {
		item.unavailRate = value
	} else {
		item.unavailRate = b.cfg.alpha*value + (1-b.cfg.alpha)*item.unavailRate
	}
	item.unavailSamples++
}
func inferOutcome(err error) selector.Outcome {
	if err == nil {
		return selector.OutcomeSuccess
	}
	if errors.Is(err, context.Canceled) {
		return selector.OutcomeCanceled
	}
	return selector.OutcomeNodeError
}
func backoff(base time.Duration, exponent int, limit time.Duration) time.Duration {
	if exponent < 0 {
		exponent = 0
	}
	if exponent > 62 {
		exponent = 62
	}
	d := base
	for i := 0; i < exponent && d < limit; i++ {
		if d > limit/2 {
			return limit
		}
		d *= 2
	}
	if d > limit {
		return limit
	}
	return d
}
