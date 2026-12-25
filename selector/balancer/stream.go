package balancer

import (
	"maps"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// 本文件是流式 Profile 的落点：NewStreamStateUpdater 把 Streaming SDK 回灌的流事件维护成不可变的
// *StreamState，NewStreamScoreFunc 再按活跃流数、短命断流率与握手耗时打分。两者都只依赖 ScoreInput 与
// selector.DoneInfo，不认识 gRPC 或任何一条链。

const (
	// defaultStreamAlpha 是流状态各项 EWMA 的默认新样本权重。
	defaultStreamAlpha = 0.2
	// defaultShortDropWeight 是短命断流率放大分数的默认权重：比率为 1 时分数放大到 5 倍。
	defaultShortDropWeight = 4.0
	// defaultHandshakeWeight 是握手耗时放大分数的默认权重。
	defaultHandshakeWeight = 0.25
	// handshakeLatencyCap 是握手耗时参与打分的上限（秒）：更慢的握手不再继续放大分数，
	// 让活跃流数、短命断流率与节点罚分而不是握手耗时主导选点。
	handshakeLatencyCap = 5.0
)

// StreamState 是流式 Profile 存入 CustomState 的节点流画像，由 NewStreamStateUpdater 维护，存放形式
// 是 *StreamState。
//
// 它不可变：每次有效的反馈都返回一个新的 *StreamState，没有变化时返回原指针；活跃流集合做写时复制，
// 从不原地修改。因此候选集门禁经 NodeView、Snapshot 经 NodeSnapshot、ScoreFunc 经 ScoreInput 读到的引用
// 可以安全地长期持有，与 StateUpdater 的并发写没有数据竞争。
type StreamState struct {
	// ActiveStreams 是当前活跃（已握手、尚未终止）的流数。
	ActiveStreams int
	// HandshakeLatency 是握手耗时的 EWMA，单位秒。
	HandshakeLatency float64
	// HandshakeSamples 是握手样本数，为零表示 HandshakeLatency 尚无样本。
	HandshakeSamples int64
	// ShortDropRate 是短命断流比例的 EWMA：短命断流记 1，长命关闭记 0，每条流只在 Closed 时采样一次。
	ShortDropRate float64
	// DropSamples 是进入 ShortDropRate 的样本数。
	DropSamples int64
	// ObservedHeight 是流上观测到的最高链上高度，只单调递增；零表示尚未观测到。
	ObservedHeight uint64

	// activeIDs 是活跃流的 ID 集合，更新时整体替换，从不原地修改。
	activeIDs map[uint64]struct{}
}

// StreamStateConfig 配置 NewStreamStateUpdater。Balancer 只有一个 CustomState 槽位：流式 Profile 独占它，
// 需要并存其他自定义状态时请自行实现 StateUpdater，而不是再叠加一个 updater。
type StreamStateConfig struct {
	// Alpha 是 EWMA 的新样本权重，默认 0.2；不在 (0, 1] 内时使用默认值。
	Alpha float64
}

// StreamScoreConfig 配置 NewStreamScoreFunc。零值即全部默认。
type StreamScoreConfig struct {
	// ShortDropWeight 是短命断流率放大分数的权重，默认 4.0；小于等于 0 时使用默认值。
	ShortDropWeight float64
	// HandshakeWeight 是握手耗时放大分数的权重，默认 0.25；小于等于 0 时使用默认值。
	HandshakeWeight float64
}

// StreamProfileConfig 是 StreamOptions 的一键配置：State 管流画像的 EWMA，Score 管打分权重。零值即全部默认。
type StreamProfileConfig struct {
	// State 配置流状态 updater。
	State StreamStateConfig
	// Score 配置流式打分函数。
	Score StreamScoreConfig
}

// NewStreamStateUpdater 返回消费流属性的 StateUpdater，可直接交给 WithStateUpdater。
//
// 它识别 selector 包定义的流属性，并把结果存成 *StreamState：
//   - KeyStreamEvent 为 StreamEventOpened：把 KeyStreamID 幂等地加入活跃集合并刷新 ActiveStreams；
//     DoneInfo.Duration 大于 0 时记一次握手耗时样本。ID 已活跃的重复 Opened 不改变任何状态。
//   - StreamEventHealthy：确保该流在活跃集合里（补上丢失的 Opened），不采样断流率——健康确认的
//     OutcomeSuccess 已经更新操作级错误率并收回 HalfOpen，再记一次 0 只会把闪断节点的断流率稀释掉。
//   - StreamEventClosed：幂等地移除该流并刷新 ActiveStreams（永不为负），再按 KeyStreamShortLived
//     在 ShortDropRate 上记 1（短命断流）或 0（长命关闭）。带 KeyStreamID 时只有真正移除了活跃流才记
//     这一次：重复的 Closed 与未知流的 Closed 原样返回，不带 ID 时照常记一次。
//   - KeyStreamObservedHeight：仅在高度超过已有值时单调更新 ObservedHeight。
//
// 反馈不带任何流属性时原样返回 prev，不触碰其他状态。Opened / Healthy / Closed 事件应带 KeyStreamID，
// 缺失时不改动活跃集合：Opened 只记握手样本，Closed 只记断流样本，Healthy 什么都不改。
func NewStreamStateUpdater(cfg StreamStateConfig) func(any, string, selector.DoneInfo) any {
	alpha := cfg.Alpha
	if alpha <= 0 || alpha > 1 {
		alpha = defaultStreamAlpha
	}
	return func(prev any, _ string, info selector.DoneInfo) any {
		next := applyStreamFeedback(streamStateOf(prev), info, alpha)
		if next == nil {
			return prev
		}
		return next
	}
}

// NewStreamScoreFunc 返回面向长连接的 ScoreFunc，可直接交给 WithScoreFunc。
//
// 选点回调只在握手期间计入 Balancer 自己的在途数，而一条流可以存活数小时，所以在途数反映不了节点
// 负载。这里改按 StreamState 打分：
//
//	(1 + 活跃流数) × (1 + 短命断流率×ShortDropWeight) × (1 + 错误率×4) × (1 + 节点级罚分×4)
//	× 握手因子 ÷ 权重
//
// 握手因子是 1 + min(握手耗时, 5s)×HandshakeWeight，没有握手样本时取 1。它对握手耗时只做温和缩放，
// 让活跃流数（Least-Connections）、短命断流率与节点罚分主导选点，而不是微秒级的 RTT 差异。
// 节点还没有 StreamState 时按零活跃流、零断流率、握手因子 1 参与比较。
func NewStreamScoreFunc(cfg StreamScoreConfig) ScoreFunc {
	shortDrop := cfg.ShortDropWeight
	if shortDrop <= 0 {
		shortDrop = defaultShortDropWeight
	}
	handshake := cfg.HandshakeWeight
	if handshake <= 0 {
		handshake = defaultHandshakeWeight
	}
	return func(in ScoreInput) float64 {
		var active int
		var drop float64
		handshakeFactor := 1.0
		if state, ok := in.CustomState.(*StreamState); ok && state != nil {
			active, drop = state.ActiveStreams, state.ShortDropRate
			if state.HandshakeSamples > 0 {
				handshakeFactor = 1 + min(state.HandshakeLatency, handshakeLatencyCap)*handshake
			}
		}
		return float64(1+active) * (1 + drop*shortDrop) *
			(1 + in.ErrorRate*scorePenaltyWeight) *
			(1 + in.NodePenalty*scorePenaltyWeight) *
			handshakeFactor /
			float64(max(in.Weight, 1))
	}
}

// StreamOptions 返回流式均衡 Profile 的选项组合：WithStateUpdater(NewStreamStateUpdater(cfg.State)) 与
// WithScoreFunc(NewStreamScoreFunc(cfg.Score))。需要候选集水位门禁时另行传 WithCandidateGate，例如
// NewWatermarkGate(WatermarkGateConfig{Read: StreamObservedHeight, ...})。
func StreamOptions(cfg StreamProfileConfig) []Option {
	return []Option{
		WithStateUpdater(NewStreamStateUpdater(cfg.State)),
		WithScoreFunc(NewStreamScoreFunc(cfg.Score)),
	}
}

// StreamObservedHeight 从候选视图的 CustomState 里读出流上观测到的最高高度，可直接作为
// NewWatermarkGate 的 Read。视图没有 *StreamState（含带类型的 nil 指针）或高度仍为零时返回 (0, false)。
func StreamObservedHeight(view NodeView) (uint64, bool) {
	state, ok := view.CustomState.(*StreamState)
	if !ok || state == nil || state.ObservedHeight == 0 {
		return 0, false
	}
	return state.ObservedHeight, true
}

// streamStateOf 取出 prev 里的流画像；prev 不是 *StreamState（含尚未初始化）时返回 nil。
func streamStateOf(prev any) *StreamState {
	state, _ := prev.(*StreamState)
	return state
}

// applyStreamFeedback 把一次反馈里的流属性不可变地应用到 state 上：有变化时返回新的 *StreamState，
// 没有变化时返回 state 本身（state 为 nil 时仍是 nil，交还给调用方保留原 prev）。
func applyStreamFeedback(state *StreamState, info selector.DoneInfo, alpha float64) *StreamState {
	event, _ := selector.GetAttr(info.Attrs, selector.KeyStreamEvent)
	height, hasHeight := selector.GetAttr(info.Attrs, selector.KeyStreamObservedHeight)
	prev := state
	if state == nil {
		if event == selector.StreamEventNone && !hasHeight {
			return nil
		}
		state = &StreamState{}
	}
	next := *state
	changed := false
	switch event {
	case selector.StreamEventOpened:
		// ID 已活跃的重复 Opened 不改变任何状态；没有 ID 的 Opened 只当作一次握手样本。
		if !next.alreadyActive(info) {
			changed = next.setActive(info, true)
			changed = next.sampleHandshake(info.Duration, alpha) || changed
		}
	case selector.StreamEventHealthy:
		// 只确保流在活跃集合里：健康不采样断流率，短命断流率一条流只在 Closed 时记一次。
		changed = next.setActive(info, true)
	case selector.StreamEventClosed:
		changed = next.setActive(info, false)
		// 带 ID 时只有真正移除了活跃流才记这一次断流样本：重复的 Closed 与未知流的 Closed 原样返回；
		// 不带 ID 时无从判断重复，照常记一次。
		if _, hasID := streamID(info); changed || !hasID {
			shortLived, _ := selector.GetAttr(info.Attrs, selector.KeyStreamShortLived)
			changed = next.sampleDrop(shortLived, alpha) || changed
		}
	}
	if hasHeight && height > next.ObservedHeight {
		next.ObservedHeight = height
		changed = true
	}
	if !changed {
		return prev
	}
	return &next
}

// streamID 返回反馈携带的流 ID；事件没有带 ID 时返回 false。
func streamID(info selector.DoneInfo) (uint64, bool) {
	return selector.GetAttr(info.Attrs, selector.KeyStreamID)
}

// alreadyActive 报告反馈携带的流 ID 是否已在活跃集合里；没有 ID 时返回 false。
func (s *StreamState) alreadyActive(info selector.DoneInfo) bool {
	id, ok := streamID(info)
	if !ok {
		return false
	}
	_, active := s.activeIDs[id]
	return active
}

// setActive 把反馈携带的流加入（active 为 true）或移出（active 为 false）活跃集合并刷新 ActiveStreams：
// 集合做写时复制，幂等，永不为负。没有 ID 或集合已是目标状态时返回 false。
func (s *StreamState) setActive(info selector.DoneInfo, active bool) bool {
	id, ok := streamID(info)
	if !ok {
		return false
	}
	if _, current := s.activeIDs[id]; current == active {
		return false
	}
	if active {
		s.copyActiveIDs()
		s.activeIDs[id] = struct{}{}
	} else {
		s.copyActiveIDs()
		delete(s.activeIDs, id)
	}
	s.ActiveStreams = len(s.activeIDs)
	return true
}

// copyActiveIDs 在首次写入时创建集合，之后每次写入前整体复制，保证旧状态引用的集合不被修改。
func (s *StreamState) copyActiveIDs() {
	if s.activeIDs == nil {
		s.activeIDs = make(map[uint64]struct{})
		return
	}
	s.activeIDs = maps.Clone(s.activeIDs)
}

// sampleHandshake 记一次握手耗时样本；duration 不大于 0 时什么都不记并返回 false。
func (s *StreamState) sampleHandshake(duration time.Duration, alpha float64) bool {
	if duration <= 0 {
		return false
	}
	s.HandshakeLatency = blend(s.HandshakeLatency, s.HandshakeSamples, duration.Seconds(), alpha)
	s.HandshakeSamples++
	return true
}

// sampleDrop 记一次断流样本：shortLived 为 true 记 1，否则记 0。
func (s *StreamState) sampleDrop(shortLived bool, alpha float64) bool {
	value := 0.0
	if shortLived {
		value = 1
	}
	s.ShortDropRate = blend(s.ShortDropRate, s.DropSamples, value, alpha)
	s.DropSamples++
	return true
}

// blend 返回 EWMA 加入一个新样本后的值：第一个样本直接取值。
func blend(prev float64, samples int64, value, alpha float64) float64 {
	if samples == 0 {
		return value
	}
	return alpha*value + (1-alpha)*prev
}
