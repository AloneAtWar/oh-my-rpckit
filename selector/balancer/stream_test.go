package balancer

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// streamInfo 构造一条带流事件与流 ID 的纯观测回灌，extra 追加在流属性之后。
func streamInfo(event selector.StreamEvent, id uint64, extra ...selector.Attr) selector.DoneInfo {
	attrs := selector.NewAttrs(selector.KeyStreamEvent.Value(event), selector.KeyStreamID.Value(id))
	return selector.DoneInfo{Outcome: selector.OutcomeObserved, Attrs: attrs.Merge(extra...)}
}

// eventInfo 构造一条只带流事件、不带流 ID 的纯观测回灌。
func eventInfo(event selector.StreamEvent) selector.DoneInfo {
	return selector.DoneInfo{Outcome: selector.OutcomeObserved, Attrs: selector.NewAttrs(selector.KeyStreamEvent.Value(event))}
}

// handshake 构造一条带握手耗时的 Opened 回灌。
func handshake(id uint64, duration time.Duration) selector.DoneInfo {
	info := streamInfo(selector.StreamEventOpened, id)
	info.Duration = duration
	return info
}

// streamClosed 构造一条 Closed 回灌，shortLived 决定它是否属于短命异常断流。
func streamClosed(id uint64, shortLived bool) selector.DoneInfo {
	return streamInfo(selector.StreamEventClosed, id,
		selector.KeyStreamShortLived.Value(shortLived),
		selector.KeyStreamAliveDuration.Value(time.Second),
	)
}

// heightInfo 构造一次运行期水位观测回灌。
func heightInfo(height uint64) selector.DoneInfo {
	return selector.DoneInfo{Outcome: selector.OutcomeObserved, Attrs: selector.NewAttrs(selector.KeyStreamObservedHeight.Value(height))}
}

// streamBalancer 返回挂好流式 Profile 的冻结时钟 Balancer，opts 追加在 Profile 之后。
func streamBalancer(opts ...Option) *Balancer {
	b, _ := frozenBalancer(append(StreamOptions(StreamProfileConfig{}), opts...)...)
	return b
}

// nodeStreamState 返回节点当前的流画像；节点还没有 *StreamState 时终止测试。
func nodeStreamState(t *testing.T, b *Balancer, id string) *StreamState {
	t.Helper()
	snapshot := nodeSnapshotOf(t, b, id)
	state, ok := snapshot.CustomState.(*StreamState)
	if !ok {
		t.Fatalf("node %s has CustomState %T, want *StreamState", id, snapshot.CustomState)
	}
	return state
}

// openStream 与 closeStream 经带外 Report 回灌一条流的 Opened 与 Closed。
func openStream(b *Balancer, nodeID string, id uint64) {
	b.Report(context.Background(), nodeID, "Subscribe", handshake(id, 0))
}

func closeStream(b *Balancer, nodeID string, id uint64, shortLived bool) {
	b.Report(context.Background(), nodeID, "Subscribe", streamClosed(id, shortLived))
}

func TestStreamStateUpdaterTracksTheStreamLifecycle(t *testing.T) {
	b := streamBalancer()
	b.Apply([]selector.Node{testNode(t, "n1")})
	report := func(info selector.DoneInfo) *StreamState {
		b.Report(context.Background(), "n1", "Subscribe", info)
		return nodeStreamState(t, b, "n1")
	}

	// 两条流先后握手：活跃数与握手耗时 EWMA 一起前进。
	state := report(handshake(1, 100*time.Millisecond))
	if state.ActiveStreams != 1 || state.HandshakeSamples != 1 {
		t.Fatalf("after the first handshake = %+v, want 1 active stream and 1 handshake sample", state)
	}
	assertFloat(t, "handshake latency", state.HandshakeLatency, 0.1)
	state = report(handshake(2, 300*time.Millisecond))
	if state.ActiveStreams != 2 || state.HandshakeSamples != 2 {
		t.Fatalf("after the second handshake = %+v, want 2 active streams and 2 handshake samples", state)
	}
	assertFloat(t, "handshake latency", state.HandshakeLatency, 0.2*0.3+0.8*0.1)

	// 重复的 Opened 不改变任何状态，返回的还是同一个不可变对象。
	if again := report(handshake(1, 5*time.Second)); again != state || again.HandshakeSamples != 2 {
		t.Fatalf("a duplicate Opened changed the state: %+v", again)
	}
	assertFloat(t, "handshake latency after a duplicate Opened", state.HandshakeLatency, 0.2*0.3+0.8*0.1)

	// 健康确认只确保流在活跃集合里：已经在集合里的流什么都不改，断流率不采样，返回的还是同一个对象。
	if again := report(streamInfo(selector.StreamEventHealthy, 1)); again != state || again.DropSamples != 0 {
		t.Fatalf("Healthy for an active stream changed the state: %+v", again)
	}
	assertFloat(t, "short drop rate after Healthy", state.ShortDropRate, 0)

	// 短命断流记 1，并把活跃数减回去：断流率的第一条样本直接取 1。
	state = report(streamClosed(1, true))
	if state.ActiveStreams != 1 || state.DropSamples != 1 {
		t.Fatalf("after a short-lived Closed = %+v, want 1 active stream and 1 drop sample", state)
	}
	assertFloat(t, "short drop rate after a short-lived Closed", state.ShortDropRate, 1)

	// 重复的 Closed 完全幂等：活跃数不会再减，断流样本也不会再记，返回原对象。
	if again := report(streamClosed(1, false)); again != state || again.DropSamples != 1 {
		t.Fatalf("a duplicate Closed changed the state: %+v", again)
	}
	assertFloat(t, "short drop rate after a duplicate Closed", state.ShortDropRate, 1)

	// 未知流的 Closed 没有可移除的活跃流：同样原样返回，不记样本。
	if again := report(streamClosed(99, true)); again != state || again.DropSamples != 1 {
		t.Fatalf("an unknown stream's Closed changed the state: %+v", again)
	}

	// Healthy 会补上丢失的 Opened：从未打开过的流 7 由此进入活跃集合。
	state = report(streamInfo(selector.StreamEventHealthy, 7))
	if state.ActiveStreams != 2 {
		t.Fatalf("after Healthy for a never-opened stream = %+v, want ActiveStreams 2", state)
	}

	// 全部关闭后活跃数归零；两次长命关闭各记一次 0：1 → 0.8 → 0.64。
	_ = report(streamClosed(2, false))
	state = report(streamClosed(7, false))
	if state.ActiveStreams != 0 || state.DropSamples != 3 {
		t.Fatalf("after every stream closed = %+v, want ActiveStreams 0 and 3 drop samples", state)
	}
	assertFloat(t, "short drop rate after two long-lived closes", state.ShortDropRate, 0.8*0.8)

	// 再关闭一次也不会为负，也不记样本。
	if again := report(streamClosed(7, false)); again != state || again.ActiveStreams != 0 || again.DropSamples != 3 {
		t.Fatalf("a Closed after every stream already closed changed the state: %+v", again)
	}

	// 水位只单调递增：回退的高度被忽略且返回原对象，前进的高度产生新对象。
	state = report(heightInfo(100))
	if state.ObservedHeight != 100 {
		t.Fatalf("ObservedHeight = %d, want 100", state.ObservedHeight)
	}
	if same := report(heightInfo(90)); same != state || same.ObservedHeight != 100 {
		t.Fatalf("a lower height changed the state: %+v", same)
	}
	if state = report(heightInfo(150)); state.ObservedHeight != 150 {
		t.Fatalf("ObservedHeight = %d, want 150", state.ObservedHeight)
	}
}

func TestStreamStateUpdaterIsImmutableAndCopyOnWrite(t *testing.T) {
	updater := NewStreamStateUpdater(StreamStateConfig{})
	// 流 3 的 Opened 丢失，由 Healthy 补进活跃集合；流 1 短命断流记第一条断流样本。
	steps := []selector.DoneInfo{
		handshake(1, 0),
		handshake(2, 0),
		streamInfo(selector.StreamEventHealthy, 3),
		streamClosed(1, true),
		heightInfo(10),
	}
	var history []*StreamState
	var prev any
	for _, info := range steps {
		prev = updater(prev, "Subscribe", info)
		state, ok := prev.(*StreamState)
		if !ok {
			t.Fatalf("updater stored %T, want *StreamState", prev)
		}
		history = append(history, state)
	}
	for i := 1; i < len(history); i++ {
		if history[i] == history[i-1] {
			t.Fatalf("step %d returned the previous *StreamState although the feedback was effective", i)
		}
	}

	// 旧对象保持它产生那一刻的内容，后来的更新只出现在新对象上。
	var active []int
	for _, state := range history {
		active = append(active, state.ActiveStreams)
	}
	if want := []int{1, 2, 3, 2, 2}; !slices.Equal(active, want) {
		t.Fatalf("ActiveStreams over time = %v, want %v", active, want)
	}
	for i, state := range history {
		wantRate := 0.0
		if i >= 3 {
			wantRate = 1
		}
		assertFloat(t, "ShortDropRate at step "+strconv.Itoa(i), state.ShortDropRate, wantRate)
		wantHeight := uint64(0)
		if i == 4 {
			wantHeight = 10
		}
		if state.ObservedHeight != wantHeight {
			t.Fatalf("ObservedHeight at step %d = %d, want %d: only the last step carries a height", i, state.ObservedHeight, wantHeight)
		}
	}

	// 活跃集合做写时复制：旧对象仍认为流 1 活跃，新对象不再持有它。
	if !history[2].alreadyActive(streamInfo(selector.StreamEventOpened, 1)) {
		t.Fatal("updating the active set mutated the set shared with an older state")
	}
	if history[3].alreadyActive(streamInfo(selector.StreamEventOpened, 1)) || !history[3].alreadyActive(streamInfo(selector.StreamEventOpened, 2)) ||
		!history[3].alreadyActive(streamInfo(selector.StreamEventOpened, 3)) {
		t.Fatalf("the new state must hold exactly streams 2 and 3: %+v", history[3])
	}
}

func TestStreamStateUpdaterLeavesUnrelatedStateAndMissingIDsAlone(t *testing.T) {
	updater := NewStreamStateUpdater(StreamStateConfig{})
	other := uint64(7)

	// 不带流属性的反馈原样返回 prev：流式 Profile 不会洗掉别人的 CustomState。
	for _, info := range []selector.DoneInfo{
		{},
		{Outcome: selector.OutcomeObserved},
		{Outcome: selector.OutcomeSuccess, Duration: time.Second, Attrs: selector.NewAttrs(selector.KeyStreamShortLived.Value(true))},
		eventInfo(selector.StreamEventNone),
	} {
		if got := updater(other, "eth_call", info); got != other {
			t.Fatalf("updater returned %v for feedback without stream attrs, want prev untouched", got)
		}
	}
	// 从未有过流画像的节点收到一条未知流的 Closed：没有可移除的活跃流，prev 原样保留。
	if got := updater(other, "Subscribe", streamClosed(1, true)); got != other {
		t.Fatalf("updater returned %v for a Closed without any known stream, want prev untouched", got)
	}

	// 事件没有带流 ID 时不碰活跃集合：Opened 只记握手样本，Healthy 什么都不改，Closed 只记断流样本。
	opened := eventInfo(selector.StreamEventOpened)
	opened.Duration = 100 * time.Millisecond
	noID, ok := updater(other, "Subscribe", opened).(*StreamState)
	if !ok {
		t.Fatal("updater did not store a *StreamState after an Opened without an ID")
	}
	if noID.ActiveStreams != 0 || noID.HandshakeSamples != 1 {
		t.Fatalf("Opened without an ID = %+v, want no active streams but one handshake sample", noID)
	}
	if got := updater(noID, "Subscribe", eventInfo(selector.StreamEventHealthy)); got != noID {
		t.Fatalf("Healthy without an ID returned %v, want the same state back", got)
	}
	closed, ok := updater(noID, "Subscribe", eventInfo(selector.StreamEventClosed)).(*StreamState)
	if !ok {
		t.Fatal("updater did not store a *StreamState after a Closed without an ID")
	}
	if closed.ActiveStreams != 0 || closed.DropSamples != 1 {
		t.Fatalf("Closed without an ID = %+v, want ActiveStreams 0 and 1 drop sample", closed)
	}
	assertFloat(t, "short drop rate", closed.ShortDropRate, 0)

	// 首次写入时活跃集合从 nil 创建，写时复制对它同样成立。
	first, ok := updater(nil, "Subscribe", handshake(5, 0)).(*StreamState)
	if !ok {
		t.Fatal("updater did not store a *StreamState after the first Opened")
	}
	second := updater(first, "Subscribe", streamClosed(5, false)).(*StreamState)
	if first.ActiveStreams != 1 || second.ActiveStreams != 0 || !first.alreadyActive(streamInfo(selector.StreamEventOpened, 5)) {
		t.Fatalf("copy-on-write from a nil set failed: first=%+v second=%+v", first, second)
	}
}

func TestStreamStateUpdaterAlpha(t *testing.T) {
	// 流 1 先短命断流（第一个样本直接取 1），流 2 再长命关闭：剩余的断流率是 1 - alpha。
	for _, tc := range []struct {
		name  string
		alpha float64
		want  float64
	}{
		{"zero uses the default", 0, 0.8},
		{"negative uses the default", -1, 0.8},
		{"above one uses the default", 1.5, 0.8},
		{"one lets the new sample replace the history", 1, 0},
		{"half blends evenly", 0.5, 0.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updater := NewStreamStateUpdater(StreamStateConfig{Alpha: tc.alpha})
			prev := updater(nil, "Subscribe", handshake(1, 0))
			prev = updater(prev, "Subscribe", streamClosed(1, true))
			prev = updater(prev, "Subscribe", handshake(2, 0))
			assertFloat(t, "short drop rate", updater(prev, "Subscribe", streamClosed(2, false)).(*StreamState).ShortDropRate, tc.want)
		})
	}
}

func TestNewStreamScoreFuncFormula(t *testing.T) {
	state := &StreamState{ActiveStreams: 2, ShortDropRate: 0.5, HandshakeLatency: 2, HandshakeSamples: 1}
	loaded := ScoreInput{Weight: 100, ErrorRate: 0.25, NodePenalty: 0.5, CustomState: state}
	// (1+2) × (1+0.5×4) × (1+0.25×4) × (1+0.5×4) × (1+2×0.25) ÷ 100。
	assertFloat(t, "default weights", NewStreamScoreFunc(StreamScoreConfig{})(loaded), 3*3*2*3*1.5/100)
	// 小于等于 0 的权重回退默认值。
	assertFloat(t, "invalid weights", NewStreamScoreFunc(StreamScoreConfig{ShortDropWeight: -1, HandshakeWeight: 0})(loaded), 3*3*2*3*1.5/100)
	// 自定义权重：ShortDropWeight 2、HandshakeWeight 0.5。
	assertFloat(t, "custom weights", NewStreamScoreFunc(StreamScoreConfig{ShortDropWeight: 2, HandshakeWeight: 0.5})(loaded), 3*2*2*3*2/100.0)

	// 没有 StreamState 的节点按零活跃流、零断流率、握手因子 1 参与比较。
	assertFloat(t, "no stream state", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 100}), 0.01)
	assertFloat(t, "value type is not a stream state", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 100, CustomState: StreamState{ActiveStreams: 9}}), 0.01)
	// 没有握手样本时握手因子取 1，哪怕 HandshakeLatency 残留旧值。
	assertFloat(t, "no handshake sample", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 100, CustomState: &StreamState{HandshakeLatency: 9}}), 0.01)
	// 带类型的 nil 指针与没有 StreamState 一样按默认值参与比较，不会解引用崩溃。
	assertFloat(t, "nil stream state", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 100, CustomState: (*StreamState)(nil)}), 0.01)
	// 握手耗时封顶 5s：100s 与 5s 的放大倍率相同。
	assertFloat(t, "handshake above the cap", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 100, CustomState: &StreamState{HandshakeLatency: 100, HandshakeSamples: 3}}), 2.25/100)
	assertFloat(t, "handshake at the cap", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 100, CustomState: &StreamState{HandshakeLatency: 5, HandshakeSamples: 1}}), 2.25/100)
	// 非正权重按 1 处理，不会除零。
	assertFloat(t, "zero weight", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: 0}), 1)
	assertFloat(t, "negative weight", NewStreamScoreFunc(StreamScoreConfig{})(ScoreInput{Weight: -5}), 1)
}

func TestStreamObservedHeight(t *testing.T) {
	for _, tc := range []struct {
		name  string
		view  NodeView
		want  uint64
		found bool
	}{
		{"no custom state", NodeView{}, 0, false},
		{"value instead of pointer", NodeView{CustomState: StreamState{ObservedHeight: 42}}, 0, false},
		{"typed nil pointer", NodeView{CustomState: (*StreamState)(nil)}, 0, false},
		{"height still zero", NodeView{CustomState: &StreamState{}}, 0, false},
		{"observed", NodeView{CustomState: &StreamState{ObservedHeight: 42}}, 42, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := StreamObservedHeight(tc.view)
			if got != tc.want || ok != tc.found {
				t.Fatalf("StreamObservedHeight = (%d, %t), want (%d, %t)", got, ok, tc.want, tc.found)
			}
		})
	}
}

// Least-Connections：选点回调在握手后立刻回灌，一条流可以存活数小时，所以在途数反映不了负载；
// 流式 Profile 按活跃流数选点，活跃流最少的节点当选，打平时按平手轮转。
func TestStreamProfilePicksTheLeastLoadedNode(t *testing.T) {
	b := streamBalancer()
	pool := []selector.Node{testNode(t, "n1"), testNode(t, "n2"), testNode(t, "n3")}
	b.Apply(pool)
	observed := selector.DoneInfo{Outcome: selector.OutcomeObserved}

	// n1 两条流、n2 一条、n3 空：下一次一定落在 n3。
	openStream(b, "n1", 11)
	openStream(b, "n1", 12)
	openStream(b, "n2", 21)
	if got := pickDone(t, b, pool, "Subscribe", observed); got != "n3" {
		t.Fatalf("pick = %s, want the idle node n3", got)
	}

	// n2 与 n3 各一条流打平：从未被选中的 n2 先轮到。
	openStream(b, "n3", 31)
	if got := pickDone(t, b, pool, "Subscribe", observed); got != "n2" {
		t.Fatalf("pick = %s, want n2 on the tie with n3", got)
	}

	// 流关闭后负载下降：n1 关掉两条流变成空闲，压过各背着一条流的 n2 与 n3。
	closeStream(b, "n1", 11, false)
	closeStream(b, "n1", 12, false)
	if got := pickDone(t, b, pool, "Subscribe", observed); got != "n1" {
		t.Fatalf("pick = %s, want the freed node n1", got)
	}
}

// 短命断流重罚：短命断流率按 (1 + 率×4) 放大分数，一条流只在 Closed 时采样一次。确认健康后立刻闪断的
// 节点每条流都记 1，断流率升到 1 而不是被 Healthy 的 0 稀释；长命关闭记 0，不惩罚稳定节点。
func TestStreamProfilePenalizesShortLivedDropsOnly(t *testing.T) {
	success := selector.DoneInfo{Outcome: selector.OutcomeSuccess}
	t.Run("a node that drops after confirming health yields to a steady peer", func(t *testing.T) {
		b := streamBalancer()
		pool := []selector.Node{testNode(t, "flappy"), testNode(t, "steady")}
		ctx := context.Background()
		// 跑完一条流：握手、确认健康、关闭。
		run := func(nodeID string, id uint64, shortLived bool) {
			openStream(b, nodeID, id)
			b.Report(ctx, nodeID, "Subscribe", streamInfo(selector.StreamEventHealthy, id))
			closeStream(b, nodeID, id, shortLived)
		}
		// flappy 每条流都在确认健康后立刻闪断，steady 的流都长命。
		for id := uint64(1); id <= 10; id++ {
			run("flappy", id, true)
			run("steady", id+100, false)
		}
		// 两边活跃流数都是 0：flappy 的断流率是 1（分数放大 5 倍），steady 恒当选，不再轮转。
		assertFloat(t, "flappy short drop rate", nodeStreamState(t, b, "flappy").ShortDropRate, 1)
		assertFloat(t, "steady short drop rate", nodeStreamState(t, b, "steady").ShortDropRate, 0)
		for range 4 {
			if got := pickDone(t, b, pool, "Subscribe", success); got != "steady" {
				t.Fatalf("pick = %s, want steady to beat a node with short-lived drops", got)
			}
		}
	})
	t.Run("duplicate closes leave the rate alone", func(t *testing.T) {
		b := streamBalancer()
		openStream(b, "n1", 1)
		closeStream(b, "n1", 1, true)
		// 同一条流再回灌多少次 Closed（哪怕声称长命）也不会再记样本。
		for range 5 {
			closeStream(b, "n1", 1, false)
		}
		if state := nodeStreamState(t, b, "n1"); state.DropSamples != 1 || state.ShortDropRate != 1 {
			t.Fatalf("n1 = %+v after duplicate closes, want one sample and the rate kept at 1", state)
		}
	})
	t.Run("long-lived closes never penalize", func(t *testing.T) {
		b := streamBalancer()
		pool := []selector.Node{testNode(t, "a"), testNode(t, "b")}
		for id := uint64(1); id <= 3; id++ {
			for _, node := range pool {
				openStream(b, node.ID(), id)
				b.Report(context.Background(), node.ID(), "Subscribe", streamInfo(selector.StreamEventHealthy, id))
				closeStream(b, node.ID(), id, false)
			}
		}
		for _, node := range pool {
			if state := nodeStreamState(t, b, node.ID()); state.ShortDropRate != 0 || state.DropSamples != 3 || state.ActiveStreams != 0 {
				t.Fatalf("node %s = %+v, want zero drop rate over 3 samples and no active stream", node.ID(), state)
			}
		}
		// 两边完全打平，按平手轮转。
		var got []string
		for range 4 {
			got = append(got, pickDone(t, b, pool, "Subscribe", success))
		}
		if want := []string{"a", "b", "a", "b"}; !slices.Equal(got, want) {
			t.Fatalf("picks = %v, want %v: long-lived closes must leave the nodes tied", got, want)
		}
	})
	t.Run("long-lived closes dilute an earlier short-lived drop", func(t *testing.T) {
		b := streamBalancer()
		openStream(b, "n1", 1)
		closeStream(b, "n1", 1, true)
		for id := uint64(2); id <= 40; id++ {
			openStream(b, "n1", id)
			closeStream(b, "n1", id, false)
		}
		if got := nodeStreamState(t, b, "n1").ShortDropRate; got > 1e-3 {
			t.Fatalf("short drop rate = %v after 39 long-lived closes, want it diluted below 1e-3", got)
		}
	})
}

// 握手耗时只做温和缩放：它决定空闲节点之间的先后，但多一条活跃流就足以压过握手更快的节点。
func TestStreamProfileHandshakeFactorIsGentle(t *testing.T) {
	b := streamBalancer()
	pool := []selector.Node{testNode(t, "far"), testNode(t, "near")}
	observed := selector.DoneInfo{Outcome: selector.OutcomeObserved}
	b.Report(context.Background(), "far", "Subscribe", handshake(1, time.Second))
	b.Report(context.Background(), "near", "Subscribe", handshake(2, 10*time.Millisecond))
	closeStream(b, "far", 1, false)
	closeStream(b, "near", 2, false)

	// 都空闲：握手 10ms 的 near（因子 1.0025）胜过握手 1s 的 far（因子 1.25）。
	if got := pickDone(t, b, pool, "Subscribe", observed); got != "near" {
		t.Fatalf("pick = %s, want near with the faster handshake while both are idle", got)
	}
	// near 多一条活跃流后分数翻倍，握手慢 100 倍的 far 反而当选。
	openStream(b, "near", 3)
	if got := pickDone(t, b, pool, "Subscribe", observed); got != "far" {
		t.Fatalf("pick = %s, want far: one more active stream outweighs a 100x slower handshake", got)
	}
}

// 运行期水位回灌经 StreamObservedHeight 直接喂给 NewWatermarkGate：掉队超过 MaxLag 或尚无水位的节点
// 不参与选点，追上后自动回来。
func TestStreamObservedHeightDrivesTheWatermarkGate(t *testing.T) {
	gate := WithCandidateGate(NewWatermarkGate(WatermarkGateConfig{Read: StreamObservedHeight, MaxLag: 5, UnknownPolicy: UnknownReject}))
	b := streamBalancer(gate)
	pool := []selector.Node{testNode(t, "lead"), testNode(t, "lag"), testNode(t, "fresh")}
	b.Apply(pool)
	observed := selector.DoneInfo{Outcome: selector.OutcomeObserved}
	b.Report(context.Background(), "lead", "", heightInfo(100))
	b.Report(context.Background(), "lag", "", heightInfo(90))

	// fresh 尚无水位、lag 落后 10：都被拦下，只剩 lead。
	var got []string
	for range 2 {
		got = append(got, pickDone(t, b, pool, "Subscribe", observed))
	}
	if !slices.Equal(got, []string{"lead", "lead"}) {
		t.Fatalf("picks = %v, want only lead while lag trails by 10 and fresh has no height", got)
	}

	// lag 追到 98（落后 2，在 MaxLag 之内）后回到候选集，并与 lead 打平轮转。
	b.Report(context.Background(), "lag", "", heightInfo(98))
	if got := pickDone(t, b, pool, "Subscribe", observed); got != "lag" {
		t.Fatalf("pick = %s, want lag once it is within MaxLag", got)
	}

	// 水位只增不减：给 lag 回灌更低的高度不会改变它的水位。
	b.Report(context.Background(), "lag", "", heightInfo(50))
	if got := nodeStreamState(t, b, "lag").ObservedHeight; got != 98 {
		t.Fatalf("lag ObservedHeight = %d, want it kept at 98", got)
	}

	// 全池都无水位时门禁报 ReasonAllFiltered，而不是选出一个节点。
	empty := streamBalancer(gate)
	empty.Apply(pool)
	_, _, err := empty.Pick(context.Background(), selector.PickRequest{Operation: "Subscribe"}, pool)
	var unavailable *selector.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonAllFiltered {
		t.Fatalf("Pick without any observed height = %v, want ReasonAllFiltered", err)
	}
}

// TieredBalancer 只做转发：Report 经它到达挂了流式 Profile 的内部 Balancer，每层各自按活跃流数选点，
// 一层全部不可用时溢出到下一层。
func TestStreamProfileBehindTieredBalancer(t *testing.T) {
	inner := streamBalancer()
	tiered := NewTiered(inner, func(node selector.Node) int {
		if node.ID() == "backup" {
			return 1
		}
		return 0
	})
	pool := []selector.Node{testNode(t, "primary"), testNode(t, "spare"), testNode(t, "backup")}
	tiered.Apply(pool)
	observed := selector.DoneInfo{Outcome: selector.OutcomeObserved}
	ctx := context.Background()

	tiered.Report(ctx, "primary", "Subscribe", handshake(1, 0))
	node, done, err := tiered.Pick(ctx, selector.PickRequest{Operation: "Subscribe"}, pool)
	if err != nil || node.ID() != "spare" {
		t.Fatalf("pick = %v, %v, want the less loaded tier-0 node spare", node, err)
	}
	done(ctx, observed)

	// 第一层全部限流冷却：溢出到第二层的 backup，它上面已经回灌的流画像与水位照常可见。
	limited := selector.DoneInfo{Outcome: selector.OutcomeRateLimited, RetryAfter: time.Minute}
	tiered.Report(ctx, "primary", "Subscribe", limited)
	tiered.Report(ctx, "spare", "Subscribe", limited)
	tiered.Report(ctx, "backup", "Subscribe", handshake(2, 0))
	tiered.Report(ctx, "backup", "", heightInfo(7))
	node, done, err = tiered.Pick(ctx, selector.PickRequest{Operation: "Subscribe"}, pool)
	if err != nil || node.ID() != "backup" {
		t.Fatalf("pick = %v, %v, want the tier-1 fallback backup", node, err)
	}
	done(ctx, observed)
	if state := nodeStreamState(t, inner, "backup"); state.ActiveStreams != 1 || state.ObservedHeight != 7 {
		t.Fatalf("backup stream state = %+v, want 1 active stream and height 7 forwarded through the tiers", state)
	}
}

// 并发：一组协程同时回灌流事件与水位、读 Snapshot、发起 Pick，-race 下没有数据竞争，
// 结束后每个节点都没有残留的活跃流，断流样本数与回灌的 Closed 次数一致（Healthy 不采样）。
func TestStreamProfileConcurrentReportsSnapshotsAndPicks(t *testing.T) {
	b := streamBalancer()
	pool := []selector.Node{testNode(t, "n1"), testNode(t, "n2"), testNode(t, "n3")}
	b.Apply(pool)
	const workersPerNode, rounds = 2, 200

	var wg sync.WaitGroup
	for worker := range workersPerNode * len(pool) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			target := pool[worker%len(pool)].ID()
			for round := range rounds {
				id := selector.NextStreamID()
				b.Report(ctx, target, "Subscribe", handshake(id, time.Duration(round)*time.Millisecond))
				b.Report(ctx, target, "", heightInfo(uint64(round)))
				b.Report(ctx, target, "Subscribe", streamInfo(selector.StreamEventHealthy, id))
				for _, snapshot := range b.Snapshot() {
					if state, ok := snapshot.CustomState.(*StreamState); ok {
						_, _ = state.ActiveStreams, state.ObservedHeight
					}
				}
				b.Report(ctx, target, "Subscribe", streamClosed(id, round%4 == 0))
				node, done, err := b.Pick(ctx, selector.PickRequest{Operation: "Subscribe"}, pool)
				if err != nil {
					t.Errorf("Pick: %v", err)
					continue
				}
				done(ctx, selector.DoneInfo{Outcome: selector.OutcomeObserved})
				if node == nil {
					t.Error("Pick returned a nil node")
				}
			}
		}()
	}
	wg.Wait()

	for _, node := range pool {
		state := nodeStreamState(t, b, node.ID())
		if state.ActiveStreams != 0 || state.DropSamples != workersPerNode*rounds {
			t.Fatalf("node %s = %+v, want no active stream and %d drop samples", node.ID(), state, workersPerNode*rounds)
		}
	}
}
