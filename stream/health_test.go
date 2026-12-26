package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
)

type feedback struct {
	op string
	selector.DoneInfo
}

type reportFunc func(context.Context, string, string, selector.DoneInfo)

func (f reportFunc) Report(ctx context.Context, id, op string, info selector.DoneInfo) {
	f(ctx, id, op, info)
}

type traceKey struct{}

// TestHealthLifecycle 验证并发确认、单调水位与幂等关闭回灌。
func TestHealthLifecycle(t *testing.T) {
	var got []feedback
	var mu sync.Mutex
	now := time.Time{}
	cfg := DefaultHealthConfig()
	cfg.Clock = func() time.Time { return now }
	cfg.Reporter = reportFunc(func(ctx context.Context, id, op string, info selector.DoneInfo) {
		if ctx.Done() != nil || ctx.Value(traceKey{}) != "trace" || id != "east" {
			t.Error("lost trace, detached context or node")
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, feedback{op, info})
	})
	ctx, cancel := context.WithCancel(context.WithValue(t.Context(), traceKey{}, "trace"))
	defer cancel()
	h := NewHealth(ctx, cfg, HandshakeInfo{NodeID: "east", Operation: "Subscribe", StreamID: 42, Handshake: 3 * time.Millisecond})
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(h.MarkHealthy)
	}
	wg.Wait()
	h.ReportHeight(0)
	h.ReportHeight(100)
	h.ReportHeight(101)
	now = now.Add(cfg.HeightReportInterval - time.Nanosecond)
	h.ReportHeight(101)
	now = now.Add(time.Nanosecond)
	h.ReportHeight(101)
	now = now.Add(cfg.HeightReportInterval)
	h.ReportHeight(99)
	h.ReportHeight(101)
	cancel()
	// 父 ctx 已结束，但先发生的真实故障仍需罚分。
	for range 32 {
		wg.Go(func() { h.ReportClosed(io.ErrUnexpectedEOF) })
	}
	wg.Wait()
	if len(got) != 5 {
		t.Fatalf("feedback: %+v", got)
	}
	for i, event := range map[int]selector.StreamEvent{0: selector.StreamEventHealthy, 3: selector.StreamEventClosed} {
		id, _ := selector.GetAttr(got[i].Attrs, selector.KeyStreamID)
		ev, _ := selector.GetAttr(got[i].Attrs, selector.KeyStreamEvent)
		if got[i].op != "Subscribe" || id != 42 || ev != event {
			t.Fatalf("event %d = %+v", i, got[i])
		}
	}
	if got[0].Duration != 3*time.Millisecond || got[0].Outcome != selector.OutcomeSuccess {
		t.Fatal(got[0])
	}
	for i, want := range []uint64{100, 101} {
		obs := got[i+1]
		height, _ := selector.GetAttr(obs.Attrs, selector.KeyStreamObservedHeight)
		if obs.op != "" || height != want || obs.Outcome != selector.OutcomeObserved {
			t.Fatal(obs)
		}
	}
	alive, _ := selector.GetAttr(got[3].Attrs, selector.KeyStreamAliveDuration)
	short, _ := selector.GetAttr(got[3].Attrs, selector.KeyStreamShortLived)
	if alive != 2*time.Second || !short || got[4].op != "" {
		t.Fatal(got[3:])
	}
	for _, obs := range got[3:] {
		if obs.Outcome != selector.OutcomeNodeError || obs.Err != io.ErrUnexpectedEOF {
			t.Fatal(obs)
		}
	}
}

// TestHealthEndedAndStableThreshold 区分主动取消、真实故障与稳定阈值边界。
func TestHealthEndedAndStableThreshold(t *testing.T) {
	cause := errors.New("stop all feeds")
	for _, tc := range []struct {
		name            string
		cancel, healthy bool
		age, threshold  time.Duration
		terminal        error
		short, caller   bool
	}{
		{"closed", false, false, 0, 1, fmt.Errorf("feed: %w", ErrClosed), false, true},
		{"custom cause", true, false, 0, 1, fmt.Errorf("feed: %w", cause), false, true},
		{"parent error", true, false, 0, 1, context.Canceled, false, true},
		{"upstream canceled", false, false, 0, 0, context.Canceled, true, false},
		{"never healthy", false, false, 10, 0, io.EOF, true, false},
		{"healthy but young", false, true, 9, 10, io.EOF, true, false},
		{"boundary", false, true, 10, 10, io.EOF, false, false},
		{"zero threshold", false, true, 0, 0, io.EOF, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			now := time.Time{}
			var reports []selector.DoneInfo
			cfg := HealthConfig{Clock: func() time.Time { return now }, StableThreshold: tc.threshold, Reporter: reportFunc(func(_ context.Context, _, _ string, info selector.DoneInfo) {
				if info.Outcome != selector.OutcomeSuccess {
					reports = append(reports, info)
				}
			})}
			h := NewHealth(ctx, cfg, HandshakeInfo{NodeID: "west"})
			if tc.healthy {
				h.MarkHealthy()
			}
			if tc.cancel {
				cancel(cause)
			}
			now = now.Add(tc.age)
			h.ReportClosed(tc.terminal)
			h.ReportClosed(ErrClosed)
			want, count := selector.OutcomeObserved, 1
			if tc.short {
				want, count = selector.OutcomeNodeError, 2
			}
			if len(reports) != count {
				t.Fatalf("reports %+v", reports)
			}
			short, ok := selector.GetAttr(reports[0].Attrs, selector.KeyStreamShortLived)
			if !ok || short != tc.short || reports[0].Outcome != want || (reports[0].Err == nil) != tc.caller {
				t.Fatalf("reports %+v", reports)
			}
		})
	}
}

// TestHeightWithoutThrottling 验证关闭节流和关闭回灌的行为。
func TestHeightWithoutThrottling(t *testing.T) {
	var heights []uint64
	r := reportFunc(func(_ context.Context, _, _ string, info selector.DoneInfo) {
		n, _ := selector.GetAttr(info.Attrs, selector.KeyStreamObservedHeight)
		heights = append(heights, n)
	})
	for _, interval := range []time.Duration{0, -1} {
		h := NewHealth(t.Context(), HealthConfig{Reporter: r, HeightReportInterval: interval}, HandshakeInfo{NodeID: "node"})
		for _, n := range []uint64{1, 2, 1, 2, 3} {
			h.ReportHeight(n)
		}
	}
	for _, h := range []Health{NewHealth(t.Context(), HealthConfig{Reporter: r}, HandshakeInfo{}), NewHealth(t.Context(), HealthConfig{}, HandshakeInfo{NodeID: "node"})} {
		h.MarkHealthy()
		h.ReportHeight(4)
		h.ReportClosed(io.EOF)
	}
	if !slices.Equal(heights, []uint64{1, 2, 3, 1, 2, 3}) {
		t.Fatal(heights)
	}
}

// TestConcurrentHealthNeverReopensClosedStream 验证关闭与健康确认并发时的实际均衡器状态。
func TestConcurrentHealthNeverReopensClosedStream(t *testing.T) {
	n, err := selector.NewNode("east", "grpc", "grpc://east")
	if err != nil {
		t.Fatal(err)
	}
	for round := range 100 {
		opts := balancer.StreamOptions(balancer.StreamProfileConfig{})
		pool := balancer.New(append(opts, balancer.WithCircuitThreshold(1))...)
		pool.Apply([]selector.Node{n})
		id := selector.NextStreamID()
		pool.Report(t.Context(), n.ID(), "Subscribe", selector.DoneInfo{
			Outcome: selector.OutcomeObserved, Attrs: Attrs(selector.StreamEventOpened, id),
		})
		var mu sync.Mutex
		var events []selector.StreamEvent
		entered, release := make(chan struct{}), make(chan struct{})
		reporter := reportFunc(func(ctx context.Context, nodeID, op string, info selector.DoneInfo) {
			event, ok := selector.GetAttr(info.Attrs, selector.KeyStreamEvent)
			if event == selector.StreamEventHealthy {
				if round == 1 {
					close(entered)
					<-release
				}
				runtime.Gosched()
			}
			mu.Lock()
			defer mu.Unlock()
			if ok {
				events = append(events, event)
			}
			pool.Report(ctx, nodeID, op, info)
		})
		h := NewHealth(t.Context(), HealthConfig{Reporter: reporter, StableThreshold: time.Hour},
			HandshakeInfo{NodeID: n.ID(), Operation: "Subscribe", StreamID: id})
		var wg sync.WaitGroup
		switch round {
		case 0:
			h.ReportClosed(io.EOF)
		case 1:
			wg.Go(h.MarkHealthy)
			<-entered
		}
		start := make(chan struct{})
		for range 24 {
			wg.Go(func() { <-start; h.ReportClosed(io.EOF) })
			wg.Go(func() { <-start; h.MarkHealthy() })
		}
		close(start)
		runtime.Gosched()
		close(release)
		wg.Wait()
		h.MarkHealthy()
		snap := pool.Snapshot()[0]
		state := snap.CustomState.(*balancer.StreamState)
		if !slices.Equal(events, []selector.StreamEvent{selector.StreamEventClosed}) &&
			!slices.Equal(events, []selector.StreamEvent{selector.StreamEventHealthy, selector.StreamEventClosed}) {
			t.Fatalf("round %d events %v", round, events)
		}
		if round == 0 && len(events) != 1 || round == 1 && len(events) != 2 || state.ActiveStreams != 0 ||
			state.DropSamples != 1 || snap.Circuit != balancer.CircuitOpen || snap.NodePenalty <= 0 {
			t.Fatalf("round %d events %v state %+v snapshot %+v", round, events, state, snap)
		}
	}
}

// TestConcurrentHeightReports 验证水位回灌支持重入且并发更新不会重复上报。
func TestConcurrentHeightReports(t *testing.T) {
	var h Health
	var mu sync.Mutex
	seen := make(map[uint64]int)
	r := reportFunc(func(ctx context.Context, _, op string, info selector.DoneInfo) {
		v, ok := selector.GetAttr(info.Attrs, selector.KeyStreamObservedHeight)
		if !ok || op != "" || ctx == nil || ctx.Done() != nil {
			t.Error("invalid height feedback")
		}
		if v == 1 {
			h.ReportHeight(2)
		}
		mu.Lock()
		seen[v]++
		mu.Unlock()
	})
	h = NewHealth(nil, HealthConfig{Reporter: r}, HandshakeInfo{NodeID: "test"})
	h.ReportHeight(1)
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for i := uint64(3); i <= 500; i++ {
				h.ReportHeight(i)
			}
		})
	}
	wg.Wait()
	if len(seen) != 500 {
		t.Fatalf("got %d distinct heights", len(seen))
	}
	for height, count := range seen {
		if count != 1 {
			t.Errorf("height %d reported %d times", height, count)
		}
	}
}
