package grpc

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// 复用 gRPC 自带的单字符串消息承载测试帧，实际走 HTTP/2 双向流与 protobuf 编解码。
type wire interface {
	SendMsg(any) error
	RecvMsg(any) error
}

func sendFrame(w wire, value string) error { return w.SendMsg(&pb.HealthCheckRequest{Service: value}) }

func readFrame(w wire) (string, error) {
	var frame pb.HealthCheckRequest
	err := w.RecvMsg(&frame)
	return frame.GetService(), err
}

type script func(stdgrpc.ServerStream, string) error

func loopback(t *testing.T, run script) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := stdgrpc.NewServer()
	handler := func(_ any, s stdgrpc.ServerStream) error {
		first, err := readFrame(s)
		if err != nil {
			return err
		}
		return run(s, first)
	}
	srv.RegisterService(&stdgrpc.ServiceDesc{ServiceName: "feed", HandlerType: (*any)(nil), Streams: []stdgrpc.StreamDesc{
		{StreamName: "Subscribe", Handler: handler, ServerStreams: true, ClientStreams: true},
		{StreamName: "StreamData", Handler: handler, ServerStreams: true, ClientStreams: true},
	}}, nil)
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(listener) }()
	t.Cleanup(func() { srv.Stop(); <-done })
	return "grpc://" + listener.Addr().String()
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func waitFor(ctx context.Context, ch <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

// 开流时发送订阅帧。Geyser 回应服务端 Ping，StreamData 主动 Ping 且仅接受连续区块。
func protocol(method string, halfClosed *atomic.Int32) OpenSpec[string, uint64] {
	return OpenSpec[string, uint64]{Method: method, Handshake: func(ctx context.Context, conn *stdgrpc.ClientConn, _ selector.Node, topic string) (StreamSpec[uint64], error) {
		var spec StreamSpec[uint64]
		raw, err := conn.NewStream(ctx, &stdgrpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/feed/"+method)
		if err != nil {
			return spec, err
		}
		if err = sendFrame(raw, topic); err != nil {
			return spec, err
		}
		spec.CloseSend = func() error {
			if halfClosed != nil {
				halfClosed.Add(1)
			}
			return raw.CloseSend()
		}
		if method == "StreamData" {
			spec.OnPing = func(context.Context) error { return sendFrame(raw, "ping") }
		}
		spec.WrapTerminal = func(err error) error { return fmt.Errorf("%s: %w", topic, err) }
		spec.Pump = func(ctx context.Context, p stream.Pump[uint64]) error {
			expected := uint64(100)
			for {
				frame, err := readFrame(raw)
				if err != nil {
					return err
				}
				switch frame {
				case "ping":
					if err := p.Send(func() error { return sendFrame(raw, "pong") }); err != nil {
						return err
					}
					p.Health().MarkHealthy()
				case "pong":
					p.Health().MarkHealthy()
				default:
					p.SignalActivity()
					height, err := strconv.ParseUint(frame, 10, 64)
					if err != nil {
						return err
					}
					if method == "StreamData" && height != expected {
						return fmt.Errorf("block discontinuity: expected %d, got %d", expected, height)
					}
					expected++
					p.Health().MarkHealthy()
					p.Health().ReportHeight(height)
					if !p.Deliver(height) {
						return context.Cause(ctx)
					}
				}
			}
		}
		return spec, nil
	}}
}

type observation struct {
	id, op string
	selector.DoneInfo
}

// 记录真实选择器两条回灌路径，并把结果继续交给流式均衡器。
type recorder struct {
	*selector.DefaultSelector
	pool         *balancer.Balancer
	mu           sync.Mutex
	log          []observation
	firstHealthy chan struct{}
	once         sync.Once
}

func (r *recorder) Select(ctx context.Context, opts ...selector.SelectOption) (selector.Node, selector.DoneFunc, error) {
	n, done, err := r.DefaultSelector.Select(ctx, opts...)
	if err != nil {
		return nil, nil, err
	}
	return n, func(ctx context.Context, info selector.DoneInfo) {
		r.record(n.ID(), "open", info)
		done(ctx, info)
	}, nil
}

func (r *recorder) Report(ctx context.Context, id, op string, info selector.DoneInfo) {
	r.record(id, op, info)
	r.DefaultSelector.Report(ctx, id, op, info)
	if ev, _ := selector.GetAttr(info.Attrs, selector.KeyStreamEvent); ev == selector.StreamEventHealthy {
		r.once.Do(func() { close(r.firstHealthy) })
	}
}

func (r *recorder) record(id, op string, info selector.DoneInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = append(r.log, observation{id, op, info})
}

func (r *recorder) events() []observation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]observation(nil), r.log...)
}

func newPool(threshold int) *recorder {
	opts := balancer.StreamOptions(balancer.StreamProfileConfig{})
	pool := balancer.New(append(opts, balancer.WithCircuitThreshold(threshold), balancer.WithCircuitOpenDuration(time.Minute))...)
	return &recorder{DefaultSelector: selector.NewDefaultSelector(pool), pool: pool, firstHealthy: make(chan struct{})}
}

func node(t *testing.T, id, endpoint string) selector.Node {
	t.Helper()
	n, err := selector.NewNode(id, "grpc", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func openFeed(t *testing.T, endpoint string, spec OpenSpec[string, uint64], opts ...Option) Opener[string, uint64] {
	t.Helper()
	o, err := NewOpener(endpoint, spec, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// TestGeyserHealthPingAndStableRestart 验证服务端心跳、水位节流与稳定后重启。
func TestGeyserHealthPingAndStableRestart(t *testing.T) {
	ctx := testContext(t)
	blocks, advance, end := make(chan struct{}), make(chan struct{}), make(chan struct{})
	pong := make(chan struct{})
	endpoint := loopback(t, func(s stdgrpc.ServerStream, first string) error {
		if first != "confirmed" {
			return status.Error(codes.InvalidArgument, first)
		}
		if err := sendFrame(s, "ping"); err != nil {
			return err
		}
		if answer, err := readFrame(s); err != nil || answer != "pong" {
			return status.Error(codes.Internal, "missing pong")
		}
		close(pong)
		if err := waitFor(s.Context(), blocks); err != nil {
			return err
		}
		for _, slot := range []string{"100", "101"} {
			if err := sendFrame(s, slot); err != nil {
				return err
			}
		}
		if err := waitFor(s.Context(), advance); err != nil {
			return err
		}
		if err := sendFrame(s, "103"); err != nil {
			return err
		}
		if err := waitFor(s.Context(), end); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "restarting")
	})
	r := newPool(1)
	r.Apply([]selector.Node{node(t, "east", endpoint)})
	var seconds, halfClosed atomic.Int32
	spec := protocol("Subscribe", &halfClosed)
	handshake := spec.Handshake
	spec.Handshake = func(ctx context.Context, c *stdgrpc.ClientConn, n selector.Node, req string) (StreamSpec[uint64], error) {
		seconds.Store(1)
		return handshake(ctx, c, n, req)
	}
	o := openFeed(t, "geyser", spec, WithSelector(r), WithClock(func() time.Time { return time.Unix(int64(seconds.Load()), 0) }), WithStableThreshold(10*time.Second), WithHeightReportInterval(time.Second))
	s, err := o.Open(ctx, "confirmed")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := waitFor(ctx, pong); err != nil {
		t.Fatal(err)
	}
	// Ping 回包先于业务数据，单独确认健康。
	if err := waitFor(ctx, r.firstHealthy); err != nil {
		t.Fatal(err)
	}
	if got := r.events(); len(got) != 2 || got[0].Outcome != selector.OutcomeObserved ||
		got[1].Outcome != selector.OutcomeSuccess || got[1].Duration != time.Second {
		t.Fatal(got)
	}
	if snap := r.pool.Snapshot()[0]; snap.Inflight != 0 || snap.CustomState.(*balancer.StreamState).ActiveStreams != 1 {
		t.Fatal(snap)
	}
	close(blocks)
	for _, want := range []uint64{100, 101, 103} {
		if want == 103 {
			seconds.Store(2)
			close(advance)
		}
		if v, err := s.Recv(ctx); v != want || err != nil {
			t.Fatal(v, err)
		}
	}
	seconds.Store(11)
	close(end)
	if _, err := s.Recv(ctx); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	_ = s.Close()
	_ = s.Close()
	got := r.events()
	if len(got) != 5 || halfClosed.Load() != 1 {
		t.Fatal(got, halfClosed.Load())
	}
	id, _ := selector.GetAttr(got[0].Attrs, selector.KeyStreamID)
	for index, want := range map[int]selector.StreamEvent{0: selector.StreamEventOpened, 1: selector.StreamEventHealthy, 4: selector.StreamEventClosed} {
		ev, _ := selector.GetAttr(got[index].Attrs, selector.KeyStreamEvent)
		sid, _ := selector.GetAttr(got[index].Attrs, selector.KeyStreamID)
		if ev != want || sid != id || id == 0 || got[index].id != "east" {
			t.Fatal(got)
		}
	}
	for i, want := range []uint64{100, 103} {
		obs := got[i+2]
		height, _ := selector.GetAttr(obs.Attrs, selector.KeyStreamObservedHeight)
		if height != want || obs.op != "" || obs.Outcome != selector.OutcomeObserved {
			t.Fatal(obs)
		}
	}
	snap := r.pool.Snapshot()[0]
	state := snap.CustomState.(*balancer.StreamState)
	if got[4].Outcome != selector.OutcomeObserved || got[4].op != "Subscribe" || state.ActiveStreams != 0 ||
		state.ObservedHeight != 103 || state.ShortDropRate != 0 || snap.Circuit != balancer.CircuitClosed ||
		snap.NodePenalty != 0 {
		t.Fatal(got, snap, state)
	}
}
