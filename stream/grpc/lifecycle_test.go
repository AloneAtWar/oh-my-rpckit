package grpc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// TestStreamStatusChangesEligibility 在收到首个区块后断流，直接用下一次选点检验终态回灌。
func TestStreamStatusChangesEligibility(t *testing.T) {
	for _, tc := range []struct {
		code    codes.Code
		outcome selector.Outcome
		reason  selector.UnavailableReason
	}{
		{codes.ResourceExhausted, selector.OutcomeRateLimited, selector.ReasonRateLimited},
		{codes.Unimplemented, selector.OutcomeUnsupported, selector.ReasonAllFiltered},
		{codes.Unauthenticated, selector.OutcomeNodeError, selector.ReasonCircuitOpen},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			ctx := testContext(t)
			endpoint := loopback(t, func(s stdgrpc.ServerStream, _ string) error {
				if err := sendFrame(s, "100"); err != nil {
					return err
				}
				return status.Error(tc.code, "subscription stopped")
			})
			r := newPool(1)
			r.Apply([]selector.Node{node(t, "east", endpoint)})
			o := openFeed(t, "", protocol("Subscribe", nil), WithSelector(r), WithStableThreshold(time.Hour))
			s, err := o.Open(ctx, "confirmed")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if n, err := s.Recv(ctx); err != nil || n != 100 {
				t.Fatal(n, err)
			}
			if _, err := s.Recv(ctx); status.Code(err) != tc.code {
				t.Fatal(err)
			}
			if _, _, err := r.Select(ctx, selector.WithOperation("Subscribe")); !unavailable(err, tc.reason) {
				t.Fatal(err)
			}
			events := r.events()
			if len(events) < 4 {
				t.Fatal(events)
			}
			closed := events[3]
			event, _ := selector.GetAttr(closed.Attrs, selector.KeyStreamEvent)
			short, _ := selector.GetAttr(closed.Attrs, selector.KeyStreamShortLived)
			if event != selector.StreamEventClosed || closed.op != "Subscribe" || closed.Outcome != tc.outcome ||
				status.Code(closed.Err) != tc.code || !short {
				t.Fatal(events)
			}
			snap := r.pool.Snapshot()[0]
			if snap.CustomState.(*balancer.StreamState).ActiveStreams != 0 || snap.Inflight != 0 {
				t.Fatal(snap)
			}
			if tc.outcome == selector.OutcomeNodeError {
				if len(events) != 5 || events[4].op != "" || events[4].Outcome != selector.OutcomeNodeError ||
					snap.Circuit != balancer.CircuitOpen || snap.NodePenalty <= 0 {
					t.Fatal(events, snap)
				}
			} else if len(events) != 4 || snap.Circuit != balancer.CircuitClosed || snap.NodePenalty != 0 {
				t.Fatal(events, snap)
			}
		})
	}
}

// TestRunningSubscriptionCanceledByParent 验证运行中取消的调用方原因不会被 gRPC Canceled 掩盖。
func TestRunningSubscriptionCanceledByParent(t *testing.T) {
	for _, cause := range []error{context.Canceled, errors.New("subscriber stopped")} {
		t.Run(cause.Error(), func(t *testing.T) {
			ctx := testContext(t)
			outer, cancel := context.WithCancel(ctx)
			defer cancel()
			parent, stop := context.WithCancelCause(outer)
			defer stop(nil)
			endpoint := loopback(t, func(s stdgrpc.ServerStream, _ string) error {
				if err := sendFrame(s, "100"); err != nil {
					return err
				}
				<-s.Context().Done()
				return s.Context().Err()
			})
			r := newPool(1)
			r.Apply([]selector.Node{node(t, "east", endpoint)})
			o := openFeed(t, "", protocol("Subscribe", nil), WithSelector(r))
			s, err := o.Open(parent, "blocks")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if v, err := s.Recv(ctx); v != 100 || err != nil {
				t.Fatal(v, err)
			}
			if cause == context.Canceled {
				cancel()
			} else {
				stop(cause)
			}
			if _, err = s.Recv(ctx); !errors.Is(err, cause) || err == cause {
				t.Fatal(err)
			}
			events := r.events()
			if len(events) != 4 {
				t.Fatal(events)
			}
			terminal := events[3]
			event, _ := selector.GetAttr(terminal.Attrs, selector.KeyStreamEvent)
			short, ok := selector.GetAttr(terminal.Attrs, selector.KeyStreamShortLived)
			if !ok || short || event != selector.StreamEventClosed || terminal.Outcome != selector.OutcomeObserved || terminal.Err != nil {
				t.Fatal(events)
			}
			snap := r.pool.Snapshot()[0]
			state := snap.CustomState.(*balancer.StreamState)
			if snap.Circuit != balancer.CircuitClosed || snap.NodePenalty != 0 ||
				state.ActiveStreams != 0 || state.ShortDropRate != 0 {
				t.Fatal(snap, state)
			}
		})
	}
}

// TestReporterOverrideRoutesOnlyOutOfBand 验证显式 Reporter 接管或关闭回灌均不影响带内结算。
func TestReporterOverrideRoutesOnlyOutOfBand(t *testing.T) {
	endpoint := loopback(t, func(s stdgrpc.ServerStream, _ string) error {
		if err := sendFrame(s, "100"); err != nil {
			return err
		}
		<-s.Context().Done()
		return s.Context().Err()
	})
	for _, disabled := range []bool{false, true} {
		ctx := testContext(t)
		sel, explicit := newPool(1), newPool(1)
		sel.Apply([]selector.Node{node(t, "east", endpoint)})
		var reporter selector.Reporter = explicit
		if disabled {
			reporter = nil
		}
		o := openFeed(t, "", protocol("Subscribe", nil), WithSelector(sel), WithReporter(reporter))
		s, err := o.Open(ctx, "blocks")
		if err != nil {
			t.Fatal(err)
		}
		n, err := s.Recv(ctx)
		_ = s.Close()
		if err != nil || n != 100 {
			t.Fatal(n, err)
		}
		in, out := sel.events(), explicit.events()
		if len(in) != 1 || in[0].op != "open" || in[0].Outcome != selector.OutcomeObserved ||
			sel.pool.Snapshot()[0].Inflight != 0 {
			t.Fatal(in)
		}
		if event, _ := selector.GetAttr(in[0].Attrs, selector.KeyStreamEvent); event != selector.StreamEventOpened {
			t.Fatal(in)
		}
		if disabled {
			if len(out) != 0 {
				t.Fatal(out)
			}
			continue
		}
		if len(out) != 3 || out[0].Outcome != selector.OutcomeSuccess || out[1].op != "" || out[2].Outcome != selector.OutcomeObserved {
			t.Fatal(out)
		}
		if event, _ := selector.GetAttr(out[2].Attrs, selector.KeyStreamEvent); event != selector.StreamEventClosed {
			t.Fatal(out)
		}
	}
}

// TestDirectAuthenticationRejection 验证直连服务端实际拒绝后不会切换至节点池或退避重试。
func TestDirectAuthenticationRejection(t *testing.T) {
	endpoint := loopback(t, func(stdgrpc.ServerStream, string) error {
		return status.Error(codes.Unauthenticated, "bad subscription token")
	})
	ctx := testContext(t)
	o := openFeed(t, endpoint, protocol("Subscribe", nil))
	drain := selector.NewDrainNotifier(nil)
	drain.Apply(nil)
	rc, err := stream.NewReconnector[stream.Stream[uint64]](stream.ReconnectConfig{
		Classifier: DefaultClassifier(), DrainWatcher: drain,
		Sleep: func(context.Context, time.Duration) bool { t.Fatal("retried direct rejection"); return false },
	})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	err = rc.Run(ctx, stream.ReconnectHandler[stream.Stream[uint64]]{
		Open: func(ctx context.Context) (stream.Stream[uint64], error) {
			attempts++
			s, err := o.Open(ctx, "blocks")
			peer, _ := selector.FromPeerContext(ctx)
			if err != nil || peer.Node() == nil || peer.Node().ID() != stream.DirectNodeID {
				t.Fatal(err, peer.Node())
			}
			return s, err
		},
		Consume: func(ctx context.Context, s stream.Stream[uint64]) (int, error) {
			_, err := s.Recv(ctx)
			return 0, err
		},
		Hooks: stream.ReconnectHooks{OnDrained: func(context.Context, string) { t.Fatal("direct drain") }},
	})
	if status.Code(err) != codes.Unauthenticated || attempts != 1 {
		t.Fatal(err, attempts)
	}
}

type transportEnd struct{ closed chan struct{} }

func (e transportEnd) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (e transportEnd) HandleRPC(context.Context, stats.RPCStats)                         {}
func (e transportEnd) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (e transportEnd) HandleConn(_ context.Context, event stats.ConnStats) {
	if _, ok := event.(*stats.ConnEnd); ok {
		close(e.closed)
	}
}

// TestPanicBeforeStreamHandoff 验证外层恢复 panic 时底层连接、上下文和选点均已释放。
func TestPanicBeforeStreamHandoff(t *testing.T) {
	endpoint := loopback(t, func(stdgrpc.ServerStream, string) error { return nil })
	for _, stage := range []string{"headers", "handshake"} {
		t.Run(stage, func(t *testing.T) {
			ctx := testContext(t)
			r := newPool(2)
			n := node(t, "east", endpoint)
			r.Apply([]selector.Node{n})
			marker := errors.New("panic in " + stage)
			recoverPanic := func(next middleware.Handler) middleware.Handler {
				return func(ctx context.Context, req any) (reply any, err error) {
					defer func() {
						if v := recover(); v != nil {
							if v != marker {
								panic(v)
							}
							err = marker
						}
					}()
					return next(ctx, req)
				}
			}
			var child context.Context
			var conn *stdgrpc.ClientConn
			spec := protocol("Subscribe", nil)
			spec.Handshake = func(ctx context.Context, c *stdgrpc.ClientConn, _ selector.Node, _ string) (StreamSpec[uint64], error) {
				child, conn = ctx, c
				panic(marker)
			}
			ended := transportEnd{closed: make(chan struct{})}
			headers := func(selector.Node) map[string]string {
				if stage == "headers" {
					panic(marker)
				}
				return nil
			}
			o := openFeed(t, "", spec, WithSelector(r), WithNodeHeaders(headers), WithMiddlewares(recoverPanic),
				WithDialOptions(stdgrpc.WithStatsHandler(ended)))
			if s, err := o.Open(ctx, "blocks"); s != nil || err != marker {
				t.Fatal(s, err)
			}
			if stage == "handshake" && (child == nil || child.Err() == nil || conn.GetState() != connectivity.Shutdown) {
				t.Fatal("handshake resources still live")
			}
			if stage == "headers" && child != nil {
				t.Fatal("headers panic missed")
			}
			if err := waitFor(ctx, ended.closed); err != nil {
				t.Fatal("transport still open", err)
			}
			events := r.events()
			if len(events) != 1 || events[0].Outcome != selector.OutcomeNodeError || events[0].Err == nil ||
				r.pool.Snapshot()[0].Inflight != 0 {
				t.Fatal(events, r.pool.Snapshot())
			}
			picked, done, err := r.Select(ctx, selector.WithOperation("Subscribe"))
			if err != nil || picked != n {
				t.Fatal(picked, err)
			}
			done(ctx, selector.DoneInfo{Outcome: selector.OutcomeObserved})
		})
	}
}

// TestConcurrentOpenSeparatesNodeCredentials 多条流共享父元数据，各节点仅收到自己的凭据。
func TestConcurrentOpenSeparatesNodeCredentials(t *testing.T) {
	parent := metadata.AppendToOutgoingContext(testContext(t), "x-trace", "parent", "x-token", "inherited")
	r := newPool(2)
	var nodes []selector.Node
	for _, id := range []string{"east", "west"} {
		addr := loopback(t, func(s stdgrpc.ServerStream, req string) error {
			md, _ := metadata.FromIncomingContext(s.Context())
			if req != id || !slices.Equal(md.Get("x-token"), []string{id + "-key"}) ||
				!slices.Equal(md.Get("x-static"), []string{"fixed"}) || !slices.Equal(md.Get("x-trace"), []string{"parent"}) {
				return status.Error(codes.Internal, "crossed node metadata")
			}
			if err := sendFrame(s, "100"); err != nil {
				return err
			}
			<-s.Context().Done()
			return s.Context().Err()
		})
		nodes = append(nodes, node(t, id, addr))
	}
	r.Apply(nodes)
	o := openFeed(t, "", protocol("Subscribe", nil), WithSelector(r),
		WithHeaders(map[string]string{"X-Token": "static", "x-static": "fixed"}),
		WithNodeHeaders(func(n selector.Node) map[string]string { return map[string]string{"x-token": n.ID() + "-key"} }))
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := range 16 {
		wg.Go(func() {
			<-gate
			id := nodes[i%len(nodes)].ID()
			ctx := selector.WithContextOptions(parent, selector.WithPin(id))
			s, err := o.Open(ctx, id)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = s.Close() }()
			if n, err := s.Recv(ctx); n != 100 || err != nil {
				t.Errorf("node %s got %d: %v", id, n, err)
			}
		})
	}
	close(gate)
	wg.Wait()
	md, _ := metadata.FromOutgoingContext(parent)
	if !slices.Equal(md.Get("x-token"), []string{"inherited"}) || len(md.Get("x-static")) != 0 {
		t.Fatal("parent metadata mutated")
	}
	for _, snap := range r.pool.Snapshot() {
		state := snap.CustomState.(*balancer.StreamState)
		if state.DropSamples != 8 || state.ActiveStreams != 0 || snap.Inflight != 0 || snap.NodePenalty != 0 {
			t.Errorf("node snapshot %+v state %+v", snap, state)
		}
	}
}
