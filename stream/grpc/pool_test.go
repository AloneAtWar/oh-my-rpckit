package grpc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	transport "github.com/go-kratos/kratos/v3/transport"
	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// TestPoolBreakerDrainAndResume 验证坏节点熔断、拓扑摘除、跨节点续订和中间件元数据。
func TestPoolBreakerDrainAndResume(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	r := newPool(2)
	drain := selector.NewDrainNotifier(r)
	var attempts atomic.Int32
	endpoint := func(id string) string {
		return loopback(t, func(s stdgrpc.ServerStream, first string) error {
			md, _ := metadata.FromIncomingContext(s.Context())
			if !slices.Equal(md.Get("x-token"), []string{id + "-key"}) ||
				!slices.Equal(md.Get("x-network"), []string{"mainnet"}) ||
				!slices.Equal(md.Get("x-trace"), []string{"parent"}) {
				return status.Error(codes.Unauthenticated, "metadata mismatch")
			}
			if id == "bad" {
				attempts.Add(1)
				return status.Error(codes.Unavailable, "restarting")
			}
			want := "100"
			if id == "west" {
				want = "101"
			}
			if first != "slot="+want {
				return status.Error(codes.InvalidArgument, "resume from "+first)
			}
			if err := sendFrame(s, want); err != nil {
				return err
			}
			<-s.Context().Done()
			return s.Context().Err()
		})
	}
	bad, east, west := node(t, "bad", endpoint("bad")), node(t, "east", endpoint("east")), node(t, "west", endpoint("west"))
	drain.Apply([]selector.Node{bad})
	parent := &transporter{operation: "ingest"}
	ctx = transport.NewClientContext(ctx, &transporter{operation: "client"})
	ctx = transport.NewServerContext(ctx, parent)
	ctx = metadata.AppendToOutgoingContext(ctx, "x-trace", "parent")
	spec := protocol("Subscribe", nil)
	spec.Kind = "geyser"
	spec.Operation = "solanageyser.SubscribeBlocks"
	spec.RequestHeaders = func(slot string) map[string]string { return map[string]string{"x-from-slot": slot} }
	var picked []string
	observe := func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			raw, _ := transport.FromServerContext(ctx)
			tr, ok := raw.(Transporter)
			if !ok || tr.Kind() != spec.Kind || tr.Parent() != parent || tr.Endpoint() != "geyser-pool" ||
				tr.Operation() != spec.Operation || tr.Method() != spec.Method {
				t.Fatalf("transport %+v", raw)
			}
			header := tr.RequestHeader()
			if header.Get(HeaderMethod) != spec.Method || header.Get("x-from-slot") != req ||
				header.Get("x-token") != "" || header.Get("x-network") != "" {
				t.Fatal(header)
			}
			peer, ok := selector.FromPeerContext(ctx)
			if !ok || peer.Node() != nil {
				t.Fatal("expected empty peer")
			}
			reply, err := next(ctx, "slot="+req.(string))
			if n := peer.Node(); n != nil {
				picked = append(picked, n.ID())
			}
			return reply, err
		}
	}
	headers := map[string]string{"X-Token": "static", "x-network": "mainnet"}
	static := WithHeaders(headers)
	headers["x-network"] = "changed"
	o := openFeed(t, "geyser-pool", spec, WithSelector(r), WithMiddlewares(observe), static, WithNodeHeaders(func(n selector.Node) map[string]string { return map[string]string{"x-token": n.ID() + "-key"} }))
	var sleeps int
	rc, err := stream.NewReconnector[stream.Stream[uint64]](stream.ReconnectConfig{
		Classifier: DefaultClassifier(), DrainWatcher: drain,
		Sleep: func(context.Context, time.Duration) bool { sleeps++; return sleeps <= 3 },
	})
	if err != nil {
		t.Fatal(err)
	}
	var failures []error
	var drained []string
	next := uint64(100)
	err = rc.Run(ctx, stream.ReconnectHandler[stream.Stream[uint64]]{
		Open: func(ctx context.Context) (stream.Stream[uint64], error) { return o.Open(ctx, fmt.Sprint(next)) },
		Consume: func(ctx context.Context, s stream.Stream[uint64]) (int, error) {
			n, err := s.Recv(ctx)
			if err != nil {
				return 0, err
			}
			if n != next {
				t.Fatalf("expected %d got %d", next, n)
			}
			next++
			if n == 100 {
				drain.Apply([]selector.Node{bad, west})
				_, err = s.Recv(ctx)
				return 1, err
			}
			cancel()
			return 1, nil
		},
		Hooks: stream.ReconnectHooks{
			OnDrained: func(_ context.Context, id string) { drained = append(drained, id) },
			OnError: func(_ context.Context, err error) {
				failures = append(failures, err)
				if len(failures) != 3 {
					return
				}
				snap := r.pool.Snapshot()[0]
				state := snap.CustomState.(*balancer.StreamState)
				if snap.NodeID != "bad" || snap.Circuit != balancer.CircuitOpen || snap.NodePenalty <= 1 ||
					state.ShortDropRate != 1 || state.ActiveStreams != 0 || len(snap.Ops) != 1 ||
					snap.Ops[0].Operation != "Subscribe" || snap.Ops[0].ErrorRate != 1 {
					t.Fatal(snap, state)
				}
				if _, _, err := r.Select(ctx, selector.WithOperation("Subscribe")); !unavailable(err, selector.ReasonCircuitOpen) {
					t.Fatalf("expected circuit open: %v", err)
				}
				drain.Apply([]selector.Node{bad, east})
			},
		},
	})
	if err != nil || ctx.Err() != context.Canceled || next != 102 ||
		!slices.Equal(picked, []string{"bad", "bad", "east", "west"}) || attempts.Load() != 2 || sleeps != 3 ||
		!slices.Equal(drained, []string{"east"}) {
		t.Fatal(err, next, picked, sleeps, drained, failures)
	}
	if len(failures) != 3 || status.Code(failures[0]) != codes.Unavailable ||
		!unavailable(failures[1], selector.ReasonAllExcluded) || status.Code(failures[2]) != codes.Unavailable {
		t.Fatal(failures)
	}
	for _, event := range r.events() {
		ev, _ := selector.GetAttr(event.Attrs, selector.KeyStreamEvent)
		if ev == selector.StreamEventClosed && event.id != "bad" && event.Outcome != selector.OutcomeObserved {
			t.Fatal(event)
		}
	}
}

func unavailable(err error, reason selector.UnavailableReason) bool {
	var u *selector.UnavailableError
	return errors.As(err, &u) && u.Reason == reason
}

// TestHyperliquidPongAndDiscontinuity 验证首个 Pong 确认健康及消费侧对跳块的处理。
func TestHyperliquidPongAndDiscontinuity(t *testing.T) {
	ctx := testContext(t)
	data := make(chan struct{})
	endpoint := loopback(t, func(s stdgrpc.ServerStream, topic string) error {
		if topic != "trades" {
			return status.Error(codes.InvalidArgument, topic)
		}
		for range 2 {
			frame, err := readFrame(s)
			if err != nil || frame != "ping" {
				return status.Error(codes.Internal, "missing client ping")
			}
			if err := sendFrame(s, "pong"); err != nil {
				return err
			}
		}
		if err := waitFor(s.Context(), data); err != nil {
			return err
		}
		if err := sendFrame(s, "100"); err != nil {
			return err
		}
		if err := sendFrame(s, "102"); err != nil {
			return err
		}
		<-s.Context().Done()
		return s.Context().Err()
	})
	r := newPool(2)
	r.Apply([]selector.Node{node(t, "trades", endpoint)})
	o := openFeed(t, "", protocol("StreamData", nil), WithSelector(r), WithPingInterval(5*time.Millisecond))
	s, err := o.Open(ctx, "trades")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := waitFor(ctx, r.firstHealthy); err != nil {
		t.Fatal(err)
	}
	got := r.events()
	if len(got) != 2 || got[1].Outcome != selector.OutcomeSuccess || got[1].op != "StreamData" {
		t.Fatal(got)
	}
	close(data)
	if n, err := s.Recv(ctx); n != 100 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := s.Recv(ctx); err == nil || !strings.Contains(err.Error(), "trades: block discontinuity: expected 101, got 102") {
		t.Fatal(err)
	}
	_ = s.Close()
	got = r.events()
	if len(got) != 5 || got[3].Outcome != selector.OutcomeNodeError || got[4].op != "" ||
		got[4].Outcome != selector.OutcomeNodeError || strings.HasPrefix(got[3].Err.Error(), "trades:") {
		t.Fatal(got)
	}
}

// TestHyperliquidFatalStopsAllFeeds 验证并发订阅共享重连器时由外层联动停止。
func TestHyperliquidFatalStopsAllFeeds(t *testing.T) {
	ctx, stop := context.WithCancel(testContext(t))
	defer stop()
	live := make(chan struct{})
	endpoint := loopback(t, func(s stdgrpc.ServerStream, topic string) error {
		if topic == "orders" {
			if err := waitFor(s.Context(), live); err != nil {
				return err
			}
			return status.Error(codes.InvalidArgument, "invalid start block")
		}
		if err := sendFrame(s, "100"); err != nil {
			return err
		}
		<-s.Context().Done()
		return s.Context().Err()
	})
	var closed atomic.Int32
	o := openFeed(t, endpoint, protocol("StreamData", &closed))
	rc, err := stream.NewReconnector[stream.Stream[uint64]](stream.ReconnectConfig{Classifier: DefaultClassifier()})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		topic string
		err   error
	}
	results := make(chan result, 2)
	for _, topic := range []string{"orders", "trades"} {
		go func() {
			err := rc.Run(ctx, stream.ReconnectHandler[stream.Stream[uint64]]{
				Open: func(ctx context.Context) (stream.Stream[uint64], error) { return o.Open(ctx, topic) },
				Consume: func(ctx context.Context, s stream.Stream[uint64]) (int, error) {
					n, err := s.Recv(ctx)
					if err != nil {
						return 0, err
					}
					if topic == "trades" && n == 100 {
						close(live)
					}
					_, err = s.Recv(ctx)
					return 1, err
				},
			})
			if err != nil {
				stop()
			}
			results <- result{topic, err}
		}()
	}
	got := map[string]error{}
	for range 2 {
		res := <-results
		got[res.topic] = res.err
	}
	if status.Code(got["orders"]) != codes.InvalidArgument || got["trades"] != nil ||
		ctx.Err() != context.Canceled || closed.Load() != 2 {
		t.Fatal(got, ctx.Err(), closed.Load())
	}
}
