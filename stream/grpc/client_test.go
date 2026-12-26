package grpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	transport "github.com/go-kratos/kratos/v3/transport"
	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// TestDefaultClassifier 验证包装后的 gRPC 状态码在不同阶段的映射。
func TestDefaultClassifier(t *testing.T) {
	c := DefaultClassifier()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		code         codes.Code
		open, stable selector.Outcome
		failure      stream.FailureClass
	}{
		{codes.Unimplemented, selector.OutcomeUnsupported, selector.OutcomeUnsupported, stream.FailureRejected},
		{codes.ResourceExhausted, selector.OutcomeRateLimited, selector.OutcomeRateLimited, stream.FailureRetryable},
		{codes.InvalidArgument, selector.OutcomeNodeError, selector.OutcomeObserved, stream.FailureFatal},
		{codes.FailedPrecondition, selector.OutcomeNodeError, selector.OutcomeObserved, stream.FailureFatal},
		{codes.PermissionDenied, selector.OutcomeNodeError, selector.OutcomeObserved, stream.FailureRejected},
		{codes.Unauthenticated, selector.OutcomeNodeError, selector.OutcomeObserved, stream.FailureRejected},
		{codes.Canceled, selector.OutcomeNodeError, selector.OutcomeObserved, stream.FailureRetryable},
		{codes.Unavailable, selector.OutcomeNodeError, selector.OutcomeObserved, stream.FailureRetryable},
	} {
		err := fmt.Errorf("feed: %w", status.Error(tc.code, "failure"))
		if c.ClassifyOpen(canceled, err) != selector.OutcomeCanceled || c.ClassifyOpen(nil, err) != tc.open ||
			c.ClassifyOpen(t.Context(), err) != tc.open || c.ClassifyClosed(err, true) != tc.open ||
			c.ClassifyClosed(err, false) != tc.stable || c.ClassifyFailure(err) != tc.failure {
			t.Errorf("wrong classification for %v", tc.code)
		}
	}
}

// TestOpenerOptionsAndValidation 区分构造期与调用期错误并检查选项优先级。
func TestOpenerOptionsAndValidation(t *testing.T) {
	spec := protocol("Subscribe", nil)
	if _, err := NewOpener("", OpenSpec[string, int]{}); err != ErrEmptyMethod {
		t.Fatal(err)
	}
	if _, err := NewOpener("", OpenSpec[string, int]{Method: "test"}); err != ErrNilHandshake {
		t.Fatal(err)
	}
	r := newPool(1)
	if _, err := NewOpener("", spec, WithSelector(r), WithSelector(nil)); err != ErrNilSelector {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"", "   "} {
		o := openFeed(t, endpoint, spec)
		if _, err := o.Open(nil, ""); !errors.Is(err, stream.ErrNilContext) {
			t.Fatal(err)
		}
		if _, err := o.Open(t.Context(), ""); err != ErrEmptyEndpoint {
			t.Fatal(err)
		}
	}
	cfg, err := resolveOptions([]Option{WithSelector(nil), WithSelector(r), WithStreamBuffer(-1), WithMaxRecvMessageSize(-1), WithClock(nil), WithClassifier(nil)})
	if err != nil || cfg.health.Reporter != r || cfg.buffer != DefaultStreamBuffer ||
		cfg.maxRecvMessageSize != DefaultMaxRecvMessageSize || cfg.health.Clock == nil ||
		cfg.health.Classifier == nil {
		t.Fatal(cfg, err)
	}
	cfg, err = resolveOptions([]Option{WithReporter(r), WithReporter(nil), WithSelector(r)})
	if err != nil || cfg.health.Reporter != nil {
		t.Fatal(cfg, err)
	}
}

// TestDialTargetAndRedaction 验证协议默认凭据和异常地址的凭据脱敏。
func TestDialTargetAndRedaction(t *testing.T) {
	for endpoint, want := range map[string]string{"grpc://login:secret@localhost:1234": "insecure", "grpcs://localhost:1234": "tls", "passthrough:///localhost:1234": "tls"} {
		target, creds, err := dialTarget(endpoint, nil)
		if err != nil || target != "passthrough:///localhost:1234" || creds.Info().SecurityProtocol != want {
			t.Fatal(target, creds, err)
		}
	}
	_, creds, err := dialTarget("grpcs://localhost:1234", insecure.NewCredentials())
	if err != nil || creds.Info().SecurityProtocol != "insecure" {
		t.Fatal(creds, err)
	}
	for _, bad := range []string{"grpc:///bad", "grpcs://:123", "grpc://user:secret@bad host/%zz", "grpc://user:secret@", "passthrough:///"} {
		o := openFeed(t, bad, protocol("Subscribe", nil))
		_, err := o.Open(t.Context(), "")
		if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "user") {
			t.Fatal(err)
		}
	}
}

// TestDialTimeoutAndCancellationSettleOnce 区分上游连接超时与调用方取消。
func TestDialTimeoutAndCancellationSettleOnce(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		parent := testContext(t)
		ctx, cancel := context.WithCancel(parent)
		defer cancel()
		entered := make(chan struct{}, 1)
		dialer := func(ctx context.Context, _ string) (net.Conn, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		timeout := 100 * time.Millisecond
		wantErr, wantOutcome := context.DeadlineExceeded, selector.OutcomeNodeError
		if canceled {
			timeout = time.Minute
			wantErr, wantOutcome = context.Canceled, selector.OutcomeCanceled
		}
		r := newPool(1)
		r.Apply([]selector.Node{node(t, "stalled", "grpc://login:token@127.0.0.1:1234")})
		o := openFeed(t, "", protocol("Subscribe", nil), WithSelector(r), WithConnectTimeout(timeout),
			WithDialOptions(stdgrpc.WithContextDialer(dialer)))
		result := make(chan error, 1)
		go func() { _, err := o.Open(ctx, ""); result <- err }()
		if canceled {
			if err := waitFor(parent, entered); err != nil {
				t.Fatal("dialer not reached", err)
			}
			if r.pool.Snapshot()[0].Inflight != 1 || len(r.events()) != 0 {
				t.Fatal("Open settled before cancellation")
			}
			cancel()
		}
		select {
		case err := <-result:
			got := r.events()
			if !errors.Is(err, wantErr) || strings.Contains(err.Error(), "token") || len(got) != 1 ||
				got[0].Err != err || got[0].Outcome != wantOutcome || r.pool.Snapshot()[0].Inflight != 0 {
				t.Fatal(err, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Open still waiting on dial")
		}
	}
}

// TestHandshakeFailureClosesConnection 核对实际首帧遭服务端拒绝及缺失 Pump 时的连接与选点结算。
func TestHandshakeFailureClosesConnection(t *testing.T) {
	for code, want := range map[codes.Code]selector.Outcome{
		codes.ResourceExhausted: selector.OutcomeRateLimited, codes.Unimplemented: selector.OutcomeUnsupported,
		codes.DeadlineExceeded: selector.OutcomeNodeError, codes.Unavailable: selector.OutcomeNodeError,
		codes.Internal: selector.OutcomeNodeError, codes.Unauthenticated: selector.OutcomeNodeError,
		codes.PermissionDenied: selector.OutcomeNodeError, codes.OK: selector.OutcomeNodeError,
	} {
		t.Run(code.String(), func(t *testing.T) {
			endpoint := loopback(t, func(s stdgrpc.ServerStream, _ string) error {
				if code == codes.OK {
					return sendFrame(s, "accepted")
				}
				return status.Error(code, "subscription refused")
			})
			r := newPool(1)
			r.Apply([]selector.Node{node(t, "test", endpoint)})
			spec := protocol("Subscribe", nil)
			var conn *stdgrpc.ClientConn
			var child context.Context
			spec.Handshake = func(ctx context.Context, c *stdgrpc.ClientConn, _ selector.Node, _ string) (StreamSpec[uint64], error) {
				child, conn = ctx, c
				if conn.GetState() != connectivity.Ready {
					t.Fatal("handshake before Ready")
				}
				raw, err := conn.NewStream(ctx, &stdgrpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/feed/Subscribe")
				if err != nil {
					return StreamSpec[uint64]{}, err
				}
				if err = sendFrame(raw, "subscribe"); err != nil {
					return StreamSpec[uint64]{}, err
				}
				_, err = readFrame(raw)
				return StreamSpec[uint64]{}, err
			}
			o := openFeed(t, "", spec, WithSelector(r))
			s, err := o.Open(testContext(t), "")
			got := r.events()
			if err == nil || s != nil || conn == nil || conn.GetState() != connectivity.Shutdown ||
				context.Cause(child) != err || len(got) != 1 || got[0].Outcome != want || got[0].Err != err {
				t.Fatal(err, got)
			}
			if code == codes.OK && !strings.Contains(err.Error(), "pump") || code != codes.OK && status.Code(err) != code {
				t.Fatal(err)
			}
			if WaitReady(t.Context(), conn, time.Second) == nil || WaitReady(t.Context(), conn, 0) != nil {
				t.Error("unexpected shutdown / disabled wait")
			}
		})
	}
}

// TestDirectPeerAndMiddlewareCleanup 验证直连节点复用与中间件失败清理。
func TestDirectPeerAndMiddlewareCleanup(t *testing.T) {
	addr := loopback(t, func(s stdgrpc.ServerStream, _ string) error { <-s.Context().Done(); return s.Context().Err() })
	endpoint := strings.Replace(addr, "grpc://", "grpcs://login:secret@", 1)
	ctx := testContext(t)
	peer := &selector.Peer{}
	parent := &transporter{operation: "parent"}
	ctx = selector.NewPeerContext(transport.NewClientContext(ctx, parent), peer)
	var halfClosed atomic.Int32
	spec := protocol("Subscribe", &halfClosed)
	handshake := spec.Handshake
	spec.Handshake = func(ctx context.Context, c *stdgrpc.ClientConn, n selector.Node, v string) (StreamSpec[uint64], error) {
		if n.ID() != stream.DirectNodeID || n.Address() != endpoint || n.Scheme() != "grpcs" || n != peer.Node() {
			t.Fatalf("direct peer mismatch: %+v", n)
		}
		return handshake(ctx, c, n, v)
	}
	rejected := errors.New("middleware rejected opened stream")
	reject := func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, v any) (any, error) {
			tr, _ := transport.FromServerContext(ctx)
			meta := tr.(Transporter)
			if meta.Parent() != parent || meta.Operation() != spec.Method || meta.Kind() != KindGRPCStream ||
				meta.Endpoint() != strings.Replace(endpoint, "login:secret", "redacted", 1) {
				t.Fatal(meta)
			}
			h := tr.ReplyHeader()
			h.Set("trace", "1")
			h.Add("trace", "2")
			if !slices.Equal(h.Values("trace"), []string{"1", "2"}) || !slices.Equal(h.Keys(), []string{"trace"}) {
				t.Fatal(h)
			}
			reply, err := next(ctx, v)
			if err != nil {
				return reply, err
			}
			return reply, rejected
		}
	}
	r := newPool(1)
	o := openFeed(t, endpoint, spec, WithMiddlewares(reject), WithTransportCredentials(insecure.NewCredentials()), WithReporter(r), WithDialOptions(stdgrpc.WithUserAgent("test")), WithKeepalive(DefaultKeepalive()))
	var cached selector.Node
	for i := range 2 {
		s, err := o.Open(ctx, "confirmed")
		if s != nil || err != rejected || halfClosed.Load() != int32(i+1) {
			t.Fatal(s, err, halfClosed.Load())
		}
		if i != 0 && peer.Node() != cached {
			t.Fatal("direct node was not cached")
		}
		cached = peer.Node()
	}
	got := r.events()
	if len(got) != 2 || got[0].Err != nil || got[0].Outcome != selector.OutcomeObserved {
		t.Fatal(got)
	}
}

// TestResolverCredentialsAndBareAddresses 验证展示保留占位符，拨号地址不含任何凭据或占位符。
func TestResolverCredentialsAndBareAddresses(t *testing.T) {
	for _, tc := range []struct{ raw, display, target, scheme string }{
		{"[::1]:443", "[::1]:443", "[::1]:443", ""},
		{"host:443", "host:443", "host:443", ""},
		{"127.0.0.1:443", "127.0.0.1:443", "127.0.0.1:443", ""},
		{"user:pass@host:443", "redacted@host:443", "host:443", ""},
		{"grpc://user:pass@host:443", "grpc://redacted@host:443", "passthrough:///host:443", "grpc"},
		{"passthrough:///user:pass@host:443", "passthrough:///redacted@host:443", "passthrough:///host:443", "passthrough"},
		{"dns:///user:pass@host:443", "dns:///redacted@host:443", "dns:///host:443", "dns"},
		{"dns:///user:pass@[::1]:443", "dns:///redacted@[::1]:443", "dns:///[::1]:443", "dns"},
	} {
		target, _, err := dialTarget(tc.raw, nil)
		if err != nil || target != tc.target || RedactEndpoint(tc.raw) != tc.display || directScheme(tc.raw) != tc.scheme {
			t.Errorf("target %q display %q scheme %q err %v", target, RedactEndpoint(tc.raw), directScheme(tc.raw), err)
		}
	}
	for _, raw := range []string{"passthrough:///user:pass@bad%zz", "dns:///user:pass@bad%zz"} {
		_, _, err := dialTarget(raw, nil)
		if err == nil || strings.Contains(err.Error(), "pass@") || strings.Contains(err.Error(), "user") {
			t.Fatal(err)
		}
	}
	if WaitReady(t.Context(), nil, time.Second) == nil || WaitReady(t.Context(), nil, 0) == nil {
		t.Fatal("accepted nil connection")
	}
}

// TestInvalidMiddlewareReplies 验证中间件返回空值或错误类型时不触发类型断言 panic。
func TestInvalidMiddlewareReplies(t *testing.T) {
	for _, reply := range []any{nil, 42} {
		mw := func(middleware.Handler) middleware.Handler {
			return func(context.Context, any) (any, error) { return reply, nil }
		}
		o := openFeed(t, "", protocol("Subscribe", nil), WithMiddlewares(mw))
		if s, err := o.Open(t.Context(), ""); s != nil || err == nil {
			t.Fatal(s, err)
		}
	}
}

// TestNilOptionsAndAutomaticPeer 验证忽略空配置项并在逻辑地址为空时按节点池建流。
func TestNilOptionsAndAutomaticPeer(t *testing.T) {
	addr := loopback(t, func(s stdgrpc.ServerStream, _ string) error { return sendFrame(s, "100") })
	r := newPool(2)
	n := node(t, "picked", addr)
	r.Apply([]selector.Node{n})
	var picked selector.Node
	observe := func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, v any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || tr.Endpoint() != "" {
				t.Fatal(tr)
			}
			p, ok := selector.FromPeerContext(ctx)
			if !ok || p.Node() != nil {
				t.Fatal("missing empty peer")
			}
			reply, err := next(ctx, v)
			picked = p.Node()
			return reply, err
		}
	}
	type outcomeOnly struct{ stream.OutcomeClassifier }
	o := openFeed(t, "", protocol("Subscribe", nil), nil, WithSelector(r), WithMiddlewares(nil, observe, nil),
		WithDialOptions(nil, stdgrpc.WithUserAgent("test"), nil), WithClassifier(outcomeOnly{DefaultClassifier()}), nil)
	ctx := testContext(t)
	s, err := o.Open(ctx, "confirmed")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if v, err := s.Recv(ctx); err != nil || v != 100 || picked != n {
		t.Fatal(v, err, picked)
	}
}

// TestPassthroughCredentialsStayOffWire 验证三斜杠地址对中间件脱敏且拨号器收到纯主机地址。
func TestPassthroughCredentialsStayOffWire(t *testing.T) {
	endpoint := loopback(t, func(s stdgrpc.ServerStream, _ string) error { return sendFrame(s, "100") })
	host := strings.TrimPrefix(endpoint, "grpc://")
	raw := "passthrough:///user:pass@" + host
	observe := func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, v any) (any, error) {
			tr, _ := transport.FromServerContext(ctx)
			if tr.Endpoint() != "passthrough:///redacted@"+host {
				t.Fatal(tr.Endpoint())
			}
			return next(ctx, v)
		}
	}
	dial := func(ctx context.Context, addr string) (net.Conn, error) {
		if addr != host {
			t.Errorf("unexpected dial address %q", addr)
			return nil, errors.New("wrong dial address")
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	o := openFeed(t, raw, protocol("Subscribe", nil), WithMiddlewares(observe),
		WithTransportCredentials(insecure.NewCredentials()), WithDialOptions(stdgrpc.WithContextDialer(dial)))
	ctx := testContext(t)
	s, err := o.Open(ctx, "blocks")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if v, err := s.Recv(ctx); err != nil || v != 100 {
		t.Fatal(v, err)
	}
}
