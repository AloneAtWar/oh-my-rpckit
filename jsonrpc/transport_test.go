package jsonrpc

import (
	"context"
	"net/http"
	"sync"
	"testing"

	kratos "github.com/go-kratos/kratos/v3/middleware"
	kratosTransport "github.com/go-kratos/kratos/v3/transport"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// fakeTransporter 是测试用的外层 Kratos Transporter。
type fakeTransporter struct{ endpoint string }

// Kind 返回测试用的固定标识。
func (*fakeTransporter) Kind() kratosTransport.Kind { return kratosTransport.Kind("fake") }

// Endpoint 返回构造时给出的 endpoint。
func (f *fakeTransporter) Endpoint() string { return f.endpoint }

// Operation 返回空串。
func (*fakeTransporter) Operation() string { return "" }

// RequestHeader 返回空的头载体。
func (*fakeTransporter) RequestHeader() kratosTransport.Header { return headerCarrier{} }

// ReplyHeader 返回空的头载体。
func (*fakeTransporter) ReplyHeader() kratosTransport.Header { return headerCarrier{} }

var _ kratosTransport.Transporter = (*fakeTransporter)(nil)

// seenTransport 是 Call 中间件在进入时看到的 Transporter 与 Peer。
type seenTransport struct {
	transporter *Transporter
	peer        *selector.Peer
}

// captureTransport 返回一个把 ctx 里的 JSON-RPC Transporter 与 Peer 记下来的 Call 中间件。
func captureTransport(seen *[]seenTransport) kratos.Middleware {
	var mu sync.Mutex
	return func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := kratosTransport.FromServerContext(ctx)
			if !ok {
				return nil, errNoMiddlewareResult
			}
			jsonrpcTransport, ok := tr.(*Transporter)
			if !ok {
				return nil, errNoMiddlewareResult
			}
			peer, _ := selector.FromPeerContext(ctx)
			mu.Lock()
			*seen = append(*seen, seenTransport{transporter: jsonrpcTransport, peer: peer})
			mu.Unlock()
			return next(ctx, req)
		}
	}
}

func TestTransporterCarriesCallMetadata(t *testing.T) {
	server, _ := newEchoServer(t)
	var seen []seenTransport
	client := mustClient(t, server, WithMiddlewares(captureTransport(&seen)))

	if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	if _, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}}); err != nil {
		t.Fatalf("BatchRaw: %v", err)
	}
	if len(seen) != 2 {
		t.Fatalf("the middleware saw %d calls, want 2", len(seen))
	}

	single := seen[0].transporter
	if single.Kind() != KindJSONRPC || single.Kind().String() != "jsonrpc" {
		t.Errorf("Kind() = %q, want %q", single.Kind(), KindJSONRPC)
	}
	if single.Endpoint() != server.URL {
		t.Errorf("Endpoint() = %q, want the logical endpoint %q", single.Endpoint(), server.URL)
	}
	if single.Operation() != "eth_blockNumber" || single.Method() != "eth_blockNumber" {
		t.Errorf("Operation()/Method() = %q / %q, want the JSON-RPC method", single.Operation(), single.Method())
	}
	if got := single.RequestHeader().Get(headerMethod); got != "eth_blockNumber" {
		t.Errorf("RequestHeader x-method = %q, want the JSON-RPC method", got)
	}
	if single.ReplyHeader() == nil || single.Parent() != nil {
		t.Errorf("ReplyHeader/Parent = %v / %v, want a writable reply header and no parent", single.ReplyHeader(), single.Parent())
	}
	if peer := seen[0].peer; peer == nil || peer.Node() == nil || peer.Node().ID() != directNodeID {
		t.Errorf("peer node = %v, want the direct node visible to middlewares", peer)
	}

	batch := seen[1].transporter
	if batch.Operation() != OperationBatch || batch.Method() != OperationBatch || batch.RequestHeader().Get(headerMethod) != OperationBatch {
		t.Errorf("batch Operation()/Method()/header = %q / %q / %q, want %q", batch.Operation(), batch.Method(),
			batch.RequestHeader().Get(headerMethod), OperationBatch)
	}
}

func TestTransporterParentIsTheOuterTransport(t *testing.T) {
	server, _ := newEchoServer(t)
	var seen []seenTransport
	client := mustClient(t, server, WithMiddlewares(captureTransport(&seen)))

	// 优先取 server context 里的外层 transport（如 chainscanner 的）。
	outer := &fakeTransporter{endpoint: "outer"}
	_ = callRawErr(kratosTransport.NewServerContext(t.Context(), outer), client, "m", nil)
	// 其次取 client context 里的。
	clientOuter := &fakeTransporter{endpoint: "client-outer"}
	_ = callRawErr(kratosTransport.NewClientContext(t.Context(), clientOuter), client, "m", nil)
	// 都没有时为 nil。
	_ = callRawErr(t.Context(), client, "m", nil)

	if len(seen) != 3 {
		t.Fatalf("the middleware saw %d calls, want 3", len(seen))
	}
	if seen[0].transporter.Parent() != outer {
		t.Errorf("Parent() = %v, want the server-context transport", seen[0].transporter.Parent())
	}
	if seen[1].transporter.Parent() != clientOuter {
		t.Errorf("Parent() = %v, want the client-context transport", seen[1].transporter.Parent())
	}
	if seen[2].transporter.Parent() != nil {
		t.Errorf("Parent() = %v, want nil without an outer transport", seen[2].transporter.Parent())
	}
}

func TestTransporterEndpointNeverCarriesCredentials(t *testing.T) {
	var seen []seenTransport
	client, err := NewClient("http://alice:s3cr3t@127.0.0.1:1/rpc", WithHTTPClient(http.DefaultClient),
		WithMiddlewares(captureTransport(&seen)))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	// 地址不可达，调用会失败，但 Transporter 已经交给了中间件。
	_ = callRawErr(t.Context(), client, "m", nil)
	if len(seen) != 1 {
		t.Fatalf("the middleware saw %d calls, want 1", len(seen))
	}
	if got := seen[0].transporter.Endpoint(); got != "http://redacted@127.0.0.1:1/rpc" {
		t.Fatalf("Endpoint() = %q, want the redacted endpoint", got)
	}
}
