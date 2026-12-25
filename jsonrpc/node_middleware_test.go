package jsonrpc

import (
	"context"
	"errors"
	"net/http"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"strings"
	"testing"
	"time"
)

func TestAttemptTimeoutCancelsSlowAttempts(t *testing.T) {
	slow := NodeHandler(func(ctx context.Context, _ *NodeRequest) (*NodeResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	start := time.Now()
	_, err := AttemptTimeout(20*time.Millisecond)(slow)(t.Context(), &NodeRequest{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want one wrapping context.DeadlineExceeded", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("AttemptTimeout did not cut the attempt short")
	}

	// 上层 ctx 更早结束时以上层为准，不必等到 AttemptTimeout 的超时。
	parent, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() {
		_, err := AttemptTimeout(time.Hour)(slow)(parent, &NodeRequest{})
		errCh <- err
	}()
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want the parent context cancellation to win", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AttemptTimeout did not return after the parent context was canceled")
	}

	// d 不为正数时原样透传，不会给 ctx 加超时。
	var got context.Context
	fast := NodeHandler(func(ctx context.Context, _ *NodeRequest) (*NodeResponse, error) {
		got = ctx
		return okResponse(`{}`), nil
	})
	for _, d := range []time.Duration{0, -time.Second} {
		if _, err := AttemptTimeout(d)(fast)(t.Context(), &NodeRequest{}); err != nil {
			t.Fatalf("AttemptTimeout(%s): %v", d, err)
		}
		if _, ok := got.Deadline(); ok {
			t.Fatalf("AttemptTimeout(%s) must not add a deadline", d)
		}
	}
}

func TestNodeHeadersFuncSetsHeadersPerNode(t *testing.T) {
	var seen []http.Header
	capture := NodeHandler(func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
		seen = append(seen, req.Header.Clone())
		return okResponse(`{}`), nil
	})
	send := NodeHeadersFunc(func(node selector.Node) http.Header {
		return http.Header{"X-Key": {node.ID() + "-key"}, "Authorization": {"Bearer " + node.ID()}}
	})(capture)
	for _, id := range []string{"n1", "n2"} {
		req := &NodeRequest{
			Node:   testNode(t, id, "http://"+id),
			Header: http.Header{"X-Static": {"keep"}, "X-Key": {"static"}},
		}
		if _, err := send(t.Context(), req); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("captured %d requests, want 2", len(seen))
	}
	if seen[0].Get("X-Key") != "n1-key" || seen[0].Get("Authorization") != "Bearer n1" || seen[0].Get("X-Static") != "keep" {
		t.Fatalf("headers for n1 = %v, want per-node values overriding X-Key and keeping X-Static", seen[0])
	}
	if seen[1].Get("X-Key") != "n2-key" || seen[1].Get("Authorization") != "Bearer n2" {
		t.Fatalf("headers for n2 = %v, want them keyed by the node ID", seen[1])
	}

	// fn 为 nil 时什么都不做。
	untouched := NodeHandler(func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
		if len(req.Header) != 1 || req.Header.Get("X-Static") != "keep" {
			t.Errorf("request header was changed by a nil NodeHeadersFunc: %v", req.Header)
		}
		return okResponse(`{}`), nil
	})
	req := &NodeRequest{Header: http.Header{"X-Static": {"keep"}}}
	if _, err := NodeHeadersFunc(nil)(untouched)(t.Context(), req); err != nil {
		t.Fatalf("send: %v", err)
	}
}

func TestPathRewriteAppendsSuffixIdempotently(t *testing.T) {
	tests := []struct {
		name string
		url  string
		path string
		want string
	}{
		{"bare host", "http://host:8545", "/jsonrpc", "http://host:8545/jsonrpc"},
		{"trailing slash", "http://host:8545/", "jsonrpc", "http://host:8545/jsonrpc"},
		{"already suffixed", "http://host:8545/jsonrpc", "/jsonrpc", "http://host:8545/jsonrpc"},
		{"already suffixed with trailing slash", "http://host:8545/jsonrpc/", "/jsonrpc", "http://host:8545/jsonrpc/"},
		{"nested path", "https://host/api/v1", "/jsonrpc", "https://host/api/v1/jsonrpc"},
		{"query string preserved", "http://host/rpc?x=1&y=2", "/jsonrpc", "http://host/rpc/jsonrpc?x=1&y=2"},
		{"query string with credentials-like value", "http://host/rpc?token=a@b", "/jsonrpc", "http://host/rpc/jsonrpc?token=a@b"},
		{"empty path leaves the url alone", "http://host/rpc?x=1", "", "http://host/rpc?x=1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			captured := NodeHandler(func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
				if req.URL != tt.want {
					t.Errorf("URL = %q, want %q", req.URL, tt.want)
				}
				return okResponse(`{}`), nil
			})
			// 套两层同一个中间件，验证幂等：重复应用不会重复追加后缀。
			handler := PathRewrite(tt.path)(PathRewrite(tt.path)(captured))
			if _, err := handler(t.Context(), &NodeRequest{URL: tt.url}); err != nil {
				t.Fatalf("send: %v", err)
			}
		})
	}
}

func TestPathRewriteRejectsUnusableAddressesWithoutLeaking(t *testing.T) {
	// 与 http_transport_test.go 的同名场景一致：三种不可用的地址都必须在改写路径这一步失败。
	tests := []struct {
		name string
		url  string
	}{
		{"unsupported scheme", "ftp://alice:s3cr3t@example.com/rpc"},
		{"no scheme", "alice:s3cr3t@example.com:8545"},
		{"unparseable", "http://alice:s3cr3t@exa mple.com/%zz"},
	}
	handler := PathRewrite("/jsonrpc")(NodeHandler(func(context.Context, *NodeRequest) (*NodeResponse, error) {
		t.Error("the transport must not be reached with an unusable address")
		return okResponse(`{}`), nil
	}))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := handler(t.Context(), &NodeRequest{URL: tt.url})
			if err == nil {
				t.Fatal("PathRewrite must fail for an unusable address")
			}
			for _, secret := range []string{"alice", "s3cr3t"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error %q leaks the URL credential %q", err, secret)
				}
			}
		})
	}
}

func TestNodePathFuncResolvesPathPerNode(t *testing.T) {
	paths := map[string]string{"tron": "/jsonrpc", "other": ""}
	handler := NodePathFunc(func(node selector.Node) string { return paths[node.ID()] })(NodeHandler(
		func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
			return okResponse(`{"url":"` + req.URL + `"}`), nil
		}))
	resp, err := handler(t.Context(), &NodeRequest{Node: testNode(t, "tron", "http://trx"), URL: "http://trx"})
	if err != nil || !strings.Contains(string(resp.Body), "http://trx/jsonrpc") {
		t.Fatalf("resp = %s, err = %v, want /jsonrpc appended for the tron node", resp.Body, err)
	}
	resp, err = handler(t.Context(), &NodeRequest{Node: testNode(t, "other", "http://eth"), URL: "http://eth"})
	if err != nil || !strings.Contains(string(resp.Body), `"url":"http://eth"`) {
		t.Fatalf("resp = %s, err = %v, want the URL untouched for a node with an empty path", resp.Body, err)
	}
	if _, err := NodePathFunc(nil)(NodeHandler(func(context.Context, *NodeRequest) (*NodeResponse, error) {
		return okResponse(`{}`), nil
	}))(t.Context(), &NodeRequest{URL: "http://eth"}); err != nil {
		t.Fatalf("NodePathFunc(nil): %v", err)
	}
}

func TestNodeMiddlewaresNestOuterToInner(t *testing.T) {
	var order []string
	marker := func(name string) NodeMiddleware {
		return func(next NodeHandler) NodeHandler {
			return func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
				order = append(order, name)
				return next(ctx, req)
			}
		}
	}
	final := NodeHandler(func(context.Context, *NodeRequest) (*NodeResponse, error) {
		order = append(order, "transport")
		return okResponse(`{}`), nil
	})
	handler := chainNodeMiddleware([]NodeMiddleware{marker("outer"), nil, marker("inner")}, final)
	if _, err := handler(t.Context(), &NodeRequest{}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if strings.Join(order, ",") != "outer,inner,transport" {
		t.Fatalf("order = %v, want outer,inner,transport", order)
	}
}
