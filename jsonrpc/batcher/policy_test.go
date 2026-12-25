package batcher

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// policyOf 用给定的开关与三个上限拼出一个节点策略。
func policyOf(supports bool, size, bytes int, wait time.Duration) NodePolicy {
	return NodePolicy{SupportsBatch: supports, MaxSize: size, MaxBytes: bytes, MaxWait: wait}
}

func TestDefaultNodePolicyMatchesTheRecommendedValues(t *testing.T) {
	want := policyOf(true, 25, 512<<10, 3*time.Millisecond)
	if got := DefaultNodePolicy(); got != want {
		t.Fatalf("DefaultNodePolicy() = %+v, want %+v", got, want)
	}
	if DefaultMaxSize != 25 || DefaultMaxBytes != 512<<10 || DefaultMaxWait != 3*time.Millisecond {
		t.Fatalf("recommended defaults = %d / %d / %s, want 25 / 524288 / 3ms", DefaultMaxSize, DefaultMaxBytes, DefaultMaxWait)
	}
}

func TestResolveNodePolicyFromMetadata(t *testing.T) {
	base := policyOf(true, 20, 4096, 4*time.Millisecond)
	with := func(supports bool, size, bytes int, wait time.Duration) NodePolicy {
		return policyOf(supports, size, bytes, wait)
	}
	tests := []struct {
		name     string
		metadata map[string]string
		want     NodePolicy
	}{
		{"absent", nil, base},
		{"empty", map[string]string{}, base},
		{"supports_batch=false", map[string]string{"supports_batch": "false"}, with(false, 20, 4096, 4*time.Millisecond)},
		{"supports_batch=0", map[string]string{"supports_batch": "0"}, with(false, 20, 4096, 4*time.Millisecond)},
		{"supports_batch=TRUE enables", map[string]string{"supports_batch": "TRUE"}, base},
		{"supports_batch invalid keeps the default", map[string]string{"supports_batch": "maybe"}, base},
		{"batch_max_size", map[string]string{"batch_max_size": "10"}, with(true, 10, 4096, 4*time.Millisecond)},
		{"batch_max_size padded", map[string]string{"batch_max_size": " 12 "}, with(true, 12, 4096, 4*time.Millisecond)},
		{"batch_max_size=0 disables", map[string]string{"batch_max_size": "0"}, with(true, 0, 4096, 4*time.Millisecond)},
		{"batch_max_size=1 disables", map[string]string{"batch_max_size": "1"}, with(true, 1, 4096, 4*time.Millisecond)},
		{"batch_max_size negative ignored", map[string]string{"batch_max_size": "-3"}, base},
		{"batch_max_size non-integer ignored", map[string]string{"batch_max_size": "1.5"}, base},
		{"batch_max_size overflow ignored", map[string]string{"batch_max_size": "99999999999999999999"}, base},
		{"max_batch alias", map[string]string{"max_batch": "8"}, with(true, 8, 4096, 4*time.Millisecond)},
		{"batch_max_size wins over max_batch", map[string]string{"batch_max_size": "10", "max_batch": "8"}, with(true, 10, 4096, 4*time.Millisecond)},
		{"invalid batch_max_size does not fall back to max_batch", map[string]string{"batch_max_size": "x", "max_batch": "8"}, base},
		{"batch_max_bytes", map[string]string{"batch_max_bytes": "2048"}, with(true, 20, 2048, 4*time.Millisecond)},
		{"batch_max_bytes=0 ignored", map[string]string{"batch_max_bytes": "0"}, base},
		{"batch_max_bytes negative ignored", map[string]string{"batch_max_bytes": "-5"}, base},
		{"batch_max_bytes not a number ignored", map[string]string{"batch_max_bytes": "1k"}, base},
		{"batch_max_wait", map[string]string{"batch_max_wait": "2ms"}, with(true, 20, 4096, 2*time.Millisecond)},
		{"batch_max_wait padded", map[string]string{"batch_max_wait": " 5ms "}, with(true, 20, 4096, 5*time.Millisecond)},
		{"batch_max_wait=0 ignored", map[string]string{"batch_max_wait": "0ms"}, base},
		{"batch_max_wait negative ignored", map[string]string{"batch_max_wait": "-1s"}, base},
		{"batch_max_wait unparsable ignored", map[string]string{"batch_max_wait": "soon"}, base},
		{"all keys together", map[string]string{"supports_batch": "0", "batch_max_size": "6", "batch_max_bytes": "1024", "batch_max_wait": "1ms"},
			with(false, 6, 1024, time.Millisecond)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := testNode(t, "n", selector.WithMetadata(tt.metadata))
			// 非法的标签值静默忽略、回退到 defaults，绝不 panic。
			if got := ResolveNodePolicyFromMetadata(node, base); got != tt.want {
				t.Fatalf("ResolveNodePolicyFromMetadata(%v) = %+v, want %+v", tt.metadata, got, tt.want)
			}
		})
	}
	// node 为 nil 时原样返回 defaults。
	if got := ResolveNodePolicyFromMetadata(nil, base); got != base {
		t.Fatalf("ResolveNodePolicyFromMetadata(nil) = %+v, want the defaults %+v", got, base)
	}
}

func TestResolveLimitsTakesTheTighterMethodCap(t *testing.T) {
	node := policyOf(true, 25, 512<<10, 5*time.Millisecond)
	kept := limits{maxSize: 25, maxBytes: 512 << 10, maxWait: 5 * time.Millisecond}
	tests := []struct {
		name   string
		method MethodPolicy
		want   limits
	}{
		{"zero method policy keeps the node limits", MethodPolicy{}, kept},
		{"tighter method caps win", MethodPolicy{MaxSize: 4, MaxBytes: 1024, MaxWait: time.Millisecond}, limits{4, 1024, time.Millisecond}},
		{"looser method caps are ignored", MethodPolicy{MaxSize: 100, MaxBytes: 1 << 20, MaxWait: time.Second}, kept},
		{"equal caps", MethodPolicy{MaxSize: 25}, kept},
	}
	for _, tt := range tests {
		if got := resolveLimits(node, tt.method); got != tt.want {
			t.Errorf("%s: resolveLimits = %+v, want %+v", tt.name, got, tt.want)
		}
	}
	// 节点策略的数值字段留空时不会被方法策略「补」成正值：仍然等效关闭攒包。
	if got := resolveLimits(NodePolicy{SupportsBatch: true}, MethodPolicy{MaxSize: 10}); got.maxSize != 0 {
		t.Errorf("resolveLimits with an empty node policy = %+v, want maxSize to stay 0", got)
	}
}

func TestFlushReasonString(t *testing.T) {
	tests := []struct {
		reason FlushReason
		want   string
	}{
		{FlushBySize, "size"}, {FlushByBytes, "bytes"}, {FlushByTimer, "timer"}, {FlushReason(9), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.reason.String(); got != tt.want {
			t.Errorf("FlushReason(%d).String() = %q, want %q", tt.reason, got, tt.want)
		}
	}
}

func TestTargetHashSeparatesTargetsAndIgnoresMapOrder(t *testing.T) {
	base := http.Header{"Authorization": {"Bearer tok"}, "X-Tenant": {"a", "b"}}
	want := targetHash("http://node/rpc", base)
	reordered := http.Header{"X-Tenant": {"a", "b"}, "Authorization": {"Bearer tok"}}
	if got := targetHash("http://node/rpc", reordered); got != want {
		t.Fatal("the same URL and headers in another map order must hash the same")
	}
	if targetHash("http://node/rpc", nil) != targetHash("http://node/rpc", http.Header{}) {
		t.Fatal("a nil header and an empty header must hash the same")
	}
	different := []struct {
		name   string
		url    string
		header http.Header
	}{
		{"path", "http://node/other", base},
		{"query", "http://node/rpc?v=2", base},
		{"userinfo", "http://alice:pw@node/rpc", base},
		{"header value", "http://node/rpc", http.Header{"Authorization": {"Bearer other"}, "X-Tenant": {"a", "b"}}},
		{"header key case", "http://node/rpc", http.Header{"authorization": {"Bearer tok"}, "X-Tenant": {"a", "b"}}},
		{"extra header", "http://node/rpc", http.Header{"Authorization": {"Bearer tok"}, "X-Tenant": {"a", "b"}, "X-Extra": {"1"}}},
		{"missing header", "http://node/rpc", http.Header{"X-Tenant": {"a", "b"}}},
		{"value order", "http://node/rpc", http.Header{"Authorization": {"Bearer tok"}, "X-Tenant": {"b", "a"}}},
		{"extra value", "http://node/rpc", http.Header{"Authorization": {"Bearer tok"}, "X-Tenant": {"a", "b", "c"}}},
	}
	for _, tt := range different {
		if got := targetHash(tt.url, tt.header); got == want {
			t.Errorf("%s: a different target hashed the same as the base", tt.name)
		}
	}
	// 键值边界不串味：{A:[x], B:[y]} 与 {A:[x,"B"], "y":[]} 是不同的头。
	first := targetHash("", http.Header{"A": {"x"}, "B": {"y"}})
	if second := targetHash("", http.Header{"A": {"x", "B"}, "y": {}}); second == first {
		t.Error("values and keys must be framed so that different header sets never collide")
	}
}

func TestBucketKeyKeepsNoPlaintextCredentials(t *testing.T) {
	transport, err := New(&recorder{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	req := newRequest(testNode(t, "alice"), 1, "eth_blockNumber", "[]")
	req.URL = "http://alice:s3cr3t@node.example/rpc"
	req.Header.Set("Authorization", "Bearer top-secret")
	p, ok := transport.plan(req)
	if !ok {
		t.Fatal("the request must join a bucket")
	}
	keyText := fmt.Sprintf("%v %v %v %x", p.key.nodeID, p.key.version, p.key.lane, p.key.target)
	if strings.Contains(keyText, "s3cr3t") || strings.Contains(keyText, "top-secret") {
		t.Fatalf("the bucket key leaks credentials: %s", keyText)
	}
	if _, err := transport.Send(t.Context(), req); err != nil {
		t.Fatalf("Send: %v", err)
	}
	// Send 同步刷出了这一批；空分桶的回收在发送协程里、交付结果之后才落地，要等它完成。分桶表的生命周期里只保存摘要。
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestNewRejectsNilTransport(t *testing.T) {
	transport, err := New(nil)
	if !errors.Is(err, ErrNilTransport) || transport != nil {
		t.Fatalf("New(nil) = (%v, %v), want (nil, ErrNilTransport)", transport, err)
	}
	// nil 选项被忽略。
	if _, err := New(&recorder{}, nil, WithMaxSize(2)); err != nil {
		t.Fatalf("New with a nil option: %v", err)
	}
}

func TestNewAppliesOptionsAndIgnoresNonPositiveValues(t *testing.T) {
	tests := []struct {
		name   string
		opts   []Option
		want   NodePolicy
		direct []string
		prefix []string
	}{
		{"defaults", nil, DefaultNodePolicy(), nil, nil},
		{"non-positive values keep the defaults",
			[]Option{WithMaxSize(0), WithMaxBytes(-1), WithMaxWait(0)}, DefaultNodePolicy(), nil, nil},
		{"positive values apply",
			[]Option{WithMaxSize(7), WithMaxBytes(4096), WithMaxWait(time.Millisecond)},
			policyOf(true, 7, 4096, time.Millisecond), nil, nil},
		{"the last option wins",
			[]Option{WithMaxSize(7), WithMaxSize(3)}, policyOf(true, 3, 512<<10, 3*time.Millisecond), nil, nil},
		{"WithDefaults fills non-positive numbers",
			[]Option{WithDefaults(NodePolicy{MaxSize: 9})}, policyOf(false, 9, 512<<10, 3*time.Millisecond), nil, nil},
		{"WithDefaults replaces earlier scalar options",
			[]Option{WithMaxSize(7), WithDefaults(policyOf(true, 0, 2048, 0)), WithMaxSize(5)},
			policyOf(true, 5, 2048, 3*time.Millisecond), nil, nil},
		{"bypass lists append and skip empty strings",
			[]Option{WithBypassMethods("a", ""), WithBypassMethods("b"), WithBypassMethodPrefixes("debug_", ""),
				WithBypassMethodPrefixes("trace_")},
			DefaultNodePolicy(), []string{"a", "b"}, []string{"debug_", "trace_"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transport, err := New(&recorder{}, tt.opts...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if transport.defaults != tt.want {
				t.Errorf("defaults = %+v, want %+v", transport.defaults, tt.want)
			}
			for _, method := range tt.direct {
				if !transport.bypassed(method) {
					t.Errorf("method %q must be bypassed", method)
				}
			}
			if transport.bypassed("") || transport.bypassed("zzz") {
				t.Error("empty and unlisted methods must not be bypassed")
			}
			if !slices.Equal(transport.bypassPrefixes, tt.prefix) {
				t.Errorf("bypass prefixes = %q, want %q", transport.bypassPrefixes, tt.prefix)
			}
		})
	}
}
