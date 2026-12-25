package kratos

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/go-kratos/kratos/v3/registry"
)

// TestNewNodeFromInstancePassesThroughInstanceID 验证实例 ID 非空时直接作为 Node.ID()，
// 其余字段与 Kratos selector.NewNode 的取值一致。
func TestNewNodeFromInstancePassesThroughInstanceID(t *testing.T) {
	ins := &registry.ServiceInstance{
		ID:       "  inst-1  ",
		Name:     "helloworld",
		Version:  "v1.0.0",
		Metadata: map[string]string{"weight": "100", "region": "cn"},
	}
	node, err := NewNodeFromInstance("", "https://rpc.example.com:8545/v1", ins)
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	if got := node.ID(); got != "inst-1" {
		t.Errorf("ID() = %q, want %q", got, "inst-1")
	}
	if got := node.Scheme(); got != "https" {
		t.Errorf("Scheme() = %q, want the scheme parsed from the address", got)
	}
	if got := node.Address(); got != "https://rpc.example.com:8545/v1" {
		t.Errorf("Address() = %q, want the untouched endpoint", got)
	}
	if got := node.ServiceName(); got != "helloworld" {
		t.Errorf("ServiceName() = %q, want %q", got, "helloworld")
	}
	if got := node.Version(); got != "v1.0.0" {
		t.Errorf("Version() = %q, want %q", got, "v1.0.0")
	}
	if node.InitialWeight() == nil || *node.InitialWeight() != 100 {
		t.Errorf("InitialWeight() = %v, want 100", node.InitialWeight())
	}
	if got := node.Metadata()["region"]; got != "cn" {
		t.Errorf("Metadata()[\"region\"] = %q, want %q", got, "cn")
	}
}

// TestNewNodeFromInstanceDerivesIDWhenInstanceIDMissing 验证实例 ID 缺失时的兜底派生：
// URL 的 Host 加短哈希，拿不到 Host 时退回纯短哈希，派生结果不携带任何凭据。
func TestNewNodeFromInstanceDerivesIDWhenInstanceIDMissing(t *testing.T) {
	silenceDefaultLogger(t)
	//nolint:gosec // G101: 测试 fixture 凭据，非真实凭据，用来断言它不会泄露到 ID 与日志
	const endpoint = "https://alice:s3cret@rpc.example.com:8545/v1/abc?apikey=KEY123"
	hostHash := "rpc.example.com:8545#" + shortHash(endpoint)
	cases := []struct {
		name    string
		ins     *registry.ServiceInstance
		address string
		wantID  string
	}{
		{"nil instance", nil, endpoint, hostHash},
		{"empty id", &registry.ServiceInstance{Name: "svc"}, endpoint, hostHash},
		{"blank id", &registry.ServiceInstance{ID: "  \t", Name: "svc"}, endpoint, hostHash},
		{"path only", nil, "/v1/abc", shortHash("/v1/abc")},
		{"no scheme", nil, "127.0.0.1:8545", shortHash("127.0.0.1:8545")},
		{"wrapped address", nil, "  http://a:80  ", "a:80#" + shortHash("http://a:80")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node, err := NewNodeFromInstance("", tc.address, tc.ins)
			if err != nil {
				t.Fatalf("NewNodeFromInstance: %v", err)
			}
			if got := node.ID(); got != tc.wantID {
				t.Fatalf("ID() = %q, want %q", got, tc.wantID)
			}
			for _, leak := range []string{"s3cret", "alice", "/v1/abc", "KEY123", "apikey", "?"} {
				if strings.Contains(node.ID(), leak) {
					t.Errorf("ID() %q leaks %q from the endpoint", node.ID(), leak)
				}
			}
			if got := node.ServiceName(); got != instanceName(tc.ins) {
				t.Errorf("ServiceName() = %q, want %q", got, instanceName(tc.ins))
			}
		})
	}
}

// TestNewNodeFromInstanceDerivesIDFromEndpointOnly 验证兜底 ID 只取决于 endpoint：
// 同一 endpoint 得到同一个 ID，不同 endpoint 得到不同 ID。
func TestNewNodeFromInstanceDerivesIDFromEndpointOnly(t *testing.T) {
	silenceDefaultLogger(t)
	first, err := NewNodeFromInstance("", "https://a:8545/x", &registry.ServiceInstance{Name: "one"})
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	second, err := NewNodeFromInstance("", "https://a:8545/y", &registry.ServiceInstance{Name: "one"})
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	again, err := NewNodeFromInstance("", "https://a:8545/x", &registry.ServiceInstance{Name: "two"})
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	if first.ID() != again.ID() {
		t.Errorf("same endpoint derived different IDs: %q vs %q", first.ID(), again.ID())
	}
	if first.ID() == second.ID() {
		t.Errorf("different endpoints derived the same ID %q", first.ID())
	}
}

// TestNewNodeFromInstanceWarnsWithoutLeakingEndpoint 验证实例 ID 缺失时会记一条 Warn，
// 且日志只带 service 与派生后的 node_id，不含原始 endpoint 的任何片段。
func TestNewNodeFromInstanceWarnsWithoutLeakingEndpoint(t *testing.T) {
	capture := &logCapture{}
	previous := slog.Default()
	slog.SetDefault(capture.logger())
	t.Cleanup(func() { slog.SetDefault(previous) })

	//nolint:gosec // G101: 测试 fixture 凭据，非真实凭据，用来断言它不会泄露到 ID 与日志
	const endpoint = "https://alice:s3cret@rpc.example.com:8545/v1/abc?apikey=KEY123"
	for _, ins := range []*registry.ServiceInstance{{Name: "helloworld"}, nil} {
		if _, err := NewNodeFromInstance("", endpoint, ins); err != nil {
			t.Fatalf("NewNodeFromInstance: %v", err)
		}
	}
	logged := capture.String()
	for _, want := range []string{"level=WARN", "service=helloworld", "node_id=rpc.example.com:8545#"} {
		if !strings.Contains(logged, want) {
			t.Errorf("log is missing %q:\n%s", want, logged)
		}
	}
	for _, leak := range []string{endpoint, "s3cret", "alice", "/v1/abc", "KEY123", "apikey"} {
		if strings.Contains(logged, leak) {
			t.Errorf("log leaks %q from the endpoint:\n%s", leak, logged)
		}
	}
	if got := strings.Count(logged, "level=WARN"); got != 2 {
		t.Errorf("got %d Warn records, want 2 (one per conversion):\n%s", got, logged)
	}
}

// TestNewNodeFromInstanceStaysSilentWhenIDPresent 验证实例 ID 可用时不会记派生告警，
// 包括同一实例多个 endpoint 入选、追加短哈希后缀的情况。
func TestNewNodeFromInstanceStaysSilentWhenIDPresent(t *testing.T) {
	capture := &logCapture{}
	previous := slog.Default()
	slog.SetDefault(capture.logger())
	t.Cleanup(func() { slog.SetDefault(previous) })

	ins := &registry.ServiceInstance{ID: "inst-1"}
	if _, err := NewNodeFromInstance("", "https://a:8545", ins); err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	if _, err := buildNodeFromInstance(context.Background(), "", "https://a:8546", ins, true, capture.logger()); err != nil {
		t.Fatalf("buildNodeFromInstance: %v", err)
	}
	if logged := capture.String(); logged != "" {
		t.Errorf("nothing should be logged when the instance ID is present, got:\n%s", logged)
	}
}

// TestShortHashIsDeterministicTwelveHex 验证短哈希是 sha256 前 6 字节的 12 位小写 hex。
func TestShortHashIsDeterministicTwelveHex(t *testing.T) {
	pattern := regexp.MustCompile(`^[0-9a-f]{12}$`)
	for _, endpoint := range []string{"", "https://a:8545", "https://alice:s3cret@rpc.example.com:8545/v1?apikey=KEY123"} {
		first := shortHash(endpoint)
		if !pattern.MatchString(first) {
			t.Errorf("shortHash(%q) = %q, want 12 lowercase hex digits", endpoint, first)
		}
		if again := shortHash(endpoint); again != first {
			t.Errorf("shortHash(%q) is not deterministic: %q vs %q", endpoint, first, again)
		}
	}
	if shortHash("https://a:8545") == shortHash("https://a:8546") {
		t.Error("different endpoints must hash differently")
	}
}

// TestBuildNodeFromInstanceMultiEndpointSuffix 验证同一实例多个 endpoint 入选时，
// 实例 ID 之后追加短哈希后缀保持唯一。
func TestBuildNodeFromInstanceMultiEndpointSuffix(t *testing.T) {
	ins := &registry.ServiceInstance{ID: " inst-1 ", Name: "helloworld"}
	httpNode, err := buildNodeFromInstance(context.Background(), "", "http://a:8545", ins, true, nil)
	if err != nil {
		t.Fatalf("buildNodeFromInstance: %v", err)
	}
	httpsNode, err := buildNodeFromInstance(context.Background(), "", "https://a:8546", ins, true, nil)
	if err != nil {
		t.Fatalf("buildNodeFromInstance: %v", err)
	}
	if got, want := httpNode.ID(), "inst-1#"+shortHash("http://a:8545"); got != want {
		t.Errorf("http ID() = %q, want %q", got, want)
	}
	if got, want := httpsNode.ID(), "inst-1#"+shortHash("https://a:8546"); got != want {
		t.Errorf("https ID() = %q, want %q", got, want)
	}
	if httpNode.ID() == httpsNode.ID() {
		t.Error("endpoints of the same instance must derive distinct IDs")
	}
	if got := httpNode.Scheme(); got != "http" {
		t.Errorf("Scheme() = %q, want %q", got, "http")
	}
}

// TestNewNodeFromInstanceClonesMetadata 验证构造期克隆 Metadata，之后修改实例不影响节点。
func TestNewNodeFromInstanceClonesMetadata(t *testing.T) {
	ins := &registry.ServiceInstance{ID: "inst-1", Metadata: map[string]string{"region": "cn"}}
	node, err := NewNodeFromInstance("https", "https://a", ins)
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	ins.Metadata["region"] = "us"
	ins.Metadata["extra"] = "x"
	if got := node.Metadata()["region"]; got != "cn" {
		t.Errorf("Metadata()[\"region\"] = %q, want %q: the instance map must be cloned", got, "cn")
	}
	if got := len(node.Metadata()); got != 1 {
		t.Errorf("len(Metadata()) = %d, want 1", got)
	}

	bare, err := NewNodeFromInstance("https", "https://b", &registry.ServiceInstance{ID: "inst-2"})
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	if got := len(bare.Metadata()); got != 0 {
		t.Errorf("len(Metadata()) = %d, want 0 when the instance has no metadata", got)
	}
	nilIns, err := NewNodeFromInstance("https", "https://c", nil)
	if err != nil {
		t.Fatalf("NewNodeFromInstance(nil): %v", err)
	}
	if got := len(nilIns.Metadata()); got != 0 {
		t.Errorf("len(Metadata()) = %d, want 0 for a nil instance", got)
	}
}

// TestNewNodeFromInstanceParsesWeight 验证 weight 元数据与 Kratos selector.NewNode 的解析一致：
// 只有合法的十进制整数才会成为初始权重。
func TestNewNodeFromInstanceParsesWeight(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  *int64
	}{
		{"valid integer", "100", int64Pointer(100)},
		{"negative integer", "-5", int64Pointer(-5)},
		{"invalid text", "abc", nil},
		{"exponent notation", "1e3", nil},
		{"leading space", " 10", nil},
		{"empty value", "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ins := &registry.ServiceInstance{ID: "inst-1", Metadata: map[string]string{"weight": tc.value}}
			node, err := NewNodeFromInstance("https", "https://a", ins)
			if err != nil {
				t.Fatalf("NewNodeFromInstance: %v", err)
			}
			got := node.InitialWeight()
			switch {
			case tc.want == nil && got != nil:
				t.Fatalf("InitialWeight() = %v, want nil", *got)
			case tc.want != nil && (got == nil || *got != *tc.want):
				t.Fatalf("InitialWeight() = %v, want %d", got, *tc.want)
			}
		})
	}
	t.Run("weight unset", func(t *testing.T) {
		node, err := NewNodeFromInstance("https", "https://a", &registry.ServiceInstance{ID: "inst-1"})
		if err != nil {
			t.Fatalf("NewNodeFromInstance: %v", err)
		}
		if node.InitialWeight() != nil {
			t.Fatalf("InitialWeight() = %v, want nil", *node.InitialWeight())
		}
	})
}

// int64Pointer 返回 v 的指针，供表驱动测试表达可选权重。
func int64Pointer(v int64) *int64 { return &v }

// TestNewNodeFromInstanceRejectsEmptyAddress 验证空白地址报错而不是构造出无效节点。
func TestNewNodeFromInstanceRejectsEmptyAddress(t *testing.T) {
	for _, address := range []string{"", "   "} {
		node, err := NewNodeFromInstance("https", address, &registry.ServiceInstance{ID: "inst-1"})
		if err == nil {
			t.Fatalf("NewNodeFromInstance(%q) = %v, want an error", address, node)
		}
		if node != nil {
			t.Errorf("NewNodeFromInstance(%q) returned a node together with an error", address)
		}
		if !strings.Contains(err.Error(), "address is empty") {
			t.Errorf("error = %q, want it to mention the empty address", err)
		}
	}
}

// TestNewNodeFromInstanceBackfillsScheme 验证 scheme 为空时用地址解析出的 Scheme 回填，
// 显式传入的 scheme 优先。
func TestNewNodeFromInstanceBackfillsScheme(t *testing.T) {
	cases := []struct {
		name    string
		scheme  string
		address string
		want    string
	}{
		{"parsed from address", "", "https://a/b", "https"},
		{"lowercased by url.Parse", "", "HTTP://a/b", "http"},
		{"explicit scheme wins", "http", "https://a/b", "http"},
		{"no scheme in address", "", "127.0.0.1:8545", ""},
		{"explicit scheme without url", "ws", "127.0.0.1:8545", "ws"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node, err := NewNodeFromInstance(tc.scheme, tc.address, &registry.ServiceInstance{ID: "inst-1"})
			if err != nil {
				t.Fatalf("NewNodeFromInstance: %v", err)
			}
			if got := node.Scheme(); got != tc.want {
				t.Errorf("Scheme() = %q, want %q", got, tc.want)
			}
		})
	}
}
