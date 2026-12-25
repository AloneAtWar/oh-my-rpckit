package kratos

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/registry"
	kselector "github.com/go-kratos/kratos/v3/selector"
	"github.com/go-kratos/kratos/v3/selector/node/direct"
	"github.com/go-kratos/kratos/v3/selector/node/ewma"
	"github.com/go-kratos/kratos/v3/selector/p2c"
	"github.com/go-kratos/kratos/v3/selector/random"
	"github.com/go-kratos/kratos/v3/selector/wrr"
)

// errPlumber 是与节点可用性无关的哨兵错误，模拟 Kratos Balancer 返回的任意错误。
var errPlumber = errors.New("plumber failed")

// errBalancer 固定返回预设的错误；err 为 nil 时返回 (nil, nil, nil)。
type errBalancer struct{ err error }

// Pick 返回预设结果。
func (b errBalancer) Pick(context.Context, []kselector.WeightedNode) (kselector.WeightedNode, kselector.DoneFunc, error) {
	return nil, nil, b.err
}

// nilWeightedBuilder 的 Build 返回 nil，模拟不守约定的自定义 WeightedNodeBuilder。
type nilWeightedBuilder struct{}

// Build 返回 nil。
func (nilWeightedBuilder) Build(kselector.Node) kselector.WeightedNode { return nil }

// nilDoneWeightedNode 的 Pick 返回 nil 回调；Raw 返回构造时传入的节点。
type nilDoneWeightedNode struct {
	kselector.WeightedNode
	raw kselector.Node
}

// Pick 返回 nil。
func (nilDoneWeightedNode) Pick() kselector.DoneFunc { return nil }

// Raw 返回构造时传入的节点。
func (n nilDoneWeightedNode) Raw() kselector.Node { return n.raw }

// nilDoneBuilder 的 Build 返回 Pick 为 nil 的节点。
type nilDoneBuilder struct{}

// Build 返回 Pick 为 nil 的节点。
func (nilDoneBuilder) Build(n kselector.Node) kselector.WeightedNode {
	return nilDoneWeightedNode{raw: n}
}

// foreignRawWeightedNode 的 Raw() 返回另一个节点，模拟不遵守 Raw() 约定的自定义 Builder。
type foreignRawWeightedNode struct {
	kselector.WeightedNode
}

// Raw 返回一个与 Build 入参无关的节点。
func (n foreignRawWeightedNode) Raw() kselector.Node {
	return kselector.NewNode("https", "https://foreign.example.com/rpc", nil)
}

// foreignRawBuilder 产出 Raw() 不返回原节点的 WeightedNode。
type foreignRawBuilder struct{}

// Build 包装 direct 节点，但 Raw() 指向别处。
func (foreignRawBuilder) Build(n kselector.Node) kselector.WeightedNode {
	return foreignRawWeightedNode{WeightedNode: (&direct.Builder{}).Build(n)}
}

// kratosBuiltins 返回 Kratos 内置的三种 Builder，供表驱动测试逐个适配。
func kratosBuiltins() []struct {
	name    string
	builder kselector.Builder
} {
	return []struct {
		name    string
		builder kselector.Builder
	}{
		{"wrr", wrr.NewBuilder()},
		{"p2c", p2c.NewBuilder()},
		{"random", random.NewBuilder()},
	}
}

// selectIDs 经 sel 连续选点 times 次并逐次调用 done，返回命中的节点 ID；每次命中都必须是
// 带真实拨号地址的原始节点，不能是适配器的内部包装。
func selectIDs(t *testing.T, sel selector.Selector, times int, opts ...selector.SelectOption) []string {
	t.Helper()
	ids := make([]string, 0, times)
	for range times {
		node, done, err := sel.Select(context.Background(), opts...)
		if err != nil {
			t.Fatalf("Select: %v", err)
		}
		if node.Address() != "https://"+node.ID()+".example.com/rpc" {
			t.Fatalf("Select returned a node without its real address: id=%q address=%q", node.ID(), node.Address())
		}
		ids = append(ids, node.ID())
		done(context.Background(), selector.DoneInfo{})
	}
	return ids
}

// TestFromKratosBuilderAdaptsBuiltins 验证三种内置 Builder 都能经 FromKratosBuilder 接入
// DefaultSelector，每个节点都会被选中，且返回的是带真实拨号地址的原始节点。
func TestFromKratosBuilderAdaptsBuiltins(t *testing.T) {
	for _, tc := range kratosBuiltins() {
		t.Run(tc.name, func(t *testing.T) {
			sel := newKratosSelector(tc.builder)
			sel.Apply(mustNodes(t, "a", "b", "c"))
			seen := map[string]int{}
			for _, id := range selectIDs(t, sel, 60) {
				seen[id]++
			}
			for _, id := range []string{"a", "b", "c"} {
				if seen[id] == 0 {
					t.Errorf("node %q was never picked in 60 rounds: %v", id, seen)
				}
			}
		})
	}
}

// TestFromKratosBuilderWRRRoundsRobinInOrder 验证 wrr 经适配后仍按平滑加权轮询的顺序选点。
func TestFromKratosBuilderWRRRoundsRobinInOrder(t *testing.T) {
	sel := newKratosSelector(wrr.NewBuilder())
	sel.Apply(mustNodes(t, "a", "b", "c"))
	want := []string{"a", "b", "c", "a", "b", "c"}
	if got := selectIDs(t, sel, len(want)); !slices.Equal(got, want) {
		t.Fatalf("wrr picked %v, want %v", got, want)
	}
}

// TestFromKratosBuilderHonoursInstanceWeight 验证实例的 weight 元数据经 NewNodeFromInstance
// 进入 wrr：权重 300 的节点在每轮 4 次里被选中 3 次。
func TestFromKratosBuilderHonoursInstanceWeight(t *testing.T) {
	heavy, err := NewNodeFromInstance("", "https://heavy:8545", &registry.ServiceInstance{
		ID: "heavy", Metadata: map[string]string{"weight": "300"},
	})
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	light, err := NewNodeFromInstance("", "https://light:8545", &registry.ServiceInstance{ID: "light"})
	if err != nil {
		t.Fatalf("NewNodeFromInstance: %v", err)
	}
	sel := newKratosSelector(wrr.NewBuilder())
	sel.Apply([]selector.Node{heavy, light})
	want := []string{"heavy", "heavy", "light", "heavy"}
	ids := make([]string, 0, 2*len(want))
	for range 2 {
		for range want {
			node, done, err := sel.Select(context.Background())
			if err != nil {
				t.Fatalf("Select: %v", err)
			}
			ids = append(ids, node.ID())
			done(context.Background(), selector.DoneInfo{})
		}
	}
	if !slices.Equal(ids, append(slices.Clone(want), want...)) {
		t.Fatalf("wrr picked %v, want %v", ids, want)
	}
}

// TestFromKratosBuilderBuildsIndependentBalancers 验证每次 Build 产出的均衡器互不共享轮询状态。
func TestFromKratosBuilderBuildsIndependentBalancers(t *testing.T) {
	builder := FromKratosBuilder(wrr.NewBuilder())
	first := selector.NewDefaultSelector(builder.Build())
	second := selector.NewDefaultSelector(builder.Build())
	first.Apply(mustNodes(t, "a", "b", "c"))
	second.Apply(mustNodes(t, "a", "b", "c"))
	if got := selectIDs(t, first, 2); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("first balancer picked %v, want [a b]", got)
	}
	if got := selectIDs(t, second, 1); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("second balancer picked %v, want [a]: it must start from its own state", got)
	}
}

// TestFromKratosBuilderUnwrapsDefaultSelector 验证 Build 返回 *kselector.Default 的自定义 Builder
// 被解包成增量 diff 路径，而不是整体转发。
func TestFromKratosBuilderUnwrapsDefaultSelector(t *testing.T) {
	custom := selectorBuilderFunc(func() kselector.Selector {
		return &kselector.Default{NodeBuilder: &ewma.Builder{}, Balancer: (&p2c.Builder{}).Build()}
	})
	bal := FromKratosBuilder(custom).Build()
	if _, ok := bal.(*kratosBalancer); !ok {
		t.Fatalf("a *kselector.Default must be unwrapped, got %T", bal)
	}
	sel := selector.NewDefaultSelector(bal)
	sel.Apply(mustNodes(t, "a", "b"))
	selectIDs(t, sel, 5)
}

// TestAdapterNeverImplementsReporter 守住适配器的边界：两个构造器产出的 Balancer 都不实现
// selector.Reporter，但都实现 selector.Rebalancer；DefaultSelector 对它们的 Report 调用是空操作。
func TestAdapterNeverImplementsReporter(t *testing.T) {
	customDefault := selectorBuilderFunc(func() kselector.Selector {
		return &kselector.Default{NodeBuilder: &ewma.Builder{}, Balancer: (&p2c.Builder{}).Build()}
	})
	customSelector := selectorBuilderFunc(func() kselector.Selector { return &stubSelector{} })
	balancers := []struct {
		name string
		bal  selector.Balancer
	}{
		{"FromKratosBalancer", FromKratosBalancer((&wrr.Builder{}).Build(), &direct.Builder{})},
		{"FromKratosBalancer without balancer", FromKratosBalancer(nil, nil)},
		{"FromKratosBuilder(nil)", FromKratosBuilder(nil).Build()},
		{"FromKratosBuilder custom *kselector.Default", FromKratosBuilder(customDefault).Build()},
		{"FromKratosBuilder custom selector", FromKratosBuilder(customSelector).Build()},
	}
	for _, tc := range kratosBuiltins() {
		balancers = append(balancers, struct {
			name string
			bal  selector.Balancer
		}{"FromKratosBuilder " + tc.name, FromKratosBuilder(tc.builder).Build()})
	}
	for _, tc := range balancers {
		if _, ok := tc.bal.(selector.Reporter); ok {
			t.Errorf("%s: the adapted balancer must not implement selector.Reporter", tc.name)
		}
		if _, ok := tc.bal.(selector.Rebalancer); !ok {
			t.Errorf("%s: the adapted balancer must implement selector.Rebalancer", tc.name)
		}
		selector.NewDefaultSelector(tc.bal).Report(context.Background(), "a", "op", selector.DoneInfo{})
	}
}

// TestFromKratosBalancerDefaultsToDirectBuilder 验证 nb 为 nil 时使用 Kratos 的 direct.Builder。
func TestFromKratosBalancerDefaultsToDirectBuilder(t *testing.T) {
	bal := asStateful(t, FromKratosBalancer((&wrr.Builder{}).Build(), nil))
	bal.Apply(mustNodes(t, "a"))
	if _, ok := cachedWeighted(t, bal, "a").(*direct.Node); !ok {
		t.Fatalf("WeightedNode is %T, want *direct.Node", cachedWeighted(t, bal, "a"))
	}
	if got := cachedWeighted(t, bal, "a").Weight(); got != 100 {
		t.Errorf("direct node weight = %v, want the default 100", got)
	}
}

// TestFromKratosBalancerNilBalancerDoesNotPanic 验证 b 为 nil 时 Pick 返回明确错误，Apply 不 panic。
func TestFromKratosBalancerNilBalancerDoesNotPanic(t *testing.T) {
	nodes := mustNodes(t, "a", "b")
	balancers := []struct {
		name string
		bal  statefulBalancer
	}{
		{"FromKratosBalancer(nil, nil)", asStateful(t, FromKratosBalancer(nil, nil))},
		{"FromKratosBuilder(nil).Build()", asStateful(t, FromKratosBuilder(nil).Build())},
		{"DefaultBuilder without balancer", asStateful(t, FromKratosBuilder(&kselector.DefaultBuilder{Node: &direct.Builder{}}).Build())},
	}
	for _, tc := range balancers {
		tc.bal.Apply(nodes)
		_, _, err := tc.bal.Pick(context.Background(), selector.PickRequest{}, nodes)
		if !errors.Is(err, errNilKratosBalancer) {
			t.Errorf("%s: Pick error = %v, want errNilKratosBalancer", tc.name, err)
		}
	}
}

// TestKratosBalancerReusesUnchangedWeightedNodes 验证 Apply 增量 diff：指纹未变的节点复用既有
// WeightedNode，新增的才构建，下线的被丢弃，仅顺序变化不触发重建。
func TestKratosBalancerReusesUnchangedWeightedNodes(t *testing.T) {
	tag := &taggingBuilder{inner: &direct.Builder{}}
	bal := asStateful(t, FromKratosBalancer((&wrr.Builder{}).Build(), tag))
	a, b, c := mustNode(t, "a"), mustNode(t, "b"), mustNode(t, "c")

	bal.Apply([]selector.Node{a, b})
	assertSeqs(t, bal, map[string]int{"a": 1, "b": 2})

	bal.Apply([]selector.Node{a, b, c})
	assertSeqs(t, bal, map[string]int{"a": 1, "b": 2, "c": 3})

	bal.Apply([]selector.Node{c, b, a})
	assertSeqs(t, bal, map[string]int{"a": 1, "b": 2, "c": 3})

	upgraded := mustNode(t, "a", selector.WithVersion("v2"))
	bal.Apply([]selector.Node{upgraded, b, c})
	assertSeqs(t, bal, map[string]int{"a": 4, "b": 2, "c": 3})

	bal.Apply([]selector.Node{upgraded, c, nil})
	assertSeqs(t, bal, map[string]int{"a": 4, "c": 3})

	tag.assertBuildCounts(t, map[string]int{"a": 2, "b": 1, "c": 1})
}

// TestKratosBalancerRebuildsWhenFingerprintChanges 验证七个维度任一变化都会重建该节点，
// 完全相同的节点则被复用。
func TestKratosBalancerRebuildsWhenFingerprintChanges(t *testing.T) {
	const address = "https://a.example.com/rpc"
	serviceName := selector.WithServiceName("helloworld")
	version := selector.WithVersion("v1")
	weight := selector.WithInitialWeight(10)
	region := selector.WithMetadata(map[string]string{"region": "cn"})
	base := []selector.NodeOption{serviceName, version, weight, region}
	changes := []struct {
		name    string
		scheme  string
		address string
		opts    []selector.NodeOption
	}{
		{"identical", "https", address, base},
		{"scheme", "http", address, base},
		{"address", "https", "https://elsewhere.example.com/rpc", base},
		{"service name", "https", address, []selector.NodeOption{selector.WithServiceName("other"), version, weight, region}},
		{"initial weight", "https", address, []selector.NodeOption{serviceName, version, selector.WithInitialWeight(11), region}},
		{"initial weight cleared", "https", address, []selector.NodeOption{serviceName, version, region}},
		{"version", "https", address, []selector.NodeOption{serviceName, selector.WithVersion("v2"), weight, region}},
		{"metadata value", "https", address, []selector.NodeOption{serviceName, version, weight, selector.WithMetadata(map[string]string{"region": "us"})}},
		{"metadata key", "https", address, []selector.NodeOption{serviceName, version, weight, selector.WithMetadata(map[string]string{"zone": "cn"})}},
		{"metadata cleared", "https", address, []selector.NodeOption{serviceName, version, weight}},
	}
	for _, tc := range changes {
		t.Run(tc.name, func(t *testing.T) {
			tag := &taggingBuilder{inner: &direct.Builder{}}
			bal := asStateful(t, FromKratosBalancer((&wrr.Builder{}).Build(), tag))
			bal.Apply([]selector.Node{mustNodeAt(t, "a", "https", address, base...)})
			assertSeqs(t, bal, map[string]int{"a": 1})

			bal.Apply([]selector.Node{mustNodeAt(t, "a", tc.scheme, tc.address, tc.opts...)})
			want := 2
			if tc.name == "identical" {
				want = 1
			}
			assertSeqs(t, bal, map[string]int{"a": want})
		})
	}
}

// TestSameNodeHandlesOptionalFields 验证指纹比较对可选字段的处理：权重以 nil 与取值同时比较，
// 缺失的 Metadata 与空 Metadata 视为相同。
func TestSameNodeHandlesOptionalFields(t *testing.T) {
	plain := mustNode(t, "a")
	weighted := mustNode(t, "a", selector.WithInitialWeight(10))
	if sameNode(plain, weighted) || sameNode(weighted, plain) {
		t.Error("nil and non-nil initial weights must differ")
	}
	if !sameNode(weighted, mustNode(t, "a", selector.WithInitialWeight(10))) {
		t.Error("equal initial weights must match")
	}
	empty := mustNode(t, "a", selector.WithMetadata(map[string]string{}))
	if !sameNode(plain, empty) {
		t.Error("missing metadata and empty metadata must match")
	}
	if sameNode(plain, mustNode(t, "a", selector.WithMetadata(map[string]string{"k": "v"}))) {
		t.Error("different metadata must differ")
	}
}

// TestKratosBalancerKeepsEWMAStateAcrossApply 用 p2c + ewma 证明增量 diff 保住了统计状态：
// 被罚到权重 0 的节点在扩容后权重仍是 0，而不是重建后的初始值 100。
func TestKratosBalancerKeepsEWMAStateAcrossApply(t *testing.T) {
	bal := asStateful(t, FromKratosBuilder(p2c.NewBuilder()).Build())
	a, b, c := mustNode(t, "a"), mustNode(t, "b"), mustNode(t, "c")
	bal.Apply([]selector.Node{a, b})
	penalize(t, bal, a, 3)
	if got := cachedWeighted(t, bal, "a").Weight(); got != 0 {
		t.Fatalf("penalized node weight = %v, want 0", got)
	}

	bal.Apply([]selector.Node{a, b, c})
	if got := cachedWeighted(t, bal, "a").Weight(); got != 0 {
		t.Errorf("node %q lost its ewma state on Apply: weight = %v, want 0", "a", got)
	}
	if got := cachedWeighted(t, bal, "c").Weight(); got != 100 {
		t.Errorf("new node weight = %v, want the initial 100", got)
	}
}

// TestKratosBalancerKeysWRRByNodeID 验证同一 URL 的两个逻辑节点在 wrr 里各自独立计权，
// 且 Pick 返回的节点带着真实拨号地址。
func TestKratosBalancerKeysWRRByNodeID(t *testing.T) {
	const address = "https://rpc.example.com/v1?key=SECRET"
	n1 := mustNodeAt(t, "n1", "https", address)
	n2 := mustNodeAt(t, "n2", "https", address)
	bal := asStateful(t, FromKratosBuilder(wrr.NewBuilder()).Build())
	bal.Apply([]selector.Node{n1, n2})
	for _, id := range []string{"n1", "n2"} {
		if got := cachedWeighted(t, bal, id).Address(); got != id {
			t.Errorf("Kratos side Address() = %q, want the node ID %q", got, id)
		}
	}
	want := []string{"n1", "n2", "n1", "n2"}
	for i, wantID := range want {
		node, done, err := bal.Pick(context.Background(), selector.PickRequest{}, []selector.Node{n1, n2})
		if err != nil {
			t.Fatalf("pick %d: %v", i, err)
		}
		if node.ID() != wantID {
			t.Fatalf("pick %d = %q, want %q", i, node.ID(), wantID)
		}
		if node.Address() != address {
			t.Fatalf("pick %d leaked the internal wrapper: Address() = %q, want the real URL", i, node.Address())
		}
		done(context.Background(), selector.DoneInfo{})
	}
}

// TestKratosBalancerSingleCandidateBypassesKratosPick 验证候选只有一个时不经过 Kratos
// Balancer.Pick，多候选时才委托，且 Kratos 侧看到的候选顺序与 Address() 映射正确。
func TestKratosBalancerSingleCandidateBypassesKratosPick(t *testing.T) {
	spy := &spyBalancer{}
	bal := asStateful(t, FromKratosBalancer(spy, &taggingBuilder{inner: &direct.Builder{}}))
	a, b, c := mustNode(t, "a"), mustNode(t, "b"), mustNode(t, "c")
	bal.Apply([]selector.Node{a, b, c})

	node, done, err := bal.Pick(context.Background(), selector.PickRequest{PinNodeID: "b"}, []selector.Node{b})
	if err != nil || node != b || done == nil {
		t.Fatalf("single-candidate Pick = (%v, %v, %v), want node b with a done callback", node, done, err)
	}
	done(context.Background(), selector.DoneInfo{})
	if got := spy.pickedAddresses(); len(got) != 0 {
		t.Fatalf("a single candidate must bypass Kratos Balancer.Pick, which was called with %v", got)
	}

	pickAndDone(t, bal, []selector.Node{c, a})
	want := [][]string{{"c", "a"}}
	if got := spy.pickedAddresses(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Kratos Balancer.Pick candidates = %v, want %v", got, want)
	}
}

// TestKratosBalancerPinDoesNotDisturbWRRRotation 验证轮询过程中穿插软 Pin 不会打乱 wrr 的
// 平滑权重：常规选点的顺序与没有 Pin 时完全一致。
func TestKratosBalancerPinDoesNotDisturbWRRRotation(t *testing.T) {
	sel := newKratosSelector(wrr.NewBuilder())
	sel.Apply([]selector.Node{
		mustNode(t, "a", selector.WithInitialWeight(300)),
		mustNode(t, "b"),
		mustNode(t, "c"),
	})
	want := []string{"a", "b", "a", "c", "a"}
	got := make([]string, 0, 2*len(want))
	for range 2 {
		for range want {
			got = append(got, selectIDs(t, sel, 1)...)
			for _, pinnedID := range []string{"a", "b", "c"} {
				if pick := selectIDs(t, sel, 1, selector.WithPin(pinnedID)); !slices.Equal(pick, []string{pinnedID}) {
					t.Fatalf("pin %q picked %v", pinnedID, pick)
				}
			}
		}
	}
	if !slices.Equal(got, append(slices.Clone(want), want...)) {
		t.Fatalf("pins disturbed the wrr rotation: got %v, want %v", got, append(slices.Clone(want), want...))
	}
}

// TestKratosBalancerPickErrors 验证 Pick 的各类失败路径都不 panic，错误可被调用方识别。
func TestKratosBalancerPickErrors(t *testing.T) {
	nodes := mustNodes(t, "a", "b")
	tag := &taggingBuilder{inner: &direct.Builder{}}
	wantReason := func(reason selector.UnavailableReason) func(*testing.T, error) {
		return func(t *testing.T, err error) {
			t.Helper()
			var uerr *selector.UnavailableError
			if !errors.As(err, &uerr) || uerr.Reason != reason {
				t.Fatalf("error = %v, want *UnavailableError with reason %v", err, reason)
			}
		}
	}
	wantSentinel := func(target error) func(*testing.T, error) {
		return func(t *testing.T, err error) {
			t.Helper()
			if !errors.Is(err, target) {
				t.Fatalf("error = %v, want it to wrap %v", err, target)
			}
			if errors.Is(err, selector.ErrNoAvailable) {
				t.Fatalf("error = %v must not look like a no-available failure", err)
			}
		}
	}
	wantNoAvailable := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, selector.ErrNoAvailable) || !errors.Is(err, kselector.ErrNoAvailable) {
			t.Fatalf("error = %v, want it to wrap both ErrNoAvailable sentinels", err)
		}
	}
	cases := []struct {
		name  string
		bal   selector.Balancer
		nodes []selector.Node
		check func(*testing.T, error)
	}{
		{"empty candidates", FromKratosBalancer(&spyBalancer{}, tag), nil, wantReason(selector.ReasonEmptyPool)},
		{"nil candidate", FromKratosBalancer(&spyBalancer{}, tag), []selector.Node{nodes[0], nil}, wantSentinel(errNilCandidate)},
		{"kratos no available", FromKratosBalancer(errBalancer{kselector.ErrNoAvailable}, tag), nodes, wantNoAvailable},
		{"wrapped kratos no available", FromKratosBalancer(errBalancer{fmt.Errorf("pick: %w", kselector.ErrNoAvailable)}, tag), nodes, wantNoAvailable},
		{"other error passes through", FromKratosBalancer(errBalancer{errPlumber}, tag), nodes, wantSentinel(errPlumber)},
		{"nil weighted node from builder", FromKratosBalancer(&spyBalancer{}, nilWeightedBuilder{}), nodes, wantSentinel(errUnusableWeightedNode)},
		{"nil weighted node from balancer", FromKratosBalancer(errBalancer{}, tag), nodes, wantSentinel(errUnusableWeightedNode)},
		{"weighted node not backed by a selector.Node", FromKratosBalancer(&spyBalancer{}, foreignRawBuilder{}), nodes, wantSentinel(errUnusableWeightedNode)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node, done, err := tc.bal.Pick(context.Background(), selector.PickRequest{}, tc.nodes)
			if node != nil || done != nil {
				t.Fatalf("Pick = (%v, %v, %v), want no node and no callback on error", node, done, err)
			}
			tc.check(t, err)
		})
	}
}

// TestKratosBalancerWrapsNilKratosDone 验证 Kratos 侧回调为 nil 时，返回的 done 仍可安全调用。
func TestKratosBalancerWrapsNilKratosDone(t *testing.T) {
	for name, nodes := range map[string][]selector.Node{"single": mustNodes(t, "a"), "multiple": mustNodes(t, "a", "b")} {
		bal := asStateful(t, FromKratosBalancer(&spyBalancer{}, nilDoneBuilder{}))
		bal.Apply(nodes)
		_, done, err := bal.Pick(context.Background(), selector.PickRequest{}, nodes)
		if err != nil || done == nil {
			t.Fatalf("%s: Pick = (%v, %v), want a non-nil callback", name, done, err)
		}
		done(context.Background(), selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	}
}

// TestKratosBalancerPickWithoutApplyBuildsLazily 验证没调用过 Apply 就直接 Pick 也能工作：
// 节点按需构建并写回缓存，指纹相同的节点不会重复构建。
func TestKratosBalancerPickWithoutApplyBuildsLazily(t *testing.T) {
	tag := &taggingBuilder{inner: &direct.Builder{}}
	bal := FromKratosBalancer((&wrr.Builder{}).Build(), tag)
	for range 2 {
		pickAndDone(t, bal, mustNodes(t, "a", "b"))
	}
	assertSeqs(t, bal, map[string]int{"a": 1, "b": 2})
	tag.assertBuildCounts(t, map[string]int{"a": 1, "b": 1})
}

// pickAndDone 调用一次 bal.Pick 并立即以成功结论结束。
func pickAndDone(t *testing.T, bal selector.Balancer, nodes []selector.Node) selector.Node {
	t.Helper()
	node, done, err := bal.Pick(context.Background(), selector.PickRequest{}, nodes)
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	done(context.Background(), selector.DoneInfo{})
	return node
}

// TestKratosBalancerApplyDoesNotModifyInput 验证 Apply 不修改入参切片。
func TestKratosBalancerApplyDoesNotModifyInput(t *testing.T) {
	a, b := mustNode(t, "a"), mustNode(t, "b")
	nodes := []selector.Node{a, nil, b}
	asStateful(t, FromKratosBalancer(&spyBalancer{}, &direct.Builder{})).Apply(nodes)
	if len(nodes) != 3 || nodes[0] != a || nodes[1] != nil || nodes[2] != b {
		t.Fatalf("Apply modified its input: %v", nodes)
	}
}

// TestFromKratosBuilderCopiesOptions 验证构造器拷贝选项切片，并忽略 nil 选项。
func TestFromKratosBuilderCopiesOptions(t *testing.T) {
	alwaysPenalize := func(selector.Outcome) bool { return true }
	opts := []KratosAdapterOption{WithOutcomePenalty(alwaysPenalize)}
	builder := FromKratosBuilder(wrr.NewBuilder(), opts...)
	opts[0] = nil
	adapter, ok := builder.Build().(*kratosBalancer)
	if !ok {
		t.Fatalf("Build() = %T, want *kratosBalancer", builder.Build())
	}
	if got, want := reflect.ValueOf(adapter.penaltyFn).Pointer(), reflect.ValueOf(alwaysPenalize).Pointer(); got != want {
		t.Error("mutating the caller's option slice must not affect the built balancer")
	}
	FromKratosBuilder(wrr.NewBuilder(), nil).Build()
}

// TestFromKratosBuilderFallbackForwardsToCustomSelector 验证自定义 Kratos Selector 走兼容路径：
// Apply 原样转发，Pick 被约束在本次候选内，结果还原为原始节点，回调按 Outcome 转译。
func TestFromKratosBuilderFallbackForwardsToCustomSelector(t *testing.T) {
	stub := &stubSelector{}
	bal := asStateful(t, FromKratosBuilder(selectorBuilderFunc(func() kselector.Selector { return stub })).Build())
	if _, ok := bal.(*selectorAdapter); !ok {
		t.Fatalf("a custom selector must take the fallback path, got %T", bal)
	}
	a, b, c := mustNode(t, "a"), mustNode(t, "b"), mustNode(t, "c")
	bal.Apply([]selector.Node{a, nil, b, c})
	wantApplied := [][]string{{"a", "b", "c"}}
	if got := stub.appliedIDs(); !reflect.DeepEqual(got, wantApplied) {
		t.Fatalf("Apply forwarded %v, want %v", got, wantApplied)
	}

	req := selector.PickRequest{Exclude: []string{"a", "c"}}
	node, done, err := bal.Pick(context.Background(), req, []selector.Node{b})
	if err != nil || node != b {
		t.Fatalf("Pick = (%v, %v), want node b", node, err)
	}
	if want := [][]string{{"b"}}; !reflect.DeepEqual(stub.seenIDs(), want) {
		t.Fatalf("Select saw %v, want only the current candidates %v", stub.seenIDs(), want)
	}
	done(context.Background(), selector.DoneInfo{
		Outcome: selector.OutcomeNodeError,
		Err:     &rpcError{code: -32005, msg: "resource limit exceeded"},
	})
	info, ok := stub.lastDone()
	if !ok || !kerrors.IsServiceUnavailable(info.Err) {
		t.Fatalf("Kratos selector saw DoneInfo %+v, want a ServiceUnavailable error", info)
	}

	// 多候选时由 Kratos Selector 自行挑选：结果必须落在本次候选内，过滤器看到的也只有本次候选。
	node = pickAndDone(t, bal, []selector.Node{c, a})
	if node != c && node != a {
		t.Fatalf("Pick = %v, want one of the current candidates", node.ID())
	}
	if want := [][]string{{"b"}, {"a", "c"}}; !reflect.DeepEqual(stub.seenIDs(), want) {
		t.Fatalf("Select saw %v, want %v: only the current candidates, in the selector's own order", stub.seenIDs(), want)
	}
}

// TestFromKratosBuilderFallbackRejectsNodesOutsideCandidates 验证兼容路径不会放行候选之外的
// 节点：无视过滤器的 Kratos Selector 会得到错误，空候选根本不调用 Select。
func TestFromKratosBuilderFallbackRejectsNodesOutsideCandidates(t *testing.T) {
	stub := &stubSelector{}
	bal := asStateful(t, FromKratosBuilder(selectorBuilderFunc(func() kselector.Selector { return stub })).Build())
	a, b := mustNode(t, "a"), mustNode(t, "b")
	bal.Apply([]selector.Node{a, b})

	_, _, err := bal.Pick(context.Background(), selector.PickRequest{}, mustNodes(t, "ghost"))
	if !errors.Is(err, selector.ErrNoAvailable) || !errors.Is(err, kselector.ErrNoAvailable) {
		t.Fatalf("error = %v, want it to wrap both ErrNoAvailable sentinels", err)
	}

	stub.overrideWith(mustNode(t, "ghost"))
	if _, _, err := bal.Pick(context.Background(), selector.PickRequest{}, []selector.Node{a}); !errors.Is(err, errNodeOutsideCandidates) {
		t.Fatalf("error = %v, want errNodeOutsideCandidates for a node outside the candidates", err)
	}

	stub.overrideWith(kselector.NewNode("https", "https://ghost.example.com/rpc", nil))
	if _, _, err := bal.Pick(context.Background(), selector.PickRequest{}, []selector.Node{a}); !errors.Is(err, errNodeOutsideCandidates) {
		t.Fatalf("error = %v, want errNodeOutsideCandidates for a node that is not a selector.Node", err)
	}

	stub.overrideWith(nil)
	stub.failWith(errPlumber)
	if _, _, err := bal.Pick(context.Background(), selector.PickRequest{}, []selector.Node{a}); !errors.Is(err, errPlumber) {
		t.Fatalf("error = %v, want the Kratos error to pass through", err)
	}

	stub.failWith(nil)
	seen := len(stub.seenIDs())
	_, _, err = bal.Pick(context.Background(), selector.PickRequest{}, nil)
	var uerr *selector.UnavailableError
	if !errors.As(err, &uerr) || uerr.Reason != selector.ReasonEmptyPool {
		t.Fatalf("error = %v, want *UnavailableError with reason empty pool", err)
	}
	if got := len(stub.seenIDs()); got != seen {
		t.Fatalf("Select was called %d time(s) for empty candidates", got-seen)
	}
}

// TestFromKratosBuilderFallbackUnwrapsWeightedNodes 验证自定义 Selector 内部把节点包成
// WeightedNode 交给过滤器时，兼容路径仍能把 Pick 约束在本次候选内。
func TestFromKratosBuilderFallbackUnwrapsWeightedNodes(t *testing.T) {
	inner := &kselector.Default{NodeBuilder: &direct.Builder{}, Balancer: &random.Balancer{}}
	bal := asStateful(t, FromKratosBuilder(selectorBuilderFunc(func() kselector.Selector { return wrappingSelector{inner} })).Build())
	if _, ok := bal.(*selectorAdapter); !ok {
		t.Fatalf("a wrapped *kselector.Default is not *kselector.Default and must take the fallback path, got %T", bal)
	}
	a, b := mustNode(t, "a"), mustNode(t, "b")
	bal.Apply([]selector.Node{a, b})
	for range 10 {
		if node := pickAndDone(t, bal, []selector.Node{b}); node != b {
			t.Fatalf("Pick = %v, want node b", node.ID())
		}
	}
}

// TestKratosBalancerConcurrentApplyPickDone 在并发 Apply、常规选点、Pin 选点与 Done 下运行，
// 由 -race 检出数据竞争；结束后均衡器仍然可用。
func TestKratosBalancerConcurrentApplyPickDone(t *testing.T) {
	sel := newKratosSelector(p2c.NewBuilder())
	a, b, c := mustNode(t, "a"), mustNode(t, "b"), mustNode(t, "c")
	upgraded := mustNode(t, "a", selector.WithVersion("v2"))
	variants := [][]selector.Node{{a, b}, {a, b, c}, {a, c}, {upgraded, b, c}, nil}
	outcomes := []selector.Outcome{
		selector.OutcomeSuccess, selector.OutcomeNodeError,
		selector.OutcomeRateLimited, selector.OutcomeCanceled, selector.OutcomeAuto,
	}
	withoutC := selector.FilterFunc(func(node selector.Node) bool { return node.ID() != "c" })
	sel.Apply(variants[0])

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := range 400 {
			sel.Apply(variants[i%len(variants)])
		}
	}()
	for worker := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range 3000 {
				var opts []selector.SelectOption
				switch i % 4 {
				case 0:
					opts = append(opts, selector.WithPin("a"))
				case 1:
					opts = append(opts, selector.WithExclude("b"))
				case 2:
					opts = append(opts, selector.WithFilter(withoutC))
				}
				ctx := context.Background()
				_, done, err := sel.Select(ctx, opts...)
				if err != nil {
					if !errors.Is(err, selector.ErrNoAvailable) && !errors.Is(err, selector.ErrPinnedNodeUnavailable) {
						t.Errorf("Select: unexpected error: %v", err)
					}
					continue
				}
				done(ctx, selector.DoneInfo{Outcome: outcomes[(worker+i)%len(outcomes)], Err: context.Canceled})
			}
		}()
	}
	close(start)
	wg.Wait()

	sel.Apply([]selector.Node{a, b, c})
	selectIDs(t, sel, 20)
}
