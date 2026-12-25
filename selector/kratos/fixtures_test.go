package kratos

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/go-kratos/kratos/v3/registry"
	kselector "github.com/go-kratos/kratos/v3/selector"
)

// mustNodeAt 构造一个静态节点，失败时终止测试。
func mustNodeAt(t *testing.T, id, scheme, address string, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	node, err := selector.NewNode(id, scheme, address, opts...)
	if err != nil {
		t.Fatalf("NewNode(%q, %q, %q): %v", id, scheme, address, err)
	}
	return node
}

// mustNode 构造一个 https 静态节点：ID 为 id，拨号地址为 https://<id>.example.com/rpc。
func mustNode(t *testing.T, id string, opts ...selector.NodeOption) selector.Node {
	t.Helper()
	return mustNodeAt(t, id, "https", "https://"+id+".example.com/rpc", opts...)
}

// mustNodes 构造一组 https 静态节点，ID 依次为 ids。
func mustNodes(t *testing.T, ids ...string) []selector.Node {
	t.Helper()
	nodes := make([]selector.Node, 0, len(ids))
	for _, id := range ids {
		nodes = append(nodes, mustNode(t, id))
	}
	return nodes
}

// testInstance 构造一个服务实例。
func testInstance(id string, endpoints ...string) *registry.ServiceInstance {
	return &registry.ServiceInstance{ID: id, Name: "helloworld", Version: "v1.0.0", Endpoints: endpoints}
}

// nodeIDs 返回节点的 ID 列表。
func nodeIDs(nodes []selector.Node) []string {
	ids := make([]string, 0, len(nodes))
	for _, node := range nodes {
		ids = append(ids, node.ID())
	}
	return ids
}

// assertIDs 断言节点的 ID 序列等于 want。
func assertIDs(t *testing.T, nodes []selector.Node, want ...string) {
	t.Helper()
	if got := nodeIDs(nodes); !slices.Equal(got, want) {
		t.Fatalf("node IDs = %v, want %v", got, want)
	}
}

// logCapture 把日志写进缓冲区，供断言日志内容；它是并发安全的。
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write 实现 io.Writer。
func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

// String 返回到目前为止捕获的日志。
func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// logger 返回写入本缓冲区的日志器，Debug 及以上全部记录。
func (c *logCapture) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(c, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// rpcError 模拟链节点返回的 JSON-RPC 错误；它不是 Kratos 错误类型，ewma 自己认不出它。
type rpcError struct {
	code int
	msg  string
}

// Error 返回错误文本。
func (e *rpcError) Error() string {
	return fmt.Sprintf("json-rpc error %d: %s", e.code, e.msg)
}

// replyMD 实现 selector.ReplyMD，用来验证回复元数据的透传。
type replyMD map[string]string

// Get 返回键 key 对应的值。
func (m replyMD) Get(key string) string { return m[key] }

// selectorBuilderFunc 把函数适配成 Kratos Builder，模拟自定义的 Kratos Builder。
type selectorBuilderFunc func() kselector.Selector

// Build 调用 f 本身。
func (f selectorBuilderFunc) Build() kselector.Selector { return f() }

// wrappingSelector 把一个 Kratos Selector 包一层，使它不再是 *kselector.Default，
// 用来让适配器走自定义 Selector 的兼容路径。
type wrappingSelector struct {
	inner kselector.Selector
}

// Apply 转发给 inner。
func (s wrappingSelector) Apply(nodes []kselector.Node) { s.inner.Apply(nodes) }

// Select 转发给 inner。
func (s wrappingSelector) Select(ctx context.Context, opts ...kselector.SelectOption) (kselector.Node, kselector.DoneFunc, error) {
	return s.inner.Select(ctx, opts...)
}

// stubSelector 是自定义 Kratos Selector 的测试替身：记录 Apply 收到的节点与每次 Select 经过滤器
// 后剩下的候选，返回剩余候选的第一个。override 非 nil 时无视过滤器直接返回它；
// err 非 nil 时返回该错误。
type stubSelector struct {
	mu       sync.Mutex
	nodes    []kselector.Node
	applied  [][]kselector.Node
	seen     [][]kselector.Node
	dones    []kselector.DoneInfo
	override kselector.Node
	err      error
}

// Apply 记录 nodes 并保存为 Select 的候选池。
func (s *stubSelector) Apply(nodes []kselector.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes = slices.Clone(nodes)
	s.applied = append(s.applied, slices.Clone(nodes))
}

// Select 按入参过滤器收窄候选后返回第一个。
func (s *stubSelector) Select(ctx context.Context, opts ...kselector.SelectOption) (kselector.Node, kselector.DoneFunc, error) {
	var options kselector.SelectOptions
	for _, opt := range opts {
		opt(&options)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	candidates := slices.Clone(s.nodes)
	for _, filter := range options.NodeFilters {
		candidates = filter(ctx, candidates)
	}
	s.seen = append(s.seen, slices.Clone(candidates))
	switch {
	case s.err != nil:
		return nil, nil, s.err
	case s.override != nil:
		return s.override, s.recordDone, nil
	case len(candidates) == 0:
		return nil, nil, kselector.ErrNoAvailable
	}
	return candidates[0], s.recordDone, nil
}

// recordDone 记录回灌给 Kratos 的 DoneInfo。
func (s *stubSelector) recordDone(_ context.Context, info kselector.DoneInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dones = append(s.dones, info)
}

// appliedIDs 返回每次 Apply 收到的节点 ID。
func (s *stubSelector) appliedIDs() [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return nodeIDBatches(s.applied)
}

// seenIDs 返回每次 Select 经过滤器后剩下的节点 ID。
func (s *stubSelector) seenIDs() [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return nodeIDBatches(s.seen)
}

// lastDone 返回最近一次回灌的 DoneInfo；没有记录时返回 false。
func (s *stubSelector) lastDone() (kselector.DoneInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.dones) == 0 {
		return kselector.DoneInfo{}, false
	}
	return s.dones[len(s.dones)-1], true
}

// overrideWith 让 Select 无视过滤器直接返回 node。
func (s *stubSelector) overrideWith(node kselector.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.override = node
}

// failWith 让 Select 返回 err。
func (s *stubSelector) failWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// nodeIDBatches 把多批 Kratos 节点转换成多批 ID：selector.Node 直接取 ID()，
// WeightedNode 经 Raw() 回溯。
func nodeIDBatches(batches [][]kselector.Node) [][]string {
	ids := make([][]string, 0, len(batches))
	for _, batch := range batches {
		current := make([]string, 0, len(batch))
		for _, node := range batch {
			if id, ok := kratosNodeID(node); ok {
				current = append(current, id)
			}
		}
		ids = append(ids, current)
	}
	return ids
}

// taggingBuilder 统计 Kratos WeightedNodeBuilder 的构建次数，并给每个成品打上递增序号：
// 两个节点序号相同，就说明适配器复用了同一个 WeightedNode。它是并发安全的。
type taggingBuilder struct {
	mu    sync.Mutex
	seq   int
	built map[string]int
	inner kselector.WeightedNodeBuilder
}

// taggedWeightedNode 是带构建序号的 Kratos WeightedNode。
type taggedWeightedNode struct {
	kselector.WeightedNode
	seq int
}

// Build 计数并打上序号后交给 inner 构建。
func (b *taggingBuilder) Build(n kselector.Node) kselector.WeightedNode {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	if b.built == nil {
		b.built = make(map[string]int)
	}
	b.built[n.Address()]++
	return &taggedWeightedNode{WeightedNode: b.inner.Build(n), seq: b.seq}
}

// assertBuildCounts 断言每个 Kratos 侧 Address（即 Node.ID()）被构建的次数。
func (b *taggingBuilder) assertBuildCounts(t *testing.T, want map[string]int) {
	t.Helper()
	b.mu.Lock()
	got := maps.Clone(b.built)
	b.mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("WeightedNode build counts = %v, want %v", got, want)
	}
}

// assertSeqs 断言适配器当前为每个节点缓存的 WeightedNode 构建序号，缓存里只能有 want 列出的节点。
func assertSeqs(t *testing.T, bal selector.Balancer, want map[string]int) {
	t.Helper()
	adapter, ok := bal.(*kratosBalancer)
	if !ok {
		t.Fatalf("%T is not the Kratos balancer adapter", bal)
	}
	adapter.mu.RLock()
	got := make(map[string]int, len(adapter.entries))
	for id, entry := range adapter.entries {
		tagged, ok := entry.weighted.(*taggedWeightedNode)
		if !ok {
			adapter.mu.RUnlock()
			t.Fatalf("node %q is not backed by a tagged weighted node", id)
		}
		got[id] = tagged.seq
	}
	adapter.mu.RUnlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("cached WeightedNode sequence numbers = %v, want %v", got, want)
	}
}

// statefulBalancer 是同时实现 Balancer 与 Rebalancer 的适配器视图，供需要直接 Apply 的测试使用。
type statefulBalancer interface {
	selector.Balancer
	selector.Rebalancer
}

// asStateful 把构造器的产物转成可 Apply 的视图，顺便断言它实现了 selector.Rebalancer。
func asStateful(t *testing.T, bal selector.Balancer) statefulBalancer {
	t.Helper()
	stateful, ok := bal.(statefulBalancer)
	if !ok {
		t.Fatalf("%T does not implement selector.Rebalancer", bal)
	}
	return stateful
}

// newKratosSelector 用 Kratos Builder 适配出的 BalancerBuilder 构造 DefaultSelector，
// 走的是正式的组合路径：selector.DefaultBuilder.Balancer 接受 FromKratosBuilder 的返回值。
func newKratosSelector(builder kselector.Builder, opts ...selector.SelectOption) *selector.DefaultSelector {
	defaults := (&selector.DefaultBuilder{Balancer: FromKratosBuilder(builder), DefaultOptions: opts}).Build()
	return defaults.(*selector.DefaultSelector)
}

// silenceDefaultLogger 让依赖 slog.Default() 的调用不往 stderr 打日志，测试结束后恢复。
func silenceDefaultLogger(t *testing.T) {
	t.Helper()
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
}

// cachedWeighted 返回适配器为节点 id 缓存的 Kratos WeightedNode；未缓存时终止测试。
func cachedWeighted(t *testing.T, bal selector.Balancer, id string) kselector.WeightedNode {
	t.Helper()
	adapter, ok := bal.(*kratosBalancer)
	if !ok {
		t.Fatalf("%T is not the Kratos balancer adapter", bal)
	}
	adapter.mu.RLock()
	entry := adapter.entries[id]
	adapter.mu.RUnlock()
	if entry == nil {
		t.Fatalf("node %q is not cached", id)
	}
	return entry.weighted
}

// penalize 通过单候选 Pick 让适配器对 node 连续记 times 次节点错误，把它的 ewma 成功率压到 0。
func penalize(t *testing.T, bal selector.Balancer, node selector.Node, times int) {
	t.Helper()
	for range times {
		pinned := []selector.Node{node}
		_, done, err := bal.Pick(context.Background(), selector.PickRequest{PinNodeID: node.ID()}, pinned)
		if err != nil {
			t.Fatalf("Pick(%s): %v", node.ID(), err)
		}
		done(context.Background(), selector.DoneInfo{
			Outcome: selector.OutcomeNodeError,
			Err:     &rpcError{code: -32005, msg: "resource limit exceeded"},
		})
	}
}

// recordingBuilder 产出记录 DoneInfo 的 Kratos WeightedNode，用来观察适配器回灌给 Kratos 的内容。
type recordingBuilder struct {
	mu    sync.Mutex
	inner kselector.WeightedNodeBuilder
	infos []kselector.DoneInfo
}

// recordingWeightedNode 把 DoneInfo 交给构造它的 recordingBuilder。
type recordingWeightedNode struct {
	kselector.WeightedNode
	owner *recordingBuilder
}

// Build 交给 inner 构建后包一层记录。
func (b *recordingBuilder) Build(n kselector.Node) kselector.WeightedNode {
	return &recordingWeightedNode{WeightedNode: b.inner.Build(n), owner: b}
}

// Pick 返回记录 DoneInfo 的回调，计时与状态仍由 inner 的 WeightedNode 负责。
func (n *recordingWeightedNode) Pick() kselector.DoneFunc {
	inner := n.WeightedNode.Pick()
	return func(ctx context.Context, info kselector.DoneInfo) {
		n.owner.mu.Lock()
		n.owner.infos = append(n.owner.infos, info)
		n.owner.mu.Unlock()
		inner(ctx, info)
	}
}

// recorded 返回记录到的 DoneInfo 副本。
func (b *recordingBuilder) recorded() []kselector.DoneInfo {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.infos)
}

// spyBalancer 记录每次 Kratos Balancer.Pick 收到的候选，然后直接返回第一个候选。
// 适配器在单候选时绕过了 Kratos Balancer.Pick 的话，这里就不会有记录。
type spyBalancer struct {
	mu    sync.Mutex
	picks [][]kselector.WeightedNode
}

// Pick 记录入参并返回第一个候选。
func (s *spyBalancer) Pick(_ context.Context, nodes []kselector.WeightedNode) (kselector.WeightedNode, kselector.DoneFunc, error) {
	s.mu.Lock()
	s.picks = append(s.picks, slices.Clone(nodes))
	s.mu.Unlock()
	return nodes[0], nodes[0].Pick(), nil
}

// pickedAddresses 返回每次 Kratos Balancer.Pick 收到的候选在 Kratos 侧的 Address()。
func (s *spyBalancer) pickedAddresses() [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	batches := make([][]string, 0, len(s.picks))
	for _, pick := range s.picks {
		addresses := make([]string, 0, len(pick))
		for _, node := range pick {
			addresses = append(addresses, node.Address())
		}
		batches = append(batches, addresses)
	}
	return batches
}
