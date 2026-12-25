package selector

import (
	"context"
	"errors"
	"slices"
	"testing"
)

// noopDone 是测试用 DoneFunc，什么都不做。
var noopDone = DoneFunc(func(context.Context, DoneInfo) {})

// errPlumber 是与节点可用性无关的哨兵错误，模拟 Balancer 返回的任意错误。
var errPlumber = errors.New("plumber failed")

// 跨文件共用的测试属性键。AttrKey 须定义为包级变量，这里模拟真实使用方式。
var (
	keyArchive = NewAttrKey[bool]("test.archive")
	keyRank    = NewAttrKey[int]("test.rank")
	keyLabel   = NewAttrKey[string]("test.label")
)

// 测试替身实现了它们名字宣称的接口。
var (
	_ Balancer        = (*balancerStub)(nil)
	_ Rebalancer      = (*rebalancingBalancer)(nil)
	_ Reporter        = (*reportingBalancer)(nil)
	_ Rebalancer      = (*fullBalancer)(nil)
	_ Reporter        = (*fullBalancer)(nil)
	_ BalancerBuilder = (*builderStub)(nil)
)

// pickCall 记录一次 Balancer.Pick 的入参，candidates 是当时的拷贝。
type pickCall struct {
	ctx        context.Context
	req        PickRequest
	candidates []Node
}

// reportCall 记录一次 Reporter.Report 的入参。
type reportCall struct {
	ctx    context.Context
	nodeID string
	op     string
	info   DoneInfo
}

// balancerStub 是只实现 Balancer 的记录型桩，不是并发安全的。err 非 nil 时 Pick 返回该错误，
// 否则返回第一个候选与 done；done 未设置时用 noopDone。
type balancerStub struct {
	err   error
	done  DoneFunc
	calls []pickCall
}

// Pick 记录入参并返回预设结果。
func (b *balancerStub) Pick(ctx context.Context, req PickRequest, nodes []Node) (Node, DoneFunc, error) {
	b.calls = append(b.calls, pickCall{ctx: ctx, req: req, candidates: slices.Clone(nodes)})
	if b.err != nil {
		return nil, nil, b.err
	}
	done := b.done
	if done == nil {
		done = noopDone
	}
	return nodes[0], done, nil
}

// onlyCall 返回唯一一次 Pick 调用。
func (b *balancerStub) onlyCall(t *testing.T) pickCall {
	t.Helper()
	if len(b.calls) != 1 {
		t.Fatalf("balancer got %d Pick calls, want exactly 1", len(b.calls))
	}
	return b.calls[0]
}

// applySpy 记录收到的 Apply 调用；保存的就是收到的切片本身，不拷贝。
type applySpy struct {
	applies [][]Node
}

// Apply 记录 nodes。
func (s *applySpy) Apply(nodes []Node) {
	s.applies = append(s.applies, nodes)
}

// reportSpy 记录收到的 Report 调用。
type reportSpy struct {
	reports []reportCall
}

// Report 记录入参。
func (s *reportSpy) Report(ctx context.Context, nodeID, op string, info DoneInfo) {
	s.reports = append(s.reports, reportCall{ctx: ctx, nodeID: nodeID, op: op, info: info})
}

// applyFunc 把函数适配成 Rebalancer。
type applyFunc func(nodes []Node)

// Apply 调用 f 本身。
func (f applyFunc) Apply(nodes []Node) {
	f(nodes)
}

// balancerFunc 把函数适配成 Balancer，供需要就地校验 Pick 入参的测试使用。
type balancerFunc func(ctx context.Context, req PickRequest, nodes []Node) (Node, DoneFunc, error)

// Pick 调用 f 本身。
func (f balancerFunc) Pick(ctx context.Context, req PickRequest, nodes []Node) (Node, DoneFunc, error) {
	return f(ctx, req, nodes)
}

// balancerBuilderFunc 把函数适配成 BalancerBuilder。
type balancerBuilderFunc func() Balancer

// Build 调用 f 本身。
func (f balancerBuilderFunc) Build() Balancer {
	return f()
}

// rebalancingBalancer 同时实现 Balancer 与 Rebalancer。
type rebalancingBalancer struct {
	*balancerStub
	*applySpy
}

// reportingBalancer 同时实现 Balancer 与 Reporter。
type reportingBalancer struct {
	*balancerStub
	*reportSpy
}

// fullBalancer 同时实现 Balancer、Rebalancer 与 Reporter。
type fullBalancer struct {
	*balancerStub
	*applySpy
	*reportSpy
}

// applyFuncBalancer 用 applyFunc 充当 Rebalancer，Pick 行为来自 balancerStub。
type applyFuncBalancer struct {
	*balancerStub
	applyFunc
}

// builderStub 统计 Build 次数，每次产出一个新的 balancerStub。
type builderStub struct {
	builds   int
	products []*balancerStub
}

// Build 产出一个新的 balancerStub。
func (b *builderStub) Build() Balancer {
	b.builds++
	stub := &balancerStub{}
	b.products = append(b.products, stub)
	return stub
}

// mustNode 构造一个 http 静态节点，地址为 http://<id>，失败时终止测试。
func mustNode(t *testing.T, id string, opts ...NodeOption) Node {
	t.Helper()
	node, err := NewNode(id, "http", "http://"+id, opts...)
	if err != nil {
		t.Fatalf("NewNode(%q): %v", id, err)
	}
	return node
}

// nodesByIDs 构造一组静态节点。
func nodesByIDs(t *testing.T, ids ...string) []Node {
	t.Helper()
	nodes := make([]Node, 0, len(ids))
	for _, id := range ids {
		nodes = append(nodes, mustNode(t, id))
	}
	return nodes
}

// nodeIDs 返回节点的 ID 列表，nil 节点记作 "<nil>"。
func nodeIDs(nodes []Node) []string {
	ids := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if node == nil {
			ids = append(ids, "<nil>")
			continue
		}
		ids = append(ids, node.ID())
	}
	return ids
}

// sharesFirstElement 报告 a 与 b 是否共用底层数组。
func sharesFirstElement(a, b []Node) bool {
	return len(a) > 0 && len(b) > 0 && &a[0] == &b[0]
}

// newRecordingSelector 用只记录 Pick 入参的 Balancer 构造选择器，并发布 nodes。
func newRecordingSelector(t *testing.T, nodes []Node, defaultOpts ...SelectOption) (*DefaultSelector, *balancerStub) {
	t.Helper()
	stub := &balancerStub{}
	selector := NewDefaultSelector(stub, defaultOpts...)
	selector.Apply(nodes)
	return selector, stub
}

// markerFilter 返回一个把 tag 追加到 log 且不改变候选集的过滤器，用于断言过滤器的执行顺序。
func markerFilter(log *[]string, tag string) NodeFilter {
	return func(_ context.Context, _ PickRequest, nodes []Node) []Node {
		*log = append(*log, tag)
		return nodes
	}
}

// assertAttr 断言 attrs 中键 key 的值存在且等于 want。
func assertAttr[T comparable](t *testing.T, attrs Attrs, key AttrKey[T], want T) {
	t.Helper()
	got, ok := GetAttr(attrs, key)
	if !ok || got != want {
		t.Fatalf("GetAttr(%s) = (%v, %t), want (%v, true)", key.Name(), got, ok, want)
	}
}

// assertAttrMissing 断言 attrs 不含键 key。
func assertAttrMissing[T any](t *testing.T, attrs Attrs, key AttrKey[T]) {
	t.Helper()
	if got, ok := GetAttr(attrs, key); ok {
		t.Fatalf("GetAttr(%s) = (%v, true), want the key to be missing", key.Name(), got)
	}
}

// unavailableReason 从 err 中取出不可用原因，取不到时终止测试。
func unavailableReason(t *testing.T, err error) UnavailableReason {
	t.Helper()
	var uerr *UnavailableError
	if !errors.As(err, &uerr) {
		t.Fatalf("errors.As(%v, *UnavailableError) = false, want true", err)
	}
	return uerr.Reason
}
