package kratos

import (
	"context"
	"slices"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kselector "github.com/go-kratos/kratos/v3/selector"
	"github.com/go-kratos/kratos/v3/selector/filter"
	"github.com/go-kratos/kratos/v3/selector/wrr"
)

// versionedNodes 构造三个节点：两个 v1，一个 v2。
func versionedNodes(t *testing.T) []selector.Node {
	t.Helper()
	return []selector.Node{
		mustNode(t, "v1-a", selector.WithVersion("v1")),
		mustNode(t, "v2-a", selector.WithVersion("v2")),
		mustNode(t, "v1-b", selector.WithVersion("v1")),
	}
}

// TestFromKratosFilterAdaptsVersionFilter 验证 Kratos 的版本过滤器适配后只留下匹配版本的节点，
// 返回的仍是原始节点对象。
func TestFromKratosFilterAdaptsVersionFilter(t *testing.T) {
	nodes := versionedNodes(t)
	adapted := FromKratosFilter(filter.Version("v1"))
	got := adapted(context.Background(), selector.PickRequest{Operation: "eth_blockNumber"}, nodes)
	assertIDs(t, got, "v1-a", "v1-b")
	if got[0] != nodes[0] || got[1] != nodes[2] {
		t.Error("the adapted filter must return the original node objects")
	}
}

// TestFromKratosFilterNilReturnsInputUnchanged 验证 nil 过滤器原样透传，传入的就是返回的切片。
func TestFromKratosFilterNilReturnsInputUnchanged(t *testing.T) {
	nodes := mustNodes(t, "a", "b")
	got := FromKratosFilter(nil)(context.Background(), selector.PickRequest{}, nodes)
	if len(got) != 2 || &got[0] != &nodes[0] {
		t.Errorf("nil filter must return the input slice itself, got %v", nodeIDs(got))
	}
	if got := FromKratosFilter(nil)(context.Background(), selector.PickRequest{}, nil); got != nil {
		t.Errorf("nil filter with no nodes must return nil, got %v", got)
	}
}

// TestFromKratosFilterEmptyInputReturnsNilWithoutCalling 验证空输入直接返回 nil，不调用 Kratos 过滤器。
func TestFromKratosFilterEmptyInputReturnsNilWithoutCalling(t *testing.T) {
	called := false
	fn := kselector.NodeFilter(func(_ context.Context, nodes []kselector.Node) []kselector.Node {
		called = true
		return nodes
	})
	got := FromKratosFilter(fn)(context.Background(), selector.PickRequest{}, nil)
	if got != nil {
		t.Errorf("empty input must return nil, got %v", got)
	}
	if called {
		t.Error("the Kratos filter must not be called for empty input")
	}
}

// TestFromKratosFilterDoesNotModifyInput 验证适配后的过滤器不修改入参，结果放在新切片里。
func TestFromKratosFilterDoesNotModifyInput(t *testing.T) {
	nodes := versionedNodes(t)
	keepLast := kselector.NodeFilter(func(_ context.Context, candidates []kselector.Node) []kselector.Node {
		return candidates[len(candidates)-1:]
	})
	got := FromKratosFilter(keepLast)(context.Background(), selector.PickRequest{}, nodes)
	assertIDs(t, got, "v1-b")
	assertIDs(t, nodes, "v1-a", "v2-a", "v1-b")

	passAll := kselector.NodeFilter(func(_ context.Context, candidates []kselector.Node) []kselector.Node {
		return candidates
	})
	got = FromKratosFilter(passAll)(context.Background(), selector.PickRequest{}, nodes)
	assertIDs(t, got, "v1-a", "v2-a", "v1-b")
	if &got[0] == &nodes[0] {
		t.Error("the result must be a new slice so the caller cannot reach the input's backing array")
	}
}

// TestFromKratosFilterPassesContext 验证 Kratos 过滤器收到的是调用方的 ctx。
func TestFromKratosFilterPassesContext(t *testing.T) {
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "trace-1")
	var seen context.Context
	recording := kselector.NodeFilter(func(c context.Context, nodes []kselector.Node) []kselector.Node {
		seen = c
		return nodes
	})
	FromKratosFilter(recording)(ctx, selector.PickRequest{}, mustNodes(t, "a"))
	if seen.Value(ctxKey{}) != "trace-1" {
		t.Error("the Kratos filter did not receive the caller's ctx")
	}
}

// TestFromKratosFilterDropsEverything 验证过滤器剔除全部节点时返回空切片。
func TestFromKratosFilterDropsEverything(t *testing.T) {
	none := kselector.NodeFilter(func(context.Context, []kselector.Node) []kselector.Node { return nil })
	got := FromKratosFilter(none)(context.Background(), selector.PickRequest{}, mustNodes(t, "a", "b"))
	if len(got) != 0 {
		t.Errorf("everything must be dropped, got %v", nodeIDs(got))
	}
}

// TestFromKratosFilterWorksWithDefaultSelector 验证 Kratos 过滤器经适配后可以放进
// DefaultSelector 的过滤漏斗，并与 Kratos wrr 均衡器协同工作。
func TestFromKratosFilterWorksWithDefaultSelector(t *testing.T) {
	sel := newKratosSelector(wrr.NewBuilder(), selector.WithFilter(FromKratosFilter(filter.Version("v2"))))
	sel.Apply(versionedNodes(t))
	want := []string{"v2-a", "v2-a", "v2-a"}
	got := make([]string, 0, len(want))
	for range want {
		node, done, err := sel.Select(context.Background())
		if err != nil {
			t.Fatalf("Select: %v", err)
		}
		got = append(got, node.ID())
		done(context.Background(), selector.DoneInfo{})
	}
	if !slices.Equal(got, want) {
		t.Fatalf("picked %v, want only the v2 node: %v", got, want)
	}
}
