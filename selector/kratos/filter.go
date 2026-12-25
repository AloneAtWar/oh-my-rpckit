package kratos

import (
	"context"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kselector "github.com/go-kratos/kratos/v3/selector"
)

// FromKratosFilter 把 Kratos 的节点过滤器 fn 适配为 selector.NodeFilter，例如
// kratos/v3/selector/filter.Version 返回的过滤器。selector.Node 的方法集合是 Kratos Node 的超集，
// 所以节点直接以 Kratos Node 的形态交给 fn；fn 看不到 PickRequest，拿不到 Operation、Exclude
// 等请求意图，需要这些信息的过滤请直接实现 selector.NodeFilter。
//
// fn 为 nil 时返回原样透传 nodes 的过滤器；否则把结果中实现了 selector.Node 的元素放进新切片返回，
// 不修改入参 nodes。nodes 为空时不调用 fn，直接返回 nil。
func FromKratosFilter(fn kselector.NodeFilter) selector.NodeFilter {
	return func(ctx context.Context, _ selector.PickRequest, nodes []selector.Node) []selector.Node {
		if fn == nil {
			return nodes
		}
		if len(nodes) == 0 {
			return nil
		}
		kNodes := make([]kselector.Node, len(nodes))
		for i, node := range nodes {
			kNodes[i] = node
		}
		kept := make([]selector.Node, 0, len(nodes))
		for _, kNode := range fn(ctx, kNodes) {
			if node, ok := kNode.(selector.Node); ok {
				kept = append(kept, node)
			}
		}
		return kept
	}
}
