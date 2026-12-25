package kratos

import (
	"context"
	"fmt"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kselector "github.com/go-kratos/kratos/v3/selector"
)

// selectorAdapter 实现的接口在编译期核对。
var (
	_ selector.Balancer   = (*selectorAdapter)(nil)
	_ selector.Rebalancer = (*selectorAdapter)(nil)
)

// selectorAdapter 是自定义 Kratos Selector 的兼容适配器，实现 selector.Balancer 与
// selector.Rebalancer，但不实现 selector.Reporter。它拆不出独立的 Balancer 与
// WeightedNodeBuilder，所以只能整体转发：Apply 把节点以 Kratos Node 的形态交给 Kratos Selector
// 的 Apply；Pick 用 WithNodeFilter 把 Select 限制在本次候选的 ID 集合内，避免绕过外层的
// Exclude、NodeFilter 与 Pin。与 FromKratosBalancer 不同，这里不做增量 diff，也不改写 Kratos 侧
// 的 Address()，wrr 在「同一 URL 的不同逻辑节点」之间撞 key 的问题在这条路径上依然存在。
type selectorAdapter struct {
	selector  kselector.Selector
	penaltyFn func(selector.Outcome) bool
}

// Apply 把 nodes 中的非 nil 节点转成 Kratos Node，转发给 Kratos Selector 的 Apply；实现不修改入参。
func (a *selectorAdapter) Apply(nodes []selector.Node) {
	kNodes := make([]kselector.Node, 0, len(nodes))
	for _, node := range nodes {
		if node != nil {
			kNodes = append(kNodes, node)
		}
	}
	a.selector.Apply(kNodes)
}

// Pick 调用 Kratos Selector 的 Select，并把结果还原成本次候选中的原始 selector.Node，结束回调
// 同样按 Outcome 转译。Kratos 侧返回 ErrNoAvailable 时包装成 selector.ErrNoAvailable，其余错误
// 原样返回；Kratos Selector 无视过滤器、返回了候选之外的节点时报错。
func (a *selectorAdapter) Pick(ctx context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	byID := candidatesByID(nodes)
	if len(byID) == 0 {
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonEmptyPool}
	}
	kNode, kDone, err := a.selector.Select(ctx, kselector.WithNodeFilter(restrictTo(byID)))
	if err != nil {
		return nil, nil, wrapNoAvailable(err)
	}
	id, ok := kratosNodeID(kNode)
	if !ok {
		return nil, nil, fmt.Errorf("%w: not a selector.Node", errNodeOutsideCandidates)
	}
	node, ok := byID[id]
	if !ok {
		return nil, nil, fmt.Errorf("%w: node %q", errNodeOutsideCandidates, id)
	}
	return node, wrapDone(kDone, a.penaltyFn), nil
}

// candidatesByID 建立候选节点的 ID 索引，nil 节点被跳过。
func candidatesByID(nodes []selector.Node) map[string]selector.Node {
	byID := make(map[string]selector.Node, len(nodes))
	for _, node := range nodes {
		if node != nil {
			byID[node.ID()] = node
		}
	}
	return byID
}

// kratosNodeID 返回 Kratos 节点对应的 Node.ID()。传给 Kratos Selector 的 selector.Node 可以直接
// 取到；Kratos selector.Default 的过滤器拿到的是 WeightedNode，要经 Raw() 回溯。取不到时返回 false。
func kratosNodeID(kNode kselector.Node) (string, bool) {
	switch node := kNode.(type) {
	case selector.Node:
		return node.ID(), true
	case kselector.WeightedNode:
		if raw, ok := node.Raw().(selector.Node); ok {
			return raw.ID(), true
		}
	}
	return "", false
}

// restrictTo 返回只放行 byID 中节点的 Kratos 过滤器，其余节点全部剔除。
func restrictTo(byID map[string]selector.Node) kselector.NodeFilter {
	return func(_ context.Context, kNodes []kselector.Node) []kselector.Node {
		kept := make([]kselector.Node, 0, len(kNodes))
		for _, kNode := range kNodes {
			if id, ok := kratosNodeID(kNode); ok {
				if _, allowed := byID[id]; allowed {
					kept = append(kept, kNode)
				}
			}
		}
		return kept
	}
}
