package selector

import "context"

// NodeFilter 按请求意图筛掉本轮不该参与的节点：返回新的候选切片，不修改入参 nodes，
// 不过滤时直接返回 nodes。过滤器应保持纯函数，不阻塞、不做 I/O。
//
// 过滤器执行在 Balancer.Pick 之前，看不到哪些节点正处于限流冷却或熔断，因此冷却与熔断的
// 判断属于 Balancer，不能放进过滤器；需要「优先 A、A 全部不可用时溢流到 B」时请实现 Balancer。
// 多个过滤器按追加顺序串行执行，任一环节归零即返回 ReasonAllFiltered。
type NodeFilter func(ctx context.Context, req PickRequest, nodes []Node) []Node

// FilterFunc 把节点谓词 match 包成过滤器，只保留 match 返回 true 的节点，结果放在新切片里。
// match 为 nil 时返回不过滤的过滤器。
func FilterFunc(match func(Node) bool) NodeFilter {
	return func(_ context.Context, _ PickRequest, nodes []Node) []Node {
		if match == nil {
			return nodes
		}
		return filterNodes(nodes, match)
	}
}

// PreferFilter 表达软偏好：有节点满足 match 时只返回这些节点，全都不满足时退回原候选集 nodes。
// match 为 nil 时返回不过滤的过滤器。
func PreferFilter(match func(Node) bool) NodeFilter {
	return func(_ context.Context, _ PickRequest, nodes []Node) []Node {
		if match == nil {
			return nodes
		}
		if preferred := filterNodes(nodes, match); len(preferred) > 0 {
			return preferred
		}
		return nodes
	}
}

// filterNodes 返回 nodes 中满足 match 的节点组成的新切片。
func filterNodes(nodes []Node, match func(Node) bool) []Node {
	kept := make([]Node, 0, len(nodes))
	for _, node := range nodes {
		if match(node) {
			kept = append(kept, node)
		}
	}
	return kept
}
