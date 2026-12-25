package selector

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
)

var (
	_ Selector = (*DefaultSelector)(nil)
	_ Reporter = (*DefaultSelector)(nil)
	_ Builder  = (*DefaultBuilder)(nil)
)

// nodeSnapshot 是 Apply 发布的不可变节点快照：nodes 与 byID 描述同一组节点，发布后只读。
type nodeSnapshot struct {
	nodes []Node
	byID  map[string]Node
}

// DefaultSelector 是 Selector 的默认实现：持有节点快照与一个 Balancer，不持有任何协程。
//
// Apply 发布新的快照并把节点副本转发给实现了 Rebalancer 的 Balancer；Select 按三层合并选项，
// 依次执行 Exclude 与 NodeFilter 漏斗后调用 Balancer.Pick；Report 向实现了 Reporter 的 Balancer
// 薄透传。它刻意不暴露 Nodes()，也不提供 Close()：带后台协程的自定义 Balancer 由其构造方管理
// 生命周期。零值可用，但没有 Balancer 时 Select 返回错误。
type DefaultSelector struct {
	balancer    Balancer
	defaultOpts []SelectOption

	mu   sync.Mutex
	snap atomic.Pointer[nodeSnapshot]
}

// NewDefaultSelector 用 balancer 构造选择器。defaultOpts 作为全局默认选项，优先级低于
// WithContextOptions 挂到 context 上的选项与 Select 显式传入的选项；nil 选项被忽略，
// 切片会被拷贝，调用方之后修改入参不影响选择器。balancer 可为 nil，此时 Select 返回错误。
func NewDefaultSelector(balancer Balancer, defaultOpts ...SelectOption) *DefaultSelector {
	return &DefaultSelector{
		balancer:    balancer,
		defaultOpts: validOptions(defaultOpts),
	}
}

// Apply 用 nodes 全量替换节点快照并原子发布。nil 节点被丢弃；同一次 Apply 内 ID 重复的节点按
// 后写覆盖先写去重。若 Balancer 实现了 Rebalancer，会把 nodes 的一份新拷贝同步转发给它，以免
// Balancer 原地修改破坏无锁读的快照。Apply 表达成员拓扑变更，运行期健康状态请走 Report。
func (s *DefaultSelector) Apply(nodes []Node) {
	snap := buildSnapshot(nodes)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap.Store(snap)
	if r, ok := s.balancer.(Rebalancer); ok {
		r.Apply(slices.Clone(snap.nodes))
	}
}

// Report 把带外观测透传给实现了 Reporter 的 Balancer；未实现或 Balancer 为 nil 时不做任何事。
func (s *DefaultSelector) Report(ctx context.Context, nodeID, op string, info DoneInfo) {
	if r, ok := s.balancer.(Reporter); ok {
		r.Report(ctx, nodeID, op, info)
	}
}

// Select 合并三层选项后选出一个节点，并返回 Balancer 给出的 DoneFunc（原样返回，不做包装）。
// 没有可用节点时返回包装 ErrNoAvailable 的 *UnavailableError，Reason 指出候选集在哪一步归零；
// 带 Pin 时任何拦截都返回同时包装 ErrPinnedNodeUnavailable 与原因的错误。
// 成功时若 ctx 携带 Peer，选中的节点会写入其中。ctx 为 nil 时回退到 context.Background()。
func (s *DefaultSelector) Select(ctx context.Context, opts ...SelectOption) (Node, DoneFunc, error) {
	if s.balancer == nil {
		return nil, nil, errNilBalancer
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resolved := s.resolveOptions(ctx, opts)
	snap := s.snap.Load()
	req := resolved.request()
	if req.PinNodeID != "" {
		return s.pickPinned(ctx, req, resolved.filters, snap)
	}
	return s.pickFromPool(ctx, req, resolved.filters, snap)
}

// DefaultBuilder 用 BalancerBuilder 构造 DefaultSelector。
type DefaultBuilder struct {
	// Balancer 为每个选择器产出一个自己的 Balancer；为 nil 时构造出的选择器没有 Balancer。
	Balancer BalancerBuilder
	// DefaultOptions 是每个选择器的全局默认选项，Build 时会拷贝。
	DefaultOptions []SelectOption
}

// Build 构造 DefaultSelector，每次调用都向 Balancer 请求一个新的 Balancer。
// Balancer 为 nil 或它返回 nil 时这里不报错，选择器的 Select 会返回「没有 Balancer」的错误。
func (b *DefaultBuilder) Build() Selector {
	var balancer Balancer
	if b.Balancer != nil {
		balancer = b.Balancer.Build()
	}
	return NewDefaultSelector(balancer, b.DefaultOptions...)
}

// pickPinned 处理软 Pin：被指定的节点必须仍在池中，且未被 Exclude、NodeFilter 或 Balancer 拦截，
// 否则返回同时包装 ErrPinnedNodeUnavailable 与原因的错误。
func (s *DefaultSelector) pickPinned(ctx context.Context, req PickRequest, filters []NodeFilter, snap *nodeSnapshot) (Node, DoneFunc, error) {
	pool := snapshotNodes(snap)
	if len(pool) == 0 {
		return nil, nil, pinnedUnavailable(&UnavailableError{Reason: ReasonEmptyPool})
	}
	node, ok := snap.byID[req.PinNodeID]
	if !ok {
		return nil, nil, fmt.Errorf("%w: node %q not found", ErrPinnedNodeUnavailable, req.PinNodeID)
	}
	if slices.Contains(req.Exclude, req.PinNodeID) {
		return nil, nil, pinnedUnavailable(&UnavailableError{Reason: ReasonAllExcluded})
	}
	// 单候选放在新切片里，过滤器拿不到快照的底层数组。
	candidates := applyFilters(ctx, req, filters, []Node{node})
	if len(candidates) == 0 {
		return nil, nil, pinnedUnavailable(&UnavailableError{Reason: ReasonAllFiltered})
	}
	selected, done, err := s.balancer.Pick(ctx, req, candidates)
	if err != nil {
		return nil, nil, pinnedUnavailable(err)
	}
	bindPeer(ctx, selected)
	return selected, done, nil
}

// pickFromPool 处理常规选点：整个快照依次经过 Exclude 与 NodeFilter 漏斗后交给 Balancer。
// Balancer 返回的错误原样透传，保留它给出的原因、Detail 与 RetryAfter。
func (s *DefaultSelector) pickFromPool(ctx context.Context, req PickRequest, filters []NodeFilter, snap *nodeSnapshot) (Node, DoneFunc, error) {
	pool := snapshotNodes(snap)
	if len(pool) == 0 {
		return nil, nil, &UnavailableError{Reason: ReasonEmptyPool}
	}
	candidates, reason := narrowCandidates(ctx, req, filters, pool)
	if reason != 0 {
		return nil, nil, &UnavailableError{Reason: reason}
	}
	selected, done, err := s.balancer.Pick(ctx, req, candidates)
	if err != nil {
		return nil, nil, err
	}
	bindPeer(ctx, selected)
	return selected, done, nil
}

// resolveOptions 按「全局默认、Context 透传、显式传入」的顺序应用全部选项，后应用的覆盖先应用的。
func (s *DefaultSelector) resolveOptions(ctx context.Context, opts []SelectOption) *selectOptions {
	resolved := &selectOptions{}
	applyOptions(resolved, s.defaultOpts)
	if parent, ok := ctx.Value(selectOptionsKey{}).([]SelectOption); ok {
		applyOptions(resolved, parent)
	}
	applyOptions(resolved, opts)
	return resolved
}

// snapshotNodes 返回快照中的节点列表；快照尚未发布时返回 nil。
func snapshotNodes(snap *nodeSnapshot) []Node {
	if snap == nil {
		return nil
	}
	return snap.nodes
}

// bindPeer 把选中节点写入 ctx 携带的 Peer，供调用方经 FromPeerContext 读取本次命中的节点。
func bindPeer(ctx context.Context, selected Node) {
	if p, ok := FromPeerContext(ctx); ok {
		p.SetNode(selected)
	}
}

// pinnedUnavailable 给 err 套上 ErrPinnedNodeUnavailable；err 已含该哨兵时原样返回，避免重复包装。
func pinnedUnavailable(err error) error {
	if errors.Is(err, ErrPinnedNodeUnavailable) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrPinnedNodeUnavailable, err)
}

// narrowCandidates 依次执行 Exclude 与 NodeFilter 漏斗，返回交给 Balancer.Pick 的候选集。
// pool 是选择器快照的底层数组：未经 Exclude 直接交给过滤器之前先拷贝一份，过滤器拿不到它。
// 候选集归零时返回归零环节对应的原因，否则原因为 0。
func narrowCandidates(ctx context.Context, req PickRequest, filters []NodeFilter, pool []Node) ([]Node, UnavailableReason) {
	candidates, shared := pool, true
	if len(req.Exclude) > 0 {
		candidates, shared = excludeNodes(candidates, req.Exclude), false
		if len(candidates) == 0 {
			return nil, ReasonAllExcluded
		}
	}
	if len(filters) > 0 {
		if shared {
			candidates = slices.Clone(candidates)
		}
		candidates = applyFilters(ctx, req, filters, candidates)
		if len(candidates) == 0 {
			return nil, ReasonAllFiltered
		}
	}
	return candidates, 0
}

// applyFilters 按追加顺序执行过滤器，候选集提前归零时立即停止。
func applyFilters(ctx context.Context, req PickRequest, filters []NodeFilter, candidates []Node) []Node {
	for _, filter := range filters {
		candidates = filter(ctx, req, candidates)
		if len(candidates) == 0 {
			return nil
		}
	}
	return candidates
}

// excludeNodes 返回 nodes 中 ID 不在 excluded 内的节点组成的新切片。
// Exclude 通常只有零到几个 ID，线性比较比建 map 更快。
func excludeNodes(nodes []Node, excluded []string) []Node {
	kept := make([]Node, 0, len(nodes))
	for _, node := range nodes {
		if !slices.Contains(excluded, node.ID()) {
			kept = append(kept, node)
		}
	}
	return kept
}

// buildSnapshot 构造不可变快照：过滤 nil 节点，同一次 Apply 内 ID 重复时后写覆盖先写，
// 并保证 nodes 与 byID 描述同一组节点。
func buildSnapshot(nodes []Node) *nodeSnapshot {
	snap := &nodeSnapshot{byID: make(map[string]Node, len(nodes))}
	snap.nodes = make([]Node, 0, len(nodes))
	position := make(map[string]int, len(nodes))
	for _, node := range nodes {
		if node == nil {
			continue
		}
		id := node.ID()
		if at, ok := position[id]; ok {
			snap.nodes[at] = node
		} else {
			position[id] = len(snap.nodes)
			snap.nodes = append(snap.nodes, node)
		}
		snap.byID[id] = node
	}
	return snap
}
