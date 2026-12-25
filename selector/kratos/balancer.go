package kratos

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	kselector "github.com/go-kratos/kratos/v3/selector"
	"github.com/go-kratos/kratos/v3/selector/node/direct"
)

// penaltyReason 是适配器为罚分 Outcome 合成的 Kratos ServiceUnavailable 错误的 reason。
const penaltyReason = "SELECTOR_NODE_PENALTY"

// 适配器实现的接口，以及 selector 契约对 Kratos 窄接口的超集兼容，都在编译期核对。
var (
	_ selector.Balancer        = (*kratosBalancer)(nil)
	_ selector.Rebalancer      = (*kratosBalancer)(nil)
	_ selector.BalancerBuilder = (*builderAdapter)(nil)
	_ kselector.Node           = (*adapterNode)(nil)
	_ kselector.Node           = selector.Node(nil)
	_ kselector.ReplyMD        = selector.ReplyMD(nil)
)

// 适配器的配置错误与防御性错误。
var (
	// errNilKratosBalancer 表示 FromKratosBalancer 没有拿到 Kratos Balancer。
	errNilKratosBalancer = errors.New("selector/kratos: kratos balancer is nil")
	// errNilCandidate 表示交给 Pick 的候选中含有 nil 节点。
	errNilCandidate = errors.New("selector/kratos: candidates contain a nil node")
	// errUnusableWeightedNode 表示 Kratos 侧给出的 WeightedNode 无法使用：WeightedNodeBuilder
	// 返回了 nil，或 Balancer 选中的节点不是由 selector.Node 构建的。
	errUnusableWeightedNode = errors.New("selector/kratos: kratos returned an unusable weighted node")
	// errNodeOutsideCandidates 表示自定义 Kratos Selector 返回了不在本次候选内的节点。
	errNodeOutsideCandidates = errors.New("selector/kratos: kratos selector returned a node outside the candidates")
)

// adapterOptions 是 KratosAdapterOption 的落点。
type adapterOptions struct {
	penaltyFn func(selector.Outcome) bool
}

// KratosAdapterOption 配置 FromKratosBalancer 与 FromKratosBuilder 产出的适配器；nil 选项被忽略。
//
//nolint:revive // 类型名由 Issue #51 约定，以 Kratos 开头是为了点明适配对象
type KratosAdapterOption func(*adapterOptions)

// WithOutcomePenalty 用 fn 替换适配器默认的罚分判定。fn 对某个 Outcome 返回 true 时，适配器在调用
// 结束后向 Kratos 合成 ServiceUnavailable 错误，让 ewma 记错降权；返回 false 时 Kratos 看到的是
// 成功。它只作用于非 OutcomeAuto 的结论。fn 为 nil 时保持默认：只有 OutcomeNodeError 与
// OutcomeRateLimited 罚分。
func WithOutcomePenalty(fn func(selector.Outcome) bool) KratosAdapterOption {
	return func(o *adapterOptions) {
		o.penaltyFn = fn
	}
}

// FromKratosBalancer 把 Kratos 的 Balancer b 与 WeightedNodeBuilder nb 适配为 selector.Balancer，
// 返回值同时实现 selector.Rebalancer，但不实现 selector.Reporter：Kratos 窄接口没有带外回灌口，
// ewma 的统计又依赖 WeightedNode.Pick 到 Done 之间的墙钟计时，脱离一次 Pick 的 Report 无法表达。
//
// Apply 按 Node.ID() 做增量 diff：指纹未变的节点复用既有的 Kratos WeightedNode，保住 ewma 累积的
// 延迟与成功率统计（Kratos selector.Default.Apply 每次都重建全部 WeightedNode，把这些状态清零）。
// 指纹比较覆盖 ID、Scheme、Address、ServiceName、InitialWeight、Version 与 Metadata 七个维度，
// 任一变化都会重建该节点，下线节点被丢弃。没调用过 Apply 就直接 Pick 时，适配器在 Pick 内按需
// 构建并写入同一份缓存。
//
// Kratos 侧看到的节点是内部包装：Address() 返回 Node.ID()，避免 wrr 在「同一 URL 的不同逻辑节点」
// 之间撞平滑权重的 key。Pick 返回给调用方的始终是原始 selector.Node，Address() 是真实拨号地址。
// 这依赖 Kratos 的约定：WeightedNode.Raw() 返回 Build 时传入的节点；自定义 WeightedNodeBuilder
// 也必须遵守它，否则 Pick 返回错误。
// 候选只有一个时（含 WithPin 命中）直接调用该节点的 WeightedNode.Pick，绕开 b.Pick，以免 wrr 因
// 候选集变化清掉其他节点的平滑权重；多个候选时委托 b.Pick，它返回的 Kratos ErrNoAvailable 会被
// 包装成同时满足 errors.Is(err, selector.ErrNoAvailable) 的错误，其余错误原样返回。
//
// 结束回调把 selector.DoneInfo 转译成 Kratos 窄 DoneInfo：OutcomeNodeError 与 OutcomeRateLimited
// 合成 Kratos ServiceUnavailable，让 ewma 准确记错降权；OutcomeSuccess、OutcomeCanceled、
// OutcomeDataUnavailable、OutcomeUnsupported 与 OutcomeObserved 默认不罚分；OutcomeAuto 透传 Err，但
// context.Canceled 记为成功，防止 Hedge 取消慢分支误杀节点。Duration、RetryAfter 与 Attrs 在
// Kratos 窄接口中没有落点，转译时被丢弃。
//
// b 为 nil 时 Pick 返回错误而不 panic；nb 为 nil 时使用 Kratos 的 direct.Builder。
func FromKratosBalancer(b kselector.Balancer, nb kselector.WeightedNodeBuilder, opts ...KratosAdapterOption) selector.Balancer {
	if nb == nil {
		nb = &direct.Builder{}
	}
	return &kratosBalancer{
		balancer:  b,
		builder:   nb,
		penaltyFn: resolvePenalty(opts),
		entries:   make(map[string]*cachedEntry),
	}
}

// FromKratosBuilder 把 Kratos 的 Builder 适配为 selector.BalancerBuilder，每次 Build 都产出一个
// 独立的 selector.Balancer，适配规则与 FromKratosBalancer 相同，返回值同样不实现 selector.Reporter。
//
// b 是 *selector.DefaultBuilder（wrr.NewBuilder、p2c.NewBuilder、random.NewBuilder 的返回值）时，
// 每次 Build 解包出新的 Balancer 与 WeightedNodeBuilder；Build 返回 *selector.Default 的自定义
// Builder 做同样的解包。其余自定义 selector.Selector 走兼容路径：Apply 原样转发，Pick 用
// WithNodeFilter 把 Select 约束在本次候选的 ID 集合内，避免绕过外层的 Exclude、NodeFilter 与
// Pin；这条路径不做增量 diff，也不改写 Kratos 侧的 Address()。b 为 nil 时等价于
// FromKratosBalancer(nil, nil)。opts 会被拷贝，之后修改入参不影响构造器。
func FromKratosBuilder(b kselector.Builder, opts ...KratosAdapterOption) selector.BalancerBuilder {
	return &builderAdapter{builder: b, opts: slices.Clone(opts)}
}

// builderAdapter 实现 selector.BalancerBuilder：每次 Build 都向 Kratos Builder 要一个全新的 Balancer。
type builderAdapter struct {
	builder kselector.Builder
	opts    []KratosAdapterOption
}

// Build 产出一个独立的 selector.Balancer。
func (b *builderAdapter) Build() selector.Balancer {
	if b.builder == nil {
		return FromKratosBalancer(nil, nil, b.opts...)
	}
	if db, ok := b.builder.(*kselector.DefaultBuilder); ok {
		var bal kselector.Balancer
		if db.Balancer != nil {
			bal = db.Balancer.Build()
		}
		return FromKratosBalancer(bal, db.Node, b.opts...)
	}
	return fromKratosSelector(b.builder.Build(), b.opts...)
}

// fromKratosSelector 把 Kratos Builder 产出的 Selector 适配为 selector.Balancer：*selector.Default
// 拆出 Balancer 与 NodeBuilder 走增量 diff 路径，其余自定义 Selector 整体转发。
func fromKratosSelector(ks kselector.Selector, opts ...KratosAdapterOption) selector.Balancer {
	if d, ok := ks.(*kselector.Default); ok {
		return FromKratosBalancer(d.Balancer, d.NodeBuilder, opts...)
	}
	if ks == nil {
		return FromKratosBalancer(nil, nil, opts...)
	}
	return &selectorAdapter{selector: ks, penaltyFn: resolvePenalty(opts)}
}

// kratosBalancer 把 Kratos Balancer 与 WeightedNodeBuilder 适配为 selector.Balancer。entries 按
// Node.ID() 缓存每个节点的 Kratos WeightedNode，由 mu 保护：Apply 在写锁下整体替换，
// Pick 先在读锁下查缓存，未命中时升级写锁构建。
type kratosBalancer struct {
	balancer  kselector.Balancer
	builder   kselector.WeightedNodeBuilder
	penaltyFn func(selector.Outcome) bool

	mu      sync.RWMutex
	entries map[string]*cachedEntry
}

// cachedEntry 缓存一个节点及其 Kratos WeightedNode。node 保存建缓存时的节点，
// 它的指纹未变时 weighted 才继续复用。
type cachedEntry struct {
	node     selector.Node
	weighted kselector.WeightedNode
}

// Apply 用 nodes 全量替换缓存，实现不修改入参：nil 节点被跳过；ID 相同且指纹未变的节点复用既有
// WeightedNode，新增或指纹变化的节点重新构建，不在 nodes 中的节点被丢弃。WeightedNodeBuilder
// 返回 nil 的节点无法参与均衡，同样被跳过。
func (b *kratosBalancer) Apply(nodes []selector.Node) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entries := make(map[string]*cachedEntry, len(nodes))
	for _, node := range nodes {
		if node == nil {
			continue
		}
		id := node.ID()
		if prev, ok := b.entries[id]; ok && sameNode(prev.node, node) {
			entries[id] = prev
			continue
		}
		if entry, err := b.newEntry(node); err == nil {
			entries[id] = entry
		}
	}
	b.entries = entries
}

// Pick 从 nodes 中选出一个节点。候选只有一个时直接调用它的 WeightedNode.Pick，绕开 Kratos
// Balancer.Pick，避免 wrr 因候选集变化清空其他节点的平滑权重；否则委托 Kratos Balancer.Pick。
// 返回的是原始 selector.Node，done 必须在本次调用结束后恰好调用一次，与 Kratos 的约定一致。
// b.balancer 为 nil、候选为空或含 nil 节点时返回错误而不 panic。
func (b *kratosBalancer) Pick(ctx context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if b.balancer == nil {
		return nil, nil, errNilKratosBalancer
	}
	weighted, err := b.weightedNodes(nodes)
	if err != nil {
		return nil, nil, err
	}
	if len(weighted) == 1 {
		return nodes[0], wrapDone(weighted[0].Pick(), b.penaltyFn), nil
	}
	picked, kDone, err := b.balancer.Pick(ctx, weighted)
	if err != nil {
		return nil, nil, wrapNoAvailable(err)
	}
	raw := rawNode(picked)
	if raw == nil {
		return nil, nil, errUnusableWeightedNode
	}
	return raw, wrapDone(kDone, b.penaltyFn), nil
}

// weightedNodes 返回 nodes 对应的 Kratos WeightedNode，顺序与 nodes 一致。先在读锁下查缓存，
// 全部命中且指纹未变就直接返回；遇到未命中或指纹变化（没调过 Apply 就直接 Pick，或
// DefaultSelector 刚切换快照、还没来得及转发 Apply 的极短窗口）时升级写锁二次检查并构建，
// 新建的 WeightedNode 写回缓存。nodes 为空或含 nil 节点时返回错误。
func (b *kratosBalancer) weightedNodes(nodes []selector.Node) ([]kselector.WeightedNode, error) {
	if len(nodes) == 0 {
		return nil, &selector.UnavailableError{Reason: selector.ReasonEmptyPool}
	}
	for _, node := range nodes {
		if node == nil {
			return nil, errNilCandidate
		}
	}
	weighted := make([]kselector.WeightedNode, len(nodes))
	b.mu.RLock()
	complete := b.lookup(nodes, weighted)
	b.mu.RUnlock()
	if complete {
		return weighted, nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	for i, node := range nodes {
		if weighted[i] == nil {
			built, err := b.buildLocked(node)
			if err != nil {
				return nil, err
			}
			weighted[i] = built
		}
	}
	return weighted, nil
}

// lookup 在读锁下用缓存填充 weighted：节点的 ID 在缓存中且指纹未变时填入缓存的 WeightedNode。
// 全部命中返回 true，否则 weighted 只被部分填充。
func (b *kratosBalancer) lookup(nodes []selector.Node, weighted []kselector.WeightedNode) bool {
	complete := true
	for i, node := range nodes {
		cached, ok := b.entries[node.ID()]
		if !ok || !sameNode(cached.node, node) {
			complete = false
			continue
		}
		weighted[i] = cached.weighted
	}
	return complete
}

// buildLocked 返回 node 的 WeightedNode，调用方必须持有写锁：先二次检查缓存，未命中或指纹
// 已变化时用 WeightedNodeBuilder 重建并写回。
func (b *kratosBalancer) buildLocked(node selector.Node) (kselector.WeightedNode, error) {
	id := node.ID()
	if cached, ok := b.entries[id]; ok && sameNode(cached.node, node) {
		return cached.weighted, nil
	}
	entry, err := b.newEntry(node)
	if err != nil {
		return nil, err
	}
	b.entries[id] = entry
	return entry.weighted, nil
}

// newEntry 为 node 构建缓存项；WeightedNodeBuilder 返回 nil 时报错。
func (b *kratosBalancer) newEntry(node selector.Node) (*cachedEntry, error) {
	weighted := b.builder.Build(&adapterNode{raw: node})
	if weighted == nil {
		return nil, fmt.Errorf("%w: node %q", errUnusableWeightedNode, node.ID())
	}
	return &cachedEntry{node: node, weighted: weighted}, nil
}

// adapterNode 把 selector.Node 适配成 Kratos Node，是 WeightedNodeBuilder.Build 的入参。
// 只有 Address() 被改写为 Node.ID()：wrr 用 Address() 作为平滑权重的 key，同 URL 的不同逻辑
// 节点如果都报真实地址就会互相覆盖；其余方法原样转发。它只在适配器内部流转，绝不返回给调用方。
type adapterNode struct {
	raw selector.Node
}

// Scheme 返回节点协议。
func (n *adapterNode) Scheme() string { return n.raw.Scheme() }

// Address 返回 Node.ID() 而不是真实拨号地址。
func (n *adapterNode) Address() string { return n.raw.ID() }

// ServiceName 返回服务名。
func (n *adapterNode) ServiceName() string { return n.raw.ServiceName() }

// InitialWeight 返回静态初始权重。
func (n *adapterNode) InitialWeight() *int64 { return n.raw.InitialWeight() }

// Version 返回节点版本号。
func (n *adapterNode) Version() string { return n.raw.Version() }

// Metadata 返回节点的静态标签。
func (n *adapterNode) Metadata() map[string]string { return n.raw.Metadata() }

// resolvePenalty 应用 opts 并返回最终生效的罚分判定：未提供或提供 nil 时用 defaultOutcomePenalty。
func resolvePenalty(opts []KratosAdapterOption) func(selector.Outcome) bool {
	var o adapterOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.penaltyFn != nil {
		return o.penaltyFn
	}
	return defaultOutcomePenalty
}

// wrapDone 把 Kratos DoneFunc 包成 selector.DoneFunc，调用时按 penaltyFn 转译 DoneInfo。
// kDone 为 nil 时返回的函数不做任何事；否则调用方必须恰好调用一次，与 Kratos 的约定一致。
func wrapDone(kDone kselector.DoneFunc, penaltyFn func(selector.Outcome) bool) selector.DoneFunc {
	if kDone == nil {
		return func(context.Context, selector.DoneInfo) {}
	}
	return func(ctx context.Context, info selector.DoneInfo) {
		kDone(ctx, translateDoneInfo(info, penaltyFn))
	}
}

// translateDoneInfo 把 selector 的宽 DoneInfo 转译成 Kratos 的窄 DoneInfo。
//
// OutcomeAuto 透传 info.Err，但 context.Canceled 记为 nil，防止 Hedge 取消慢分支被 ewma 误杀。
// 其余 Outcome 由 penaltyFn 判定：罚分时合成 Kratos ServiceUnavailable（info.Err 非 nil 时作为
// cause 保留），确保 kerrors.IsServiceUnavailable 成立、ewma 记错降权；不罚分时记为成功。
//
// ReplyMD 原样透传；Duration、RetryAfter 与 Attrs 没有对应字段，被丢弃。
func translateDoneInfo(info selector.DoneInfo, penaltyFn func(selector.Outcome) bool) kselector.DoneInfo {
	if penaltyFn == nil {
		penaltyFn = defaultOutcomePenalty
	}
	var kErr error
	switch {
	case info.Outcome == selector.OutcomeAuto:
		if !errors.Is(info.Err, context.Canceled) {
			kErr = info.Err
		}
	case penaltyFn(info.Outcome):
		kErr = penaltyError(info)
	}
	return kselector.DoneInfo{Err: kErr, ReplyMD: info.ReplyMD}
}

// penaltyError 为罚分的 Outcome 合成 Kratos ServiceUnavailable 错误，info.Err 非 nil 时作为 cause 保留。
func penaltyError(info selector.DoneInfo) error {
	kerr := kerrors.ServiceUnavailable(penaltyReason, info.Outcome.String())
	if info.Err != nil {
		return kerr.WithCause(info.Err)
	}
	return kerr
}

// defaultOutcomePenalty 是默认的罚分判定：节点故障与限流罚分，其余 Outcome（含未知取值）都不罚分。
func defaultOutcomePenalty(outcome selector.Outcome) bool {
	switch outcome {
	case selector.OutcomeNodeError, selector.OutcomeRateLimited:
		return true
	default:
		return false
	}
}

// rawNode 找出 Kratos Balancer 选中的 WeightedNode 对应的原始 selector.Node。Kratos 约定
// WeightedNode.Raw() 返回 Build 时传入的节点，也就是这里的 adapterNode；direct、ewma 与遵循
// 该约定的自定义 Builder 都适用。取不到时返回 nil，由 Pick 报错，绝不把包装泄漏给调用方。
func rawNode(picked kselector.WeightedNode) selector.Node {
	if picked == nil {
		return nil
	}
	if adapter, ok := picked.Raw().(*adapterNode); ok {
		return adapter.raw
	}
	return nil
}

// wrapNoAvailable 给 Kratos 的 ErrNoAvailable 套上 selector.ErrNoAvailable，让调用方用
// errors.Is(err, selector.ErrNoAvailable) 统一判定，同时保留 Kratos 原始错误；其余错误原样返回。
func wrapNoAvailable(err error) error {
	if errors.Is(err, kselector.ErrNoAvailable) {
		return fmt.Errorf("%w: %w", selector.ErrNoAvailable, err)
	}
	return err
}

// sameNode 报告 a 与 b 是否是同一个节点：ID、Scheme、Address、ServiceName、InitialWeight、
// Version 与 Metadata 七个维度全部相同。InitialWeight 以 nil 与取值同时比较。
func sameNode(a, b selector.Node) bool {
	return a.ID() == b.ID() &&
		a.Scheme() == b.Scheme() &&
		a.Address() == b.Address() &&
		a.ServiceName() == b.ServiceName() &&
		sameWeight(a.InitialWeight(), b.InitialWeight()) &&
		a.Version() == b.Version() &&
		maps.Equal(a.Metadata(), b.Metadata())
}

// sameWeight 报告两个可选权重是否相同：同为 nil，或都非 nil 且取值相等。
func sameWeight(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
