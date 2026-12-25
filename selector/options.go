package selector

import "context"

// PickRequest 是一次选点的请求意图，由三层选项合并而来，在单次 Select 内只读，
// 原样传给每个 NodeFilter 与 Balancer.Pick。
type PickRequest struct {
	// Operation 是操作名，如 "eth_getBlockByNumber"，Balancer 可按它做差异化打分。
	Operation string
	// PinNodeID 非空时要求固定打到该 Node.ID()：节点必须仍在池中，且未被 Exclude 或 NodeFilter 拦截。
	PinNodeID string
	// Exclude 是本轮跳过的 Node.ID() 列表，各层选项按顺序追加。
	Exclude []string
	// Attrs 是协议或链专属的路由属性，零值无分配。
	Attrs Attrs
}

// selectOptions 是 SelectOption 的落点，按「全局默认、Context 透传、显式传入」的顺序被依次应用。
type selectOptions struct {
	operation string
	pinNodeID string
	exclude   []string
	filters   []NodeFilter
	attrs     Attrs
}

// SelectOption 表达一次选点的意图，有三种用法：传给 NewDefaultSelector 作为全局默认、
// 经 WithContextOptions 挂到 context 上透传、或直接传给 Selector.Select。后应用的覆盖先应用的，
// 其中 Exclude 与 NodeFilter 是追加而不是覆盖。nil 选项会被忽略。
type SelectOption func(*selectOptions)

// selectOptionsKey 是 context 中存放透传选项的键类型。
type selectOptionsKey struct{}

// WithOperation 设置操作名；后设置的覆盖先设置的，传空串可清除继承值。
func WithOperation(op string) SelectOption {
	return func(o *selectOptions) {
		o.operation = op
	}
}

// WithPin 要求固定打到节点 nodeID。这是软 Pin：节点仍要经过 Exclude、NodeFilter 与 Balancer 检查，
// 任一环节拦截都返回包装 ErrPinnedNodeUnavailable 的错误。未设置时继承低优先级层的值；
// 显式传入 WithPin("") 可清除从 context 继承的 Pin。
func WithPin(nodeID string) SelectOption {
	return func(o *selectOptions) {
		o.pinNodeID = nodeID
	}
}

// WithExclude 追加本轮跳过的节点 ID，空串被忽略。多层设置按顺序追加，不会互相覆盖。
func WithExclude(nodeIDs ...string) SelectOption {
	return func(o *selectOptions) {
		for _, nodeID := range nodeIDs {
			if nodeID != "" {
				o.exclude = append(o.exclude, nodeID)
			}
		}
	}
}

// WithFilter 追加节点过滤器，nil 过滤器被忽略。多层设置按顺序追加，不会互相覆盖。
func WithFilter(filters ...NodeFilter) SelectOption {
	return func(o *selectOptions) {
		for _, filter := range filters {
			if filter != nil {
				o.filters = append(o.filters, filter)
			}
		}
	}
}

// WithAttr 追加一个类型安全的路由属性，同键后设置的覆盖先设置的。
func WithAttr[T any](key AttrKey[T], val T) SelectOption {
	return func(o *selectOptions) {
		o.attrs = o.attrs.Merge(key.Value(val))
	}
}

// WithAttrs 追加一组路由属性，语义同 Attrs.Merge。
func WithAttrs(pairs ...Attr) SelectOption {
	return func(o *selectOptions) {
		o.attrs = o.attrs.Merge(pairs...)
	}
}

// WithContextOptions 把 opts 追加到 ctx 已有的透传选项之后，返回新的 context。
// 内层 context 的选项排在外层之后，因此后应用的覆盖先应用的。
//
// opts 中的 nil 选项被忽略；没有有效选项时原样返回 ctx（ctx 为 nil 时返回 context.Background()）。
// 存入的选项切片是不可变的写时复制，绝不复用父 context 切片的剩余容量，并发 Hedge 分支
// 各自派生子 context 时没有数据竞争。
func WithContextOptions(ctx context.Context, opts ...SelectOption) context.Context {
	valid := validOptions(opts)
	if ctx == nil {
		ctx = context.Background()
	}
	if len(valid) == 0 {
		return ctx
	}
	parent, _ := ctx.Value(selectOptionsKey{}).([]SelectOption)
	merged := make([]SelectOption, 0, len(parent)+len(valid))
	merged = append(merged, parent...)
	merged = append(merged, valid...)
	return context.WithValue(ctx, selectOptionsKey{}, merged)
}

// pinGuardKey 是 context 中存放 Pin 守卫标记的键类型。
type pinGuardKey struct{}

// ContextPinNodeID 返回 ctx 经 WithContextOptions 透传后生效的 Pin 节点 ID：后应用的 WithPin 覆盖
// 先应用的，显式 WithPin("") 清除后返回空串。ctx 为 nil 或未透传选项时返回空串。
//
// 它只看得到挂在 ctx 上的选项，看不到 Selector 构造时的全局默认选项，因此返回空串只说明本次调用
// 没有经 context 要求固定节点。函数只读取不可变的选项切片，可以并发调用。
func ContextPinNodeID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	stored, ok := ctx.Value(selectOptionsKey{}).([]SelectOption)
	if !ok {
		return ""
	}
	var resolved selectOptions
	applyOptions(&resolved, stored)
	return resolved.pinNodeID
}

// WithPinGuard 返回带 Pin 守卫标记的 context：标记本次调用绑定到单节点的 Pin 会话，即使尚未选出
// 具体节点 ID（如懒 Pin 会话在首次 RPC 之前），中间件也应跳过跨节点的 Failover 与 Hedge。
// ctx 为 nil 时回退到 context.Background()。
func WithPinGuard(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, pinGuardKey{}, true)
}

// IsPinnedContext 报告 ctx 是否绑定到单个节点：经 WithContextOptions 显式 Pin 了节点 ID
// （ContextPinNodeID 非空），或带有 WithPinGuard 的守卫标记。
func IsPinnedContext(ctx context.Context) bool {
	if ContextPinNodeID(ctx) != "" {
		return true
	}
	if ctx == nil {
		return false
	}
	guarded, _ := ctx.Value(pinGuardKey{}).(bool)
	return guarded
}

// request 把合并结果转成交给过滤器与 Balancer 的请求意图。
func (o *selectOptions) request() PickRequest {
	return PickRequest{
		Operation: o.operation,
		PinNodeID: o.pinNodeID,
		Exclude:   o.exclude,
		Attrs:     o.attrs,
	}
}

// applyOptions 依次应用 opts，nil 选项被跳过。
func applyOptions(o *selectOptions, opts []SelectOption) {
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
}

// validOptions 返回 opts 中的非 nil 选项组成的新切片；没有有效选项时返回 nil。
func validOptions(opts []SelectOption) []SelectOption {
	var valid []SelectOption
	for _, opt := range opts {
		if opt != nil {
			valid = append(valid, opt)
		}
	}
	return valid
}
