package balancer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

var (
	_ selector.Balancer        = (*TieredBalancer)(nil)
	_ selector.Rebalancer      = (*TieredBalancer)(nil)
	_ selector.Reporter        = (*TieredBalancer)(nil)
	_ selector.BalancerBuilder = (*TieredBuilder)(nil)
)

var errNilTieredBalancer = errors.New("selector/balancer: inner balancer is nil")

// TieredOption 配置分层均衡器。
type TieredOption func(*tieredConfig)

type tieredConfig struct {
	fallback func(selector.PickRequest, int, int, error)
}

// WithOnTierFallback 设置层级回退回调。
func WithOnTierFallback(fn func(selector.PickRequest, int, int, error)) TieredOption {
	return func(c *tieredConfig) { c.fallback = fn }
}

// TieredBalancer 按 tierFunc 返回的升序层级委托内部均衡器。
//
// 每层各自携带该层节点切片独立调用 inner.Pick：因此 inner 内的候选集门禁只看得到当前层节点。
// 若 inner 配置了带 MaxLag 的 NewWatermarkGate，相对滞后只在同层内比较（例如 Tier 0 整体同步
// 滞后于 Tier 1 时，不带绝对目标水位不会触发跨层溢流）。需要跨层比较相对滞后再按层收窄时，请在
// 单个 Balancer 上用 ChainCandidateGates 把 NewWatermarkGate 排在自定义分层门禁之前。
type TieredBalancer struct {
	inner selector.Balancer
	tier  func(selector.Node) int
	cfg   tieredConfig
}

// NewTiered 创建分层均衡器。
func NewTiered(inner selector.Balancer, tierFunc func(selector.Node) int, opts ...TieredOption) *TieredBalancer {
	cfg := tieredConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &TieredBalancer{inner: inner, tier: tierFunc, cfg: cfg}
}

// TieredBuilder 构造分层均衡器。
type TieredBuilder struct {
	inner selector.BalancerBuilder
	tier  func(selector.Node) int
	opts  []TieredOption
}

// NewTieredBuilder 返回分层 BalancerBuilder。
func NewTieredBuilder(inner selector.BalancerBuilder, tierFunc func(selector.Node) int, opts ...TieredOption) selector.BalancerBuilder {
	return &TieredBuilder{inner: inner, tier: tierFunc, opts: slices.Clone(opts)}
}

// Build 构造新的分层均衡器。
func (b *TieredBuilder) Build() selector.Balancer {
	var inner selector.Balancer
	if b.inner != nil {
		inner = b.inner.Build()
	}
	return NewTiered(inner, b.tier, b.opts...)
}

// Apply 转发全量节点拓扑。
func (t *TieredBalancer) Apply(nodes []selector.Node) {
	if r, ok := t.inner.(selector.Rebalancer); ok {
		r.Apply(slices.Clone(nodes))
	}
}

// Report 转发带外观测。
func (t *TieredBalancer) Report(ctx context.Context, nodeID, op string, info selector.DoneInfo) {
	if r, ok := t.inner.(selector.Reporter); ok {
		r.Report(ctx, nodeID, op, info)
	}
}

// Pick 按层级依次委托内部 Balancer。
func (t *TieredBalancer) Pick(ctx context.Context, req selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if t.inner == nil {
		return nil, nil, errNilTieredBalancer
	}
	groups := make(map[int][]selector.Node)
	for _, node := range nodes {
		if node == nil {
			continue
		}
		tier := 0
		if t.tier != nil {
			tier = t.tier(node)
		}
		groups[tier] = append(groups[tier], node)
	}
	keys := make([]int, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Ints(keys)
	var last error
	var failures []error
	for i, key := range keys {
		group := groups[key]
		selected, done, err := t.inner.Pick(ctx, req, slices.Clone(group))
		if err == nil {
			return selected, done, nil
		}
		last = err
		failures = append(failures, err)
		if !errors.Is(err, selector.ErrNoAvailable) || ctx != nil && ctx.Err() != nil {
			return nil, nil, err
		}
		if i+1 < len(keys) && t.cfg.fallback != nil {
			t.cfg.fallback(req, key, keys[i+1], err)
		}
	}
	if last == nil {
		return nil, nil, &selector.UnavailableError{Reason: selector.ReasonEmptyPool}
	}
	return nil, nil, aggregateUnavailable(failures)
}

func aggregateUnavailable(failures []error) error {
	priority := map[selector.UnavailableReason]int{selector.ReasonRateLimited: 5, selector.ReasonCircuitOpen: 4, selector.ReasonAllFiltered: 3, selector.ReasonAllExcluded: 2, selector.ReasonEmptyPool: 1}
	var best *selector.UnavailableError
	for _, failure := range failures {
		var unavailable *selector.UnavailableError
		if !errors.As(failure, &unavailable) {
			continue
		}
		if best == nil || priority[unavailable.Reason] > priority[best.Reason] {
			cp := *unavailable
			best = &cp
			continue
		}
		if best.Reason == selector.ReasonRateLimited && unavailable.Reason == selector.ReasonRateLimited && unavailable.RetryAfter > 0 && (best.RetryAfter <= 0 || unavailable.RetryAfter < best.RetryAfter) {
			best.RetryAfter = unavailable.RetryAfter
			if best.Detail == "" {
				best.Detail = unavailable.Detail
			}
		}
	}
	if best != nil {
		return best
	}
	if len(failures) > 0 {
		return fmt.Errorf("selector/balancer: tiered pick failed: %w", failures[len(failures)-1])
	}
	return &selector.UnavailableError{Reason: selector.ReasonEmptyPool}
}
