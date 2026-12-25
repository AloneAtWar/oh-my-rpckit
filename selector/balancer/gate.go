package balancer

import (
	"context"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// ChainCandidateGates 把多个候选集门禁按顺序串联成一个门禁。nil 门禁被跳过，没有任何有效门禁时返回 nil，
// 只有一个有效门禁时直接返回它本身。
//
// 单次过滤按传入顺序执行，每个门禁拿到上一个门禁留下的候选集；任一步返回非 nil 错误或空候选集即短路返回，
// 空候选且未给出错误时补齐 ReasonAllFiltered，与 Balancer.Pick 的门禁契约一致。需要跨层比较相对水位再按层
// 收窄时，可把 NewWatermarkGate 排在自定义分层门禁之前经 WithCandidateGate 注入单个 Balancer。
func ChainCandidateGates(gates ...CandidateGate) CandidateGate {
	active := make([]CandidateGate, 0, len(gates))
	for _, gate := range gates {
		if gate != nil {
			active = append(active, gate)
		}
	}
	switch len(active) {
	case 0:
		return nil
	case 1:
		return active[0]
	}
	return func(ctx context.Context, req selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		current := candidates
		for _, gate := range active {
			filtered, err := gate(ctx, req, current)
			if err != nil {
				return nil, err
			}
			if len(filtered) == 0 {
				return nil, &selector.UnavailableError{Reason: selector.ReasonAllFiltered}
			}
			current = filtered
		}
		return current, nil
	}
}
