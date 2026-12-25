package balancer

import (
	"context"
	"fmt"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// UnknownPolicy 控制候选节点未知水位时的行为。
type UnknownPolicy uint8

const (
	// UnknownAllow 保留未知水位节点。
	UnknownAllow UnknownPolicy = iota
	// UnknownReject 拒绝未知水位节点。
	UnknownReject
)

// WatermarkGateConfig 配置通用 uint64 水位门禁。
type WatermarkGateConfig struct {
	// AttrKey 是请求目标水位属性键。
	AttrKey selector.AttrKey[uint64]
	// BypassKey 是跳过水位门禁的布尔属性键：请求携带该属性且值为 true 时原样放行候选集，
	// 供经 WithPin 发起的定向探活绕过水位过滤（仍受基础熔断与冷却门禁约束）。
	BypassKey selector.AttrKey[bool]
	// Read 从节点视图读取节点水位。
	Read func(NodeView) (uint64, bool)
	// MaxLag 是相对候选最大允许滞后。
	MaxLag uint64
	// UnknownPolicy 指定未知水位处理策略。
	UnknownPolicy UnknownPolicy
}

// NewWatermarkGate 创建按请求目标与候选相对滞后的门禁。
//
// 注意：MaxLag 的基准是本次传入 candidates 中的最高水位。若本门禁挂在 TieredBalancer 内部的
// Balancer 上，TieredBalancer 会按层切片后分别调用 Pick，MaxLag 只会在同一层内比较，无法感知
// 其他层更高的节点；需要跨层比较相对滞后再按层收窄时，请在单个 Balancer 上经
// ChainCandidateGates 把 NewWatermarkGate 排在自定义分层门禁之前。
func NewWatermarkGate(cfg WatermarkGateConfig) CandidateGate {
	return func(_ context.Context, req selector.PickRequest, candidates []NodeView) ([]NodeView, *selector.UnavailableError) {
		if bypass, ok := selector.GetAttr(req.Attrs, cfg.BypassKey); ok && bypass {
			return candidates, nil
		}
		if cfg.Read == nil {
			return candidates, nil
		}
		target, hasTarget := selector.GetAttr(req.Attrs, cfg.AttrKey)
		maxValue := uint64(0)
		for _, candidate := range candidates {
			if value, ok := cfg.Read(candidate); ok && value > maxValue {
				maxValue = value
			}
		}
		filtered := make([]NodeView, 0, len(candidates))
		for _, candidate := range candidates {
			value, ok := cfg.Read(candidate)
			if !ok {
				if cfg.UnknownPolicy == UnknownAllow {
					filtered = append(filtered, candidate)
				}
				continue
			}
			if hasTarget && value < target {
				continue
			}
			// MaxLag 为零表示关闭相对滞后门禁，减法避免 uint64 溢出。
			if cfg.MaxLag > 0 && maxValue > cfg.MaxLag && value < maxValue-cfg.MaxLag {
				continue
			}
			filtered = append(filtered, candidate)
		}
		if len(filtered) == 0 {
			return nil, &selector.UnavailableError{Reason: selector.ReasonAllFiltered, Detail: fmt.Sprintf("watermark target=%d max_lag=%d", target, cfg.MaxLag)}
		}
		return filtered, nil
	}
}
