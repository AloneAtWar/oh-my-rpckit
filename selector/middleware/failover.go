package middleware

import (
	"context"
	"errors"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kratos "github.com/go-kratos/kratos/v3/middleware"
)

// AllExcludedPolicy 决定排除集耗尽时的行为。
type AllExcludedPolicy uint8

const (
	// AllExcludedStop 立即返回当前错误。
	AllExcludedStop AllExcludedPolicy = iota
	// AllExcludedResetAndRetry 清空排除集后继续尝试。
	AllExcludedResetAndRetry
)

// FailoverOption 配置 Failover。
type FailoverOption func(*failoverConfig)
type failoverConfig struct {
	maxAttempts   int
	shouldRetry   func(error) bool
	exclude       func(selector.Node) []selector.SelectOption
	maxRetryAfter time.Duration
	backoff       func(int) time.Duration
	policy        AllExcludedPolicy
	sleep         func(context.Context, time.Duration) error
}

// WithMaxAttempts 设置包含首次调用的最大尝试次数。
func WithMaxAttempts(n int) FailoverOption {
	return func(c *failoverConfig) {
		if n > 0 {
			c.maxAttempts = n
		}
	}
}

// WithShouldRetry 设置非结构化错误的重试判定。
func WithShouldRetry(fn func(error) bool) FailoverOption {
	return func(c *failoverConfig) { c.shouldRetry = fn }
}

// WithExcludeFunc 设置失败节点排除选项生成器。
func WithExcludeFunc(fn func(selector.Node) []selector.SelectOption) FailoverOption {
	return func(c *failoverConfig) {
		if fn != nil {
			c.exclude = fn
		}
	}
}

// WithMaxRetryAfter 限制限流错误的最长等待。
func WithMaxRetryAfter(d time.Duration) FailoverOption {
	return func(c *failoverConfig) {
		if d > 0 {
			c.maxRetryAfter = d
		}
	}
}

// WithBackoff 设置普通重试退避。
func WithBackoff(fn func(int) time.Duration) FailoverOption {
	return func(c *failoverConfig) { c.backoff = fn }
}

// WithAllExcludedPolicy 设置排除集耗尽策略。
func WithAllExcludedPolicy(policy AllExcludedPolicy) FailoverOption {
	return func(c *failoverConfig) { c.policy = policy }
}

// WithFailoverSleep 注入睡眠函数。
func WithFailoverSleep(fn func(context.Context, time.Duration) error) FailoverOption {
	return func(c *failoverConfig) {
		if fn != nil {
			c.sleep = fn
		}
	}
}

func defaultFailover() failoverConfig {
	return failoverConfig{maxAttempts: 3, maxRetryAfter: 5 * time.Second, exclude: func(node selector.Node) []selector.SelectOption {
		if node == nil {
			return nil
		}
		return []selector.SelectOption{selector.WithExclude(node.ID())}
	}, backoff: func(int) time.Duration { return 0 }, sleep: sleepContext}
}

// Failover 创建失败转移中间件。
func Failover(opts ...FailoverOption) kratos.Middleware {
	cfg := defaultFailover()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) { return runFailover(ctx, req, next, cfg) }
	}
}

func runFailover(ctx context.Context, req any, next kratos.Handler, cfg failoverConfig) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Pin 会话绑定到单个节点：换节点重试只会把真实错误（如 502、缺数据）换成 ErrPinnedNodeUnavailable。
	// 这里原样调用 next，把错误完整交给外层会话的重试循环去重开一轮。
	if selector.IsPinnedContext(ctx) {
		return next(ctx, req)
	}
	outer, hasOuter := selector.FromPeerContext(ctx)
	var excluded []selector.SelectOption
	var last error
	for attempt := 0; attempt < cfg.maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		peer := &selector.Peer{}
		branch := selector.NewPeerContext(ctx, peer)
		branch = selector.WithContextOptions(branch, excluded...)
		value, err := next(branch, req)
		if err == nil {
			if hasOuter {
				outer.SetNode(peer.Node())
			}
			return value, nil
		}
		last = err
		if peer.Node() != nil && hasOuter {
			outer.SetNode(peer.Node())
		}
		if attempt == cfg.maxAttempts-1 {
			return nil, err
		}
		if stopFailover(ctx, err, cfg.policy) || !retryable(err, cfg.shouldRetry) {
			return nil, err
		}
		if node := peer.Node(); node != nil {
			excluded = append(excluded, cfg.exclude(node)...)
		}
		if waitErr := waitBeforeRetry(ctx, err, attempt, cfg); waitErr != nil {
			return nil, waitErr
		}
		if u, ok := unavailableError(err); ok && u.Reason == selector.ReasonAllExcluded && cfg.policy == AllExcludedResetAndRetry {
			excluded = nil
		}
	}
	return nil, last
}

func waitBeforeRetry(ctx context.Context, err error, attempt int, cfg failoverConfig) error {
	wait := time.Duration(0)
	if unavailable, ok := unavailableError(err); ok && unavailable.Reason == selector.ReasonRateLimited && unavailable.RetryAfter > 0 {
		wait = unavailable.RetryAfter
		if wait > cfg.maxRetryAfter {
			wait = cfg.maxRetryAfter
		}
	} else if cfg.backoff != nil {
		wait = cfg.backoff(attempt)
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < wait {
		return err
	}
	if cfg.sleep(ctx, wait) != nil {
		return ctx.Err()
	}
	return nil
}
func unavailableError(err error) (*selector.UnavailableError, bool) {
	var u *selector.UnavailableError
	return u, errors.As(err, &u)
}
func retryable(err error, fn func(error) bool) bool {
	var u *selector.UnavailableError
	if errors.As(err, &u) {
		return u.Reason != selector.ReasonEmptyPool && u.Reason != selector.ReasonAllFiltered
	}
	return fn != nil && fn(err)
}
func stopFailover(ctx context.Context, err error, policy AllExcludedPolicy) bool {
	if ctx.Err() != nil || errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		return true
	}
	var u *selector.UnavailableError
	if errors.As(err, &u) {
		return u.Reason == selector.ReasonEmptyPool || u.Reason == selector.ReasonAllFiltered || (u.Reason == selector.ReasonAllExcluded && policy == AllExcludedStop)
	}
	return false
}
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
