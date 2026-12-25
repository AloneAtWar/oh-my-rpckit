package middleware

import (
	"context"
	"errors"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kratos "github.com/go-kratos/kratos/v3/middleware"
)

// HedgeOption 配置 Hedge。
type HedgeOption func(*hedgeConfig)
type hedgeConfig struct {
	idem        func(context.Context, any) bool
	delay       time.Duration
	delayFn     func(context.Context, any) time.Duration
	max         int
	exclude     func(selector.Node) []selector.SelectOption
	shouldHedge func(error) bool
}

// WithIsIdempotent 设置请求幂等判定。
func WithIsIdempotent(fn func(context.Context, any) bool) HedgeOption {
	return func(c *hedgeConfig) {
		if fn != nil {
			c.idem = fn
		}
	}
}

// WithHedgeDelay 设置固定对冲延迟。
func WithHedgeDelay(d time.Duration) HedgeOption { return func(c *hedgeConfig) { c.delay = d } }

// WithHedgeDelayFunc 设置动态对冲延迟。
func WithHedgeDelayFunc(fn func(context.Context, any) time.Duration) HedgeOption {
	return func(c *hedgeConfig) { c.delayFn = fn }
}

// WithMaxHedges 设置最多对冲分支数。
func WithMaxHedges(n int) HedgeOption { return func(c *hedgeConfig) { c.max = n } }

// WithHedgeExcludeFunc 设置对冲排除选项生成器。
func WithHedgeExcludeFunc(fn func(selector.Node) []selector.SelectOption) HedgeOption {
	return func(c *hedgeConfig) {
		if fn != nil {
			c.exclude = fn
		}
	}
}

// WithShouldHedgeOnError 设置「错误是否值得对冲」的判定：分支带非选点类的错误返回且 fn 判定为 false
// （如合约 revert、参数非法这类确定性错误）时，Hedge 不再启动新的对冲分支，立即取消在途分支并原样
// 返回该错误。分支选不出节点（没有可用节点，或 Pin 的节点被拦截）不受 fn 影响：那只是没有备用节点，
// 不会取消仍在途的分支。fn 为 nil（默认）时保持原有行为：任何分支错误都可能触发对冲。
func WithShouldHedgeOnError(fn func(error) bool) HedgeOption {
	return func(c *hedgeConfig) { c.shouldHedge = fn }
}

func defaultHedge() hedgeConfig {
	return hedgeConfig{idem: func(context.Context, any) bool { return false }, max: 1, exclude: func(n selector.Node) []selector.SelectOption {
		if n == nil {
			return nil
		}
		return []selector.SelectOption{selector.WithExclude(n.ID())}
	}}
}

// Hedge 创建延迟对冲中间件。ctx 绑定到单节点 Pin 会话（selector.IsPinnedContext）时不做对冲，
// 直接调用 next：对冲分支换节点只会得到 ErrPinnedNodeUnavailable，还会把并发打到别的节点上。
//
// 分支选不出节点时（没有可用节点，或 Pin 的节点被拦截）只按「没有备用节点」处理：不再启动新的
// 对冲分支，但也不取消仍在途的分支，等它们结束后偏向返回主分支的错误。
func Hedge(opts ...HedgeOption) kratos.Middleware {
	cfg := defaultHedge()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if ctx == nil {
				ctx = context.Background()
			}
			if selector.IsPinnedContext(ctx) {
				return next(ctx, req)
			}
			if !cfg.idem(ctx, req) || cfg.max <= 0 {
				return next(ctx, req)
			}
			d := cfg.delay
			if cfg.delayFn != nil {
				d = cfg.delayFn(ctx, req)
			}
			if d <= 0 {
				return next(ctx, req)
			}
			return runHedge(ctx, req, next, cfg, d)
		}
	}
}

type hedgeResult struct {
	value any
	err   error
	peer  *selector.Peer
	index int
}

func runHedge(ctx context.Context, req any, next kratos.Handler, cfg hedgeConfig, delay time.Duration) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	outer, hasOuter := selector.FromPeerContext(ctx)
	branchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan hedgeResult, cfg.max+1)
	peers := make([]*selector.Peer, 0, cfg.max+1)
	launch := func(index int, opts ...selector.SelectOption) {
		peer := &selector.Peer{}
		peers = append(peers, peer)
		go func() {
			bctx := selector.NewPeerContext(branchCtx, peer)
			bctx = selector.WithContextOptions(bctx, opts...)
			v, e := next(bctx, req)
			ch <- hedgeResult{v, e, peer, index}
		}()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	started := 1
	// launchNext 启动下一个对冲分支，排除已经在跑的分支所占用的节点；还有额度时重新计时。
	launchNext := func() {
		launch(started, excludeOptionsFromPeers(peers, cfg)...)
		started++
		if started <= cfg.max {
			resetTimer(timer, delay)
		}
	}
	launch(0)
	var results []hedgeResult
	// noSpare 为 true 表示已经没有备用节点可供对冲：不再启动新的分支，只等在途分支结束。
	noSpare := false
	for {
		select {
		case r := <-ch:
			results = append(results, r)
			if r.err == nil {
				cancel()
				if hasOuter {
					outer.SetNode(r.peer.Node())
				}
				return r.value, nil
			}
			switch {
			case noSpareNode(r.err):
				// 选不出节点不是任何节点的故障，不能拿它取消仍在途的分支——它们可能成功。
				noSpare = true
				stopTimer(timer)
			case stopHedging(r.err, cfg.shouldHedge):
				// 确定性错误：换节点重试没有意义，立即取消在途分支并原样返回该错误。
				cancel()
				if hasOuter && r.peer.Node() != nil {
					outer.SetNode(r.peer.Node())
				}
				return nil, r.err
			}
			if noSpare {
				// 在途分支都已结束就直接收尾（chooseHedge 偏向主分支的错误），否则继续等它们。
				if len(results) >= started {
					return chooseHedge(results)
				}
				continue
			}
			if len(results) < started {
				continue
			}
			// 已启动的分支都已返回：额度用尽就收尾，否则排除它们占用的节点再启动一个对冲分支。
			if started > cfg.max {
				return chooseHedge(results)
			}
			launchNext()
		case <-timer.C:
			if !noSpare && started <= cfg.max {
				launchNext()
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func excludeOptionsFromPeers(peers []*selector.Peer, cfg hedgeConfig) []selector.SelectOption {
	var opts []selector.SelectOption
	for _, peer := range peers {
		if node := peer.Node(); node != nil {
			opts = append(opts, cfg.exclude(node)...)
		}
	}
	return opts
}
func resetTimer(timer *time.Timer, d time.Duration) {
	stopTimer(timer)
	timer.Reset(d)
}

// stopTimer 停掉 timer，并丢掉它可能已经触发的那一次，避免调用方再被唤醒。
func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

// noSpareNode 报告分支错误 err 是不是选点失败：没有可用节点（候选集被 Exclude 排空、节点池为空、
// 全部被过滤或冷却），或 Pin 的节点被拦截。它们只说明没有备用节点可供对冲。
func noSpareNode(err error) bool {
	return errors.Is(err, selector.ErrNoAvailable) || errors.Is(err, selector.ErrPinnedNodeUnavailable)
}

// stopHedging 报告分支错误 err 是否应终止对冲：选点失败不算（见 noSpareNode）；其余错误在设置了
// 判定函数时由它裁决，未设置时恒为 false。
func stopHedging(err error, fn func(error) bool) bool {
	return fn != nil && !fn(err)
}

func chooseHedge(results []hedgeResult) (any, error) {
	var first error
	for _, r := range results {
		if r.index == 0 && r.err != nil && !errors.Is(r.err, context.Canceled) {
			return nil, r.err
		}
		if first == nil && r.err != nil {
			first = r.err
		}
	}
	return nil, first
}
