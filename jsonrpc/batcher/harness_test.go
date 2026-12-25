package batcher

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
	"github.com/AloneAtWar/oh-my-rpckit/selector/middleware"
)

// recordingBalancer 包住真实 Balancer：记下每次选点与回灌，用来验证 DoneFunc 恰好调用一次、
// 以及回灌给 Balancer 的 Outcome 分布。
type recordingBalancer struct {
	inner selector.Balancer
	picks atomic.Int32
	mu    sync.Mutex
	dones []selector.DoneInfo
}

// Pick 记下选点次数后委托给真实 Balancer，并把 done 包一层以记录回灌。
func (b *recordingBalancer) Pick(ctx context.Context, req selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	b.picks.Add(1)
	node, done, err := b.inner.Pick(ctx, req, nodes)
	if err != nil {
		return nil, nil, err
	}
	return node, func(ctx context.Context, info selector.DoneInfo) {
		b.mu.Lock()
		b.dones = append(b.dones, info)
		b.mu.Unlock()
		done(ctx, info)
	}, nil
}

// Apply 把拓扑转发给真实 Balancer。
func (b *recordingBalancer) Apply(nodes []selector.Node) { b.inner.(selector.Rebalancer).Apply(nodes) }

// doneList 返回至今每次回灌的副本。
func (b *recordingBalancer) doneList() []selector.DoneInfo {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.dones)
}

// outcomeCount 统计至今回灌过某种结论的次数。
func (b *recordingBalancer) outcomeCount(outcome selector.Outcome) int {
	count := 0
	for _, info := range b.doneList() {
		if info.Outcome == outcome {
			count++
		}
	}
	return count
}

// harness 是端到端的被测对象：真实 Balancer + DefaultSelector + HTTPClient + 微批攒包器。
type harness struct {
	lb      *balancer.Balancer
	rec     *recordingBalancer
	batcher *Transport
	client  *jsonrpc.HTTPClient
}

// newHarness 用 nodes 组装被测对象：lbOpts 配置 Balancer，middlewares 由外到内挂在 Call 中间件链上，
// batchOpts 配置微批攒包器。
func newHarness(t *testing.T, nodes []selector.Node, lbOpts []balancer.Option, middlewares []kratos.Middleware, batchOpts ...Option) *harness {
	t.Helper()
	h := &harness{lb: balancer.New(lbOpts...)}
	h.rec = &recordingBalancer{inner: h.lb}
	sel := selector.NewDefaultSelector(h.rec)
	sel.Apply(nodes)
	client, err := jsonrpc.NewClient("logical",
		jsonrpc.WithSelector(sel),
		jsonrpc.WithTransportWrapper(func(next jsonrpc.NodeTransport) jsonrpc.NodeTransport {
			transport, err := New(next, batchOpts...)
			if err != nil {
				return nil
			}
			h.batcher = transport
			return transport
		}),
		jsonrpc.WithMiddlewares(middlewares...),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if h.batcher == nil {
		t.Fatal("the micro batcher was not installed on the client")
	}
	h.client = client
	return h
}

// snapshotOf 返回 Balancer 里 id 这个节点的状态快照。
func snapshotOf(t *testing.T, lb *balancer.Balancer, id string) balancer.NodeSnapshot {
	t.Helper()
	for _, snapshot := range lb.Snapshot() {
		if snapshot.NodeID == id {
			return snapshot
		}
	}
	t.Fatalf("node %q has no state in the balancer", id)
	return balancer.NodeSnapshot{}
}

// attemptRecorder 返回把每一次失败尝试交给上层的错误记进 errs 的 Call 中间件。
func attemptRecorder(errs *[]error) kratos.Middleware {
	var mu sync.Mutex
	return func(next kratos.Handler) kratos.Handler {
		return func(ctx context.Context, req any) (any, error) {
			value, err := next(ctx, req)
			if err != nil {
				mu.Lock()
				*errs = append(*errs, err)
				mu.Unlock()
			}
			return value, err
		}
	}
}

// retryingFailover 构造按 IsRetryable 判定重试、轮间不等待、最多三次尝试的 Failover。
func retryingFailover() kratos.Middleware {
	return middleware.Failover(
		middleware.WithMaxAttempts(3),
		middleware.WithShouldRetry(jsonrpc.IsRetryable),
		middleware.WithFailoverSleep(func(context.Context, time.Duration) error { return nil }),
	)
}
