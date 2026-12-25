package batcher

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
)

// heavyWeight 让 Balancer 把首批请求都压到同一个节点上：它的得分只有默认权重节点的百分之一，
// 直到在途数接近 100 才会被比下去。
var heavyWeight = selector.WithInitialWeight(100)

// callWithParams 让 n 个调用方同时调用 client.CallRaw，第 i 个调用方用 params(i)，返回各自的结果与错误。
func callWithParams(ctx context.Context, client *jsonrpc.HTTPClient, n int, method string, params func(int) json.RawMessage) ([]jsonrpc.RawResponse, []error) {
	responses, errs := make([]jsonrpc.RawResponse, n), make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			responses[i], errs[i] = client.CallRaw(ctx, method, params(i))
		}()
	}
	close(start)
	wg.Wait()
	return responses, errs
}

func TestAFailedBatchIsChargedOnceAndFailoverSavesEveryCaller(t *testing.T) {
	const cooldownBase = 2 * time.Second
	tests := []struct {
		name string
		bad  func(*testing.T) *nodeServer
		// wantKind / wantOutcome 是每个调用方拿到的真实结论。
		wantKind     jsonrpc.ErrorKind
		wantOutcome  selector.Outcome
		wantFailures int
		wantCooldown bool
	}{
		{"HTTP 503", func(t *testing.T) *nodeServer {
			return statusNode(t, "bad", http.StatusServiceUnavailable, heavyWeight)
		}, jsonrpc.KindTransient, selector.OutcomeNodeError, 1, false},
		{"HTTP 429", func(t *testing.T) *nodeServer {
			return statusNode(t, "bad", http.StatusTooManyRequests, heavyWeight)
		}, jsonrpc.KindRateLimited, selector.OutcomeRateLimited, 0, true},
		{"HTTP 200 carrying -32005", func(t *testing.T) *nodeServer {
			return rpcErrorNode(t, "bad", -32005, heavyWeight)
		}, jsonrpc.KindRateLimited, selector.OutcomeRateLimited, 0, true},
		{"HTTP 200 carrying -32603", func(t *testing.T) *nodeServer {
			return rpcErrorNode(t, "bad", -32603, heavyWeight)
		}, jsonrpc.KindTransient, selector.OutcomeNodeError, 1, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var cooldowns []time.Duration
			var attemptErrs []error
			bad := tt.bad(t)
			good := echoNode(t, "good", selector.WithInitialWeight(1))
			h := newHarness(t, []selector.Node{bad.node, good.node},
				[]balancer.Option{
					balancer.WithCircuitThreshold(5),
					balancer.WithCooldownBase(cooldownBase),
					balancer.WithOnCooldown(func(_ string, wait time.Duration) { cooldowns = append(cooldowns, wait) }),
				},
				[]kratos.Middleware{retryingFailover(), attemptRecorder(&attemptErrs)},
				WithMaxSize(25), WithMaxWait(5*time.Second))

			const callers = 25
			responses, errs := callWithParams(t.Context(), h.client, callers, "eth_blockNumber",
				func(int) json.RawMessage { return nil })

			// 25 个调用方在坏节点上合成的一次物理往返失败了，全部经 Failover 换节点成功。
			for i := range errs {
				if errs[i] != nil || string(responses[i].Result) != `"eth_blockNumber|[]"` {
					t.Errorf("caller %d = (%+v, %v), want the healthy node's result", i, responses[i], errs[i])
				}
			}
			if sizes := bad.batchSizes(); !slices.Equal(sizes, []int{callers}) {
				t.Fatalf("the failing node got batches %v, want a single batch of %d", sizes, callers)
			}
			// 每个调用方拿到的错误都保持真实结论：Kind 不变、仍然可重试，外层 Failover 据此换节点。
			if len(attemptErrs) != callers {
				t.Fatalf("the failover middleware saw %d failed attempts, want %d", len(attemptErrs), callers)
			}
			for _, err := range attemptErrs {
				classification, ok := jsonrpc.ClassificationOf(err)
				if !ok || classification.Kind != tt.wantKind || classification.Outcome != tt.wantOutcome || !classification.Retryable {
					t.Fatalf("an attempt reached the caller as %+v (%v), want %s / %s and retryable", classification, err, tt.wantKind, tt.wantOutcome)
				}
			}
			// 回灌恰好 50 次（25 个调用方 × 两个节点各一次尝试）：故障只记 1 次，其余 24 次改记为取消。
			dones := h.rec.doneList()
			if len(dones) != 2*callers || h.rec.picks.Load() != 2*callers {
				t.Fatalf("%d picks and %d done calls, want %d of each: every caller reports exactly once per attempt", h.rec.picks.Load(), len(dones), 2*callers)
			}
			if charged := h.rec.outcomeCount(tt.wantOutcome); charged != 1 {
				t.Fatalf("the failed batch was charged %d times as %s, want exactly once", charged, tt.wantOutcome)
			}
			if canceled, succeeded := h.rec.outcomeCount(selector.OutcomeCanceled), h.rec.outcomeCount(selector.OutcomeSuccess); canceled != callers-1 || succeeded != callers {
				t.Fatalf("outcomes: %d canceled and %d successes, want %d and %d", canceled, succeeded, callers-1, callers)
			}
			// Balancer 画像：Inflight 严格归零；连续故障只记 1 次，达不到阈值 5，不跳闸。
			badState := snapshotOf(t, h.lb, "bad")
			if badState.Inflight != 0 || badState.ConsecutiveFailures != tt.wantFailures || badState.Circuit != balancer.CircuitClosed {
				t.Fatalf("the failing node's state = %+v, want no inflight, %d consecutive failures and a closed circuit", badState, tt.wantFailures)
			}
			if good := snapshotOf(t, h.lb, "good"); good.Inflight != 0 {
				t.Fatalf("the healthy node keeps %d inflight, want 0", good.Inflight)
			}
			// 限流只冷却一次，时长是 1× base（不是 24 倍的指数放大）。
			if tt.wantCooldown && (len(cooldowns) != 1 || cooldowns[0] != cooldownBase) {
				t.Fatalf("cooldowns = %s, want a single one of %s", cooldowns, cooldownBase)
			}
			if !tt.wantCooldown && len(cooldowns) != 0 {
				t.Fatalf("a node failure must not trigger cooldowns, got %s", cooldowns)
			}
			waitUntil(t, 5*time.Second, func() bool { return h.batcher.bucketCount() == 0 })
		})
	}
}

func TestASingleItemErrorInsideABatchIsIsolated(t *testing.T) {
	var picky *nodeServer
	picky = newNodeServer(t, "picky", func(w http.ResponseWriter, r *http.Request) {
		calls := picky.record(r)
		if calls == nil {
			return
		}
		elements := echoElements(calls, false)
		if len(calls) > 1 {
			// 整批里的第一条被限流，其余照常成功。
			elements[0]["error"] = map[string]any{"code": -32005, "message": "rate limited"}
			delete(elements[0], "result")
		}
		writeResponse(w, http.StatusOK, elements)
	}, heavyWeight)
	good := echoNode(t, "good", selector.WithInitialWeight(1))
	var attemptErrs []error
	h := newHarness(t, []selector.Node{picky.node, good.node}, nil,
		[]kratos.Middleware{retryingFailover(), attemptRecorder(&attemptErrs)},
		WithMaxSize(10), WithMaxWait(500*time.Millisecond))

	const callers = 10
	responses, errs := callWithParams(t.Context(), h.client, callers, "eth_call",
		func(i int) json.RawMessage { return json.RawMessage("[" + strconv.FormatInt(int64(i), 10) + "]") })

	// 只有被限流的那一条失败并换节点重试，其余九条各归各位，零浪费。
	for i := range errs {
		want := `"eth_call|[` + strconv.FormatInt(int64(i), 10) + `]"`
		if errs[i] != nil || string(responses[i].Result) != want {
			t.Errorf("caller %d = (%+v, %v), want %s", i, responses[i], errs[i], want)
		}
	}
	if sizes := picky.batchSizes(); !slices.Equal(sizes, []int{callers}) {
		t.Fatalf("the picky node got batches %v, want a single batch of %d", sizes, callers)
	}
	if len(attemptErrs) != 1 {
		t.Fatalf("the failover middleware saw %d failed attempts, want exactly the one rate-limited request", len(attemptErrs))
	}
	if classification, ok := jsonrpc.ClassificationOf(attemptErrs[0]); !ok || classification.Kind != jsonrpc.KindRateLimited || !classification.Retryable {
		t.Fatalf("the rate-limited request reached the caller as %+v, want a retryable rate limit", classification)
	}
	dones := h.rec.doneList()
	if len(dones) != callers+1 || h.rec.outcomeCount(selector.OutcomeRateLimited) != 1 || h.rec.outcomeCount(selector.OutcomeSuccess) != callers {
		t.Fatalf("done calls = %d with outcomes %+v, want %d successes and a single rate limit", len(dones), dones, callers)
	}
}

func TestTwoClientsSharingOneBatcherKeepTheirIDsApart(t *testing.T) {
	server := echoNode(t, "n")
	// 两个客户端共用同一个攒包器，而各自的 ID 计数器都从 1 起。
	var shared *Transport
	share := jsonrpc.WithTransportWrapper(func(next jsonrpc.NodeTransport) jsonrpc.NodeTransport {
		if shared == nil {
			shared, _ = New(next, WithMaxSize(2), WithMaxWait(3*time.Second))
		}
		return shared
	})
	newClient := func() *jsonrpc.HTTPClient {
		client, err := jsonrpc.NewClient(server.server.URL, share, jsonrpc.WithHTTPClient(server.server.Client()))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		return client
	}
	first, second := newClient(), newClient()

	var wg sync.WaitGroup
	results := make([]jsonrpc.RawResponse, 2)
	errs := make([]error, 2)
	for i, client := range []*jsonrpc.HTTPClient{first, second} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = client.CallRaw(t.Context(), "eth_blockNumber", json.RawMessage("["+strconv.FormatInt(int64(i), 10)+"]"))
		}()
	}
	wg.Wait()

	for i := range errs {
		if errs[i] != nil || string(results[i].Result) != `"eth_blockNumber|[`+strconv.FormatInt(int64(i), 10)+`]"` {
			t.Errorf("client %d = (%+v, %v), want its own result", i, results[i], errs[i])
		}
	}
	if sizes := server.batchSizes(); !slices.Equal(sizes, []int{2}) {
		t.Fatalf("the node got batches %v, want one batch carrying both clients' requests", sizes)
	}
	waitUntil(t, 5*time.Second, func() bool { return shared.bucketCount() == 0 })
}
