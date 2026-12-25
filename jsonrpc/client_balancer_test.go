package jsonrpc

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/selector/balancer"
)

// 以下是 Issue #73 的回归测试：节点以 HTTP 200 + result: null 秒回时，这份耗时不得写进 Balancer 的延迟
// EWMA，回执为 null 的节点也不得把流量从正常节点吸走。除 ResultInspector 外全部用真实组件：有状态的
// selector/balancer、selector.DefaultSelector 与真实的 HTTP 节点。
//
// 「不得吸流」靠 selector/balancer 的三处记账成立（Issue #79）：没有延迟样本的节点按同候选集已量出延迟的
// 中位数（而不是写死的 50ms）参与比较，打平手时最久未被选中的优先，缺数据率放大选点分数。下面的用例把它们
// 放在真实节点上验证：健康节点再慢、不管谁排在池首，都会被探测并承接流量。

// regressionOp 是回归测试反复调用的 method；Balancer 以它为 Operation 维度维护延迟与错误率。
const regressionOp = "eth_getBlockByNumber"

// defaultEWMAAlpha 是 balancer.New() 默认的 EWMA 新样本权重（没有传 WithEWMAAlpha 时）。
const defaultEWMAAlpha = 0.2

// latencyNode 启动一个先等 delay 再以 result 应答的节点服务端，返回节点与它的请求计数。
func latencyNode(t *testing.T, id, result string, delay time.Duration) (selector.Node, *atomic.Int32) {
	t.Helper()
	return answeringNode(t, id, delay, func() json.RawMessage { return json.RawMessage(result) })
}

// answeringNode 启动一个先等 delay 再以 result() 应答的节点服务端，返回节点与它的请求计数。
func answeringNode(t *testing.T, id string, delay time.Duration, result func() json.RawMessage) (selector.Node, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	node := newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		time.Sleep(delay)
		answer := result()
		responses := make([]map[string]any, 0, len(requests))
		for _, req := range requests {
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": answer})
		}
		if len(responses) == 1 {
			writeJSON(w, http.StatusOK, responses[0])
			return
		}
		writeJSON(w, http.StatusOK, responses)
	})
	return node, &hits
}

// nullIsDataUnavailable 是 B 类空值的检视器：result 为 null 的应答只覆写为 OutcomeDataUnavailable，不报错。
var nullIsDataUnavailable = ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
	if !resp.IsNull() {
		return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
	}
	return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD, Outcome: selector.OutcomeDataUnavailable}
})

// regressionPool 是双节点池：bad 约 2ms 秒回 null，healthy 等 healthyLatency 后给出有效区块。
type regressionPool struct {
	balancer *balancer.Balancer
	client   *HTTPClient
	badHits  *atomic.Int32
	goodHits *atomic.Int32
}

// newRegressionPool 用真实的有状态 Balancer 建双节点池，节点按 nodes 的顺序入池（两个节点都没有样本、分数
// 打平手时取入池靠前的那个，所以顺序决定首次选点）；inspector 为 nil 时不检视应答，作为对照组。
func newRegressionPool(t *testing.T, healthyLatency time.Duration, nodes []string, inspector ResultInspector) *regressionPool {
	t.Helper()
	bad, badHits := latencyNode(t, "bad", `null`, 2*time.Millisecond)
	healthy, goodHits := latencyNode(t, "healthy", `{"number":"0x10"}`, healthyLatency)
	b := balancer.New()
	pool := []selector.Node{}
	for _, id := range nodes {
		if id == "bad" {
			pool = append(pool, bad)
			continue
		}
		pool = append(pool, healthy)
	}
	sel := selector.NewDefaultSelector(b)
	sel.Apply(pool)
	opts := []Option{}
	if inspector != nil {
		opts = append(opts, WithResultInspector(inspector))
	}
	return &regressionPool{balancer: b, client: mustSelectorClient(t, sel, opts...), badHits: badHits, goodHits: goodHits}
}

// nodeSnapshot 返回节点 id 的状态快照；节点尚无状态时返回 false。
func (p *regressionPool) nodeSnapshot(id string) (balancer.NodeSnapshot, bool) {
	for _, node := range p.balancer.Snapshot() {
		if node.NodeID == id {
			return node, true
		}
	}
	return balancer.NodeSnapshot{}, false
}

// opSnapshot 返回节点 id 上 operation 的运行期统计；节点或 operation 尚无统计时返回 false。
func (p *regressionPool) opSnapshot(id, operation string) (balancer.OpSnapshot, bool) {
	node, ok := p.nodeSnapshot(id)
	if !ok {
		return balancer.OpSnapshot{}, false
	}
	for _, op := range node.Ops {
		if op.Operation == operation {
			return op, true
		}
	}
	return balancer.OpSnapshot{}, false
}

// call 顺序调用 regressionOp 共 count 次；每次都应成功返回（null 也是合法应答）。
func (p *regressionPool) call(t *testing.T, count int) {
	t.Helper()
	for i := range count {
		if _, err := p.client.CallRaw(t.Context(), regressionOp, nil); err != nil {
			t.Fatalf("call %d: %v, want every answer (null included) to come back without an error", i, err)
		}
	}
}

// 秒回 null 的 2ms 永远不进延迟 EWMA：bad 节点服务过的请求一个样本都不留（Latency 与 Samples 都是零），
// healthy 节点的 50ms 照常进 EWMA。对照组（不检视应答）里 bad 节点的 EWMA 是它的 2ms，比 healthy 低一个
// 数量级——这就是秒回空值的节点被 Balancer 当成「延迟最低」的来源。
//
// 节点池按 [healthy, bad] 入池，healthy 拿到首个打平手的选点、留下自己的样本；第 1 次调用 bad 还没有样本，
// 按 healthy 量出的 50ms 打平手，又从未被选中，Balancer 自己去探测它（见
// TestFastNullAnswersDoNotDrainTrafficFromTheHealthyNode）。两种运行里 bad 都一定被请求过。
func TestFastNullAnswersNeverEnterTheLatencyEWMA(t *testing.T) {
	const calls = 20
	assertSampled := func(t *testing.T, id string, p *regressionPool) balancer.OpSnapshot {
		t.Helper()
		op, ok := p.opSnapshot(id, regressionOp)
		if !ok {
			t.Fatalf("node %s has no statistics for %s", id, regressionOp)
		}
		return op
	}

	t.Run("with the outcome override", func(t *testing.T) {
		pool := newRegressionPool(t, 50*time.Millisecond, []string{"healthy", "bad"}, nullIsDataUnavailable)
		pool.call(t, calls)
		if pool.badHits.Load() == 0 || pool.goodHits.Load() == 0 {
			t.Fatalf("hits = bad:%d healthy:%d, want both nodes to have served", pool.badHits.Load(), pool.goodHits.Load())
		}
		bad := assertSampled(t, "bad", pool)
		if bad.Latency != 0 || bad.Samples != 0 {
			t.Fatalf("bad node latency = %.4f after %d samples, want no sample at all: the fast null answers must stay out of the EWMA",
				bad.Latency, bad.Samples)
		}
		healthy := assertSampled(t, "healthy", pool)
		// 每次成功同时计一个延迟样本与一个错误率样本。
		if healthy.Samples != 2*int64(pool.goodHits.Load()) || healthy.Latency < 0.05 {
			t.Fatalf("healthy node latency = %.4f after %d samples, want its 50ms recorded for each of %d calls",
				healthy.Latency, healthy.Samples, pool.goodHits.Load())
		}
	})

	t.Run("without an inspector the 2ms is recorded", func(t *testing.T) {
		pool := newRegressionPool(t, 50*time.Millisecond, []string{"healthy", "bad"}, nil)
		pool.call(t, calls)
		bad, healthy := assertSampled(t, "bad", pool), assertSampled(t, "healthy", pool)
		if bad.Samples != 2*int64(pool.badHits.Load()) || bad.Latency <= 0 || bad.Latency >= healthy.Latency {
			t.Fatalf("bad node latency = %.4f, healthy = %.4f: want the control run to record the 2ms and undercut the healthy node",
				bad.Latency, healthy.Latency)
		}
	})
}

// 秒回 null 的节点不把流量从正常节点吸走。只覆写结论时 bad 永远没有延迟样本：第 0 次调用 healthy 拿到打平手的
// 选点并留下 20ms；第 1 次 bad 按 healthy 量出的延迟打平手，又从未被选中，Balancer 自己去探测它，不需要谁
// 强制排除 healthy；探测到 null 之后它的缺数据率是 1、分数放大 5 倍，此后流量稳定落在 healthy 上。
// 对照组（不检视应答）里那次探测把 2ms 写进了 EWMA，此后 bad 以「延迟最低」胜出，接管全部流量。
func TestFastNullAnswersDoNotDrainTrafficFromTheHealthyNode(t *testing.T) {
	const calls = 20

	t.Run("with the outcome override", func(t *testing.T) {
		pool := newRegressionPool(t, 20*time.Millisecond, []string{"healthy", "bad"}, nullIsDataUnavailable)
		pool.call(t, calls)
		if got := pool.badHits.Load(); got != 1 {
			t.Fatalf("the fast null node was picked %d times, want exactly the single probe: it must not draw traffic from the healthy node", got)
		}
		if got := pool.goodHits.Load(); got != calls-1 {
			t.Fatalf("the healthy node was picked %d times, want %d", got, calls-1)
		}
		if op, _ := pool.opSnapshot("bad", regressionOp); op.Latency != 0 || op.Samples != 0 {
			t.Fatalf("bad node latency = %.4f after %d samples, want no sample", op.Latency, op.Samples)
		}
	})

	t.Run("without an inspector the fast null node takes over", func(t *testing.T) {
		pool := newRegressionPool(t, 20*time.Millisecond, []string{"healthy", "bad"}, nil)
		pool.call(t, calls)
		if got := pool.goodHits.Load(); got != 1 {
			t.Fatalf("the healthy node was picked %d times, want only its first pick before the 2ms took over", got)
		}
		if got := pool.badHits.Load(); got != calls-1 {
			t.Fatalf("the fast null node was picked %d times, want it to keep winning on its 2ms in the control run", got)
		}
	})
}

// 健康节点再慢也不会被秒回 null 的节点压住：健康节点 50ms、100ms、200ms，节点池 [bad, healthy] 与
// [healthy, bad] 两种顺序，不排除任何节点、不强制探测。bad 只被探测一次——排在池首时它在首次打平手中被选中，
// 排在后面时它在第 1 次调用按 healthy 量出的延迟打平手、又从未被选中——回 null 之后缺数据率升到 1、分数放大
// 5 倍，此后不再当选；healthy 被探测并承接其余全部流量。bad 一个延迟样本都不留，不熔断也不冷却。
func TestFastNullNodeNeverDrawsTrafficFromASlowerHealthyNode(t *testing.T) {
	const calls = 6
	for _, healthyLatency := range []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond} {
		for _, order := range [][]string{{"bad", "healthy"}, {"healthy", "bad"}} {
			t.Run(fmt.Sprintf("[%s] with a %v healthy node", strings.Join(order, ", "), healthyLatency), func(t *testing.T) {
				pool := newRegressionPool(t, healthyLatency, order, nullIsDataUnavailable)
				pool.call(t, calls)

				if got := pool.badHits.Load(); got != 1 {
					t.Fatalf("the fast null node was picked %d times, want exactly its single probe", got)
				}
				if got := pool.goodHits.Load(); got != calls-1 {
					t.Fatalf("the healthy node was picked %d times, want %d: the slower healthy node must be probed and keep the traffic", got, calls-1)
				}
				healthy, ok := pool.opSnapshot("healthy", regressionOp)
				if !ok || healthy.Samples != 2*int64(pool.goodHits.Load()) || healthy.Latency < healthyLatency.Seconds() {
					t.Fatalf("healthy node latency = %.4f after %d samples, want its %v recorded for each of %d calls",
						healthy.Latency, healthy.Samples, healthyLatency, pool.goodHits.Load())
				}
				assertUnpenalizedNullNode(t, pool.balancer, "bad")
			})
		}
	}
}

// assertUnpenalizedNullNode 断言只回 null 的节点 id 在 Balancer b 里的状态：被探测过、没有延迟与错误样本、
// 缺数据率是 1，不熔断、不冷却、不累计连续失败。
func assertUnpenalizedNullNode(t *testing.T, b *balancer.Balancer, id string) {
	t.Helper()
	var op balancer.OpSnapshot
	var node balancer.NodeSnapshot
	var found bool
	for _, snapshot := range b.Snapshot() {
		if snapshot.NodeID != id {
			continue
		}
		node, found = snapshot, true
		for _, item := range snapshot.Ops {
			if item.Operation == regressionOp {
				op = item
			}
		}
	}
	if !found || op.Latency != 0 || op.Samples != 0 || op.ErrorRate != 0 || op.UnavailableRate != 1 {
		t.Fatalf("node %s %s snapshot = %+v, want no sample and UnavailableRate 1: every null answer only raises the unavailable rate", id, regressionOp, op)
	}
	if node.Circuit != balancer.CircuitClosed || node.ConsecutiveFailures != 0 || !node.CooldownUntil.IsZero() {
		t.Fatalf("node %s snapshot = %+v, want an eligible node: null answers must not circuit or cool down", id, node)
	}
}

// 整池都秒回 null（追链头时区块还没出）：两个节点既不熔断也不冷却，缺数据率同步升到 1、分数打平手，流量按
// 「最久未被选中」在两者之间干净轮转，一个延迟样本都不留；其中一个节点开始给出数据后，它下一次选点就接管流量。
func TestAllNullPoolRotatesUntilOneNodeAnswers(t *testing.T) {
	const (
		nullRounds = 10
		dataRounds = 5
	)
	var n1ServesData atomic.Bool
	null := json.RawMessage(`null`)
	n1, n1Hits := answeringNode(t, "n1", 2*time.Millisecond, func() json.RawMessage {
		if n1ServesData.Load() {
			return json.RawMessage(`{"number":"0x10"}`)
		}
		return null
	})
	n2, n2Hits := answeringNode(t, "n2", 2*time.Millisecond, func() json.RawMessage { return null })
	b := balancer.New()
	sel := selector.NewDefaultSelector(b)
	sel.Apply([]selector.Node{n1, n2})
	client := mustSelectorClient(t, sel, WithResultInspector(nullIsDataUnavailable))
	call := func(rounds int) {
		t.Helper()
		for i := range rounds {
			if _, err := client.CallRaw(t.Context(), regressionOp, nil); err != nil {
				t.Fatalf("call %d: %v, want every null answer to come back without an error", i, err)
			}
		}
	}

	call(nullRounds)
	if n1Hits.Load() != nullRounds/2 || n2Hits.Load() != nullRounds/2 {
		t.Fatalf("hits = n1:%d n2:%d, want the %d null rounds split evenly by rotation", n1Hits.Load(), n2Hits.Load(), nullRounds)
	}
	assertUnpenalizedNullNode(t, b, "n1")
	assertUnpenalizedNullNode(t, b, "n2")

	// n1 开始给出数据：它自己的缺数据率随成功衰减，n2 还停在 1，之后的调用全部落在 n1 上。
	n1ServesData.Store(true)
	call(dataRounds)
	if n1Hits.Load() != nullRounds/2+dataRounds || n2Hits.Load() != nullRounds/2 {
		t.Fatalf("hits = n1:%d n2:%d, want every later call on the node that started answering", n1Hits.Load(), n2Hits.Load())
	}
	var op balancer.OpSnapshot
	for _, snapshot := range b.Snapshot() {
		if snapshot.NodeID == "n1" {
			for _, item := range snapshot.Ops {
				if item.Operation == regressionOp {
					op = item
				}
			}
		}
	}
	if want := math.Pow(1-defaultEWMAAlpha, dataRounds); op.Samples != 2*dataRounds || op.Latency <= 0 || math.Abs(op.UnavailableRate-want) > 1e-9 {
		t.Fatalf("n1 %s snapshot = %+v, want %d successes recorded and UnavailableRate decayed to %v", regressionOp, op, dataRounds, want)
	}
	assertUnpenalizedNullNode(t, b, "n2")
}

// 整批都是 null 的秒回批次同样不进延迟 EWMA：批次以 OperationBatch 为 Operation 维度，各项只覆写结论时
// 归并出的 OutcomeDataUnavailable 让整批不留任何样本；对照组里每次成功都留下样本。
func TestNullFilledBatchDoesNotEnterTheLatencyEWMA(t *testing.T) {
	const calls = 10
	run := func(t *testing.T, inspector ResultInspector) (*balancer.Balancer, *atomic.Int32) {
		t.Helper()
		var hits atomic.Int32
		node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			requests := decodeRequest(r)
			if requests == nil {
				return
			}
			time.Sleep(2 * time.Millisecond)
			responses := make([]map[string]any, 0, len(requests))
			for _, req := range requests {
				responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": json.RawMessage(`null`)})
			}
			writeJSON(w, http.StatusOK, responses)
		})
		b := balancer.New()
		sel := selector.NewDefaultSelector(b)
		sel.Apply([]selector.Node{node})
		opts := []Option{}
		if inspector != nil {
			opts = append(opts, WithResultInspector(inspector))
		}
		client := mustSelectorClient(t, sel, opts...)
		reqs := []RawRequest{{Method: regressionOp}, {Method: "eth_getBlockReceipts"}}
		for i := range calls {
			responses, err := client.BatchRaw(t.Context(), reqs)
			if err != nil || len(responses) != len(reqs) {
				t.Fatalf("BatchRaw %d = (%d responses, %v), want the batch back intact", i, len(responses), err)
			}
			for j, resp := range responses {
				if !resp.IsNull() || resp.Error != nil {
					t.Fatalf("BatchRaw %d item %d = %+v, want the null result kept intact", i, j, resp)
				}
			}
		}
		return b, &hits
	}
	opOf := func(t *testing.T, b *balancer.Balancer) balancer.OpSnapshot {
		t.Helper()
		for _, node := range b.Snapshot() {
			for _, op := range node.Ops {
				if op.Operation == OperationBatch {
					return op
				}
			}
		}
		t.Fatalf("no statistics for %s", OperationBatch)
		return balancer.OpSnapshot{}
	}

	t.Run("with the outcome override", func(t *testing.T) {
		b, hits := run(t, nullIsDataUnavailable)
		if op := opOf(t, b); op.Latency != 0 || op.Samples != 0 || hits.Load() != calls {
			t.Fatalf("batch latency = %.4f after %d samples over %d batches, want no sample at all", op.Latency, op.Samples, hits.Load())
		}
	})

	t.Run("without an inspector every batch is a sample", func(t *testing.T) {
		b, hits := run(t, nil)
		if op := opOf(t, b); op.Latency <= 0 || op.Samples != 2*int64(hits.Load()) {
			t.Fatalf("batch latency = %.4f after %d samples over %d batches, want the control run to record every batch", op.Latency, op.Samples, hits.Load())
		}
	})
}

// 端到端验证 Issue #81 的三条接缝协同工作：ResultInspector 读取 InspectContext.Params 区分 "latest" 与历史块，
// 以 OutcomeObserved 回灌水位不冲掉业务连续失败计数；冷启动/滞后节点经 WithPin + WatermarkGateConfig.BypassKey
// 定向探活解锁并重新加入选点。
func TestProbeWithParamsBypassAndOutcomeObservedDoesNotResetFailures(t *testing.T) {
	observedKey := selector.NewAttrKey[uint64]("jsonrpc.test.observed_height")
	minHeightKey := selector.NewAttrKey[uint64]("jsonrpc.test.min_height")
	bypassKey := selector.NewAttrKey[bool]("jsonrpc.test.bypass_watermark")

	var n2Height atomic.Uint64
	n2Height.Store(100)
	serveBlock := func(id string, heightOf func() uint64) selector.Node {
		return newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
			requests := decodeRequest(r)
			if requests == nil {
				return
			}
			req := requests[0]
			var params []any
			_ = json.Unmarshal(req.Params, &params)
			num := heightOf()
			if len(params) > 0 && params[0] == "0x10" {
				num = 16
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"number": fmt.Sprintf("0x%x", num)},
			})
		})
	}
	n1 := serveBlock("n1", func() uint64 { return 109 })
	n2 := serveBlock("n2", n2Height.Load)

	b := balancer.New(
		balancer.WithCircuitThreshold(2),
		balancer.WithStateUpdater(func(prev any, _ string, info selector.DoneInfo) any {
			if h, ok := selector.GetAttr(info.Attrs, observedKey); ok {
				return h
			}
			return prev
		}),
		balancer.WithCandidateGate(balancer.NewWatermarkGate(balancer.WatermarkGateConfig{
			AttrKey:       minHeightKey,
			BypassKey:     bypassKey,
			Read:          func(v balancer.NodeView) (uint64, bool) { h, ok := v.CustomState.(uint64); return h, ok },
			MaxLag:        3,
			UnknownPolicy: balancer.UnknownReject,
		})),
	)
	sel := selector.NewDefaultSelector(b)
	sel.Apply([]selector.Node{n1, n2})

	inspector := ResultInspectorFunc(func(c InspectContext, resp RawResponse) InspectResult {
		if c.Method != regressionOp || resp.IsNull() {
			return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
		}
		var params []any
		if err := json.Unmarshal(c.Params, &params); err != nil || len(params) == 0 || params[0] != "latest" {
			// 非 "latest" 历史查询不覆盖链头水位。
			return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
		}
		var block struct {
			Number string `json:"number"`
		}
		if err := json.Unmarshal(resp.Result, &block); err != nil {
			return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
		}
		var h uint64
		if _, err := fmt.Sscanf(strings.TrimPrefix(block.Number, "0x"), "%x", &h); err != nil {
			return InspectResult{Attrs: c.Attrs, ReplyMD: c.ReplyMD}
		}
		return InspectResult{
			Attrs:   c.Attrs.Merge(observedKey.Value(h)),
			ReplyMD: c.ReplyMD,
			Outcome: selector.OutcomeObserved,
		}
	})
	client := mustSelectorClient(t, sel, WithResultInspector(inspector))

	// 先在 n1 上记一次业务故障，再经 BypassKey + WithPin 探活 "latest"：水位升到 109，但连续失败数不被清零。
	b.Report(t.Context(), "n1", "eth_call", selector.DoneInfo{Outcome: selector.OutcomeNodeError})
	if _, err := client.CallRaw(t.Context(), regressionOp, json.RawMessage(`["latest",false]`),
		WithSelectOptions(selector.WithPin("n1"), selector.WithAttr(bypassKey, true))); err != nil {
		t.Fatalf("probe n1: %v", err)
	}
	for _, snap := range b.Snapshot() {
		if snap.NodeID == "n1" {
			if snap.CustomState != uint64(109) || snap.ConsecutiveFailures != 1 {
				t.Fatalf("n1 snapshot = %+v, want CustomState=109 and ConsecutiveFailures=1 preserved", snap)
			}
		}
	}

	// 历史块查询 ["0x10", false] 因为 Params 不是 "latest"，不会把 n1 水位从 109 倒写回 16。
	if _, err := client.CallRaw(t.Context(), regressionOp, json.RawMessage(`["0x10",false]`),
		WithSelectOptions(selector.WithPin("n1"))); err != nil {
		t.Fatalf("historical call n1: %v", err)
	}
	for _, snap := range b.Snapshot() {
		if snap.NodeID == "n1" && snap.CustomState != uint64(109) {
			t.Fatalf("n1 CustomState = %v after historical query, want 109 preserved", snap.CustomState)
		}
	}

	// n2 初始未知水位会被水位门禁挡住；n2 追到 109 后经 BypassKey + WithPin 探活解锁并可被正常选中。
	if _, err := client.CallRaw(t.Context(), regressionOp, json.RawMessage(`["latest",false]`),
		WithSelectOptions(selector.WithPin("n2"))); err == nil {
		t.Fatal("expected unknown node n2 to be blocked without bypass")
	}
	n2Height.Store(109)
	if _, err := client.CallRaw(t.Context(), regressionOp, json.RawMessage(`["latest",false]`),
		WithSelectOptions(selector.WithPin("n2"), selector.WithAttr(bypassKey, true))); err != nil {
		t.Fatalf("bypassed probe n2: %v", err)
	}
	if _, err := client.CallRaw(t.Context(), regressionOp, json.RawMessage(`["0x10",false]`),
		WithSelectOptions(selector.WithExclude("n1"), selector.WithAttr(minHeightKey, 109))); err != nil {
		t.Fatalf("call on recovered n2: %v", err)
	}
}
