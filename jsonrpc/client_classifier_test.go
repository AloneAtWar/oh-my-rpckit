package jsonrpc

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// btcVendor 给节点打上 vendor=btc 的元数据，供依赖节点的分类器识别。
var btcVendor = selector.WithMetadata(map[string]string{"vendor": "btc"})

// routeClassifier 是依赖 method 与节点的链专属分类器：Bitcoin Core 的 -5 出现在 getblock 上意味着
// 「节点健康但给不出这份数据」（缺数据）；vendor 不为空时还要求给出应答的节点来自该厂商。其余错误
// 交给默认规则。它记下每次判定看到的上下文。
type routeClassifier struct {
	vendor string
	mu     sync.Mutex
	seen   []ClassifyContext
}

// Classify 在 method 匹配、节点满足厂商要求且错误码是 -5 时判定为缺数据，其余不识别。
func (r *routeClassifier) Classify(c ClassifyContext, err error) (ErrorClassification, bool) {
	r.mu.Lock()
	r.seen = append(r.seen, c)
	r.mu.Unlock()
	var rpcErr *RPCError
	if c.Method != "getblock" || c.Node == nil || !errors.As(err, &rpcErr) || rpcErr.Code != -5 {
		return ErrorClassification{}, false
	}
	if r.vendor != "" && c.Node.Metadata()["vendor"] != r.vendor {
		return ErrorClassification{}, false
	}
	return DefaultClassification(KindDataUnavailable), true
}

// contexts 返回至今每次判定看到的上下文副本。
func (r *routeClassifier) contexts() []ClassifyContext {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.seen)
}

// saw 报告分类器是否见过一次 method 与节点 ID 都相符的判定。
func (r *routeClassifier) saw(method, nodeID string) bool {
	return slices.ContainsFunc(r.contexts(), func(c ClassifyContext) bool {
		return c.Method == method && c.Node != nil && c.Node.ID() == nodeID
	})
}

// methodCodesHandler 返回按 method 回 JSON-RPC 错误对象的服务端 handler：codes 里有的 method 回对应
// 的错误码，其余请求回显 id 作为 result；hits 记下请求数。
func methodCodesHandler(id string, hits *atomic.Int32, codes map[string]int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		requests := decodeRequest(r)
		if requests == nil {
			return
		}
		responses := make([]map[string]any, 0, len(requests))
		for _, req := range requests {
			if code, ok := codes[req.Method]; ok {
				responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": req.ID,
					"error": map[string]any{"code": code, "message": "injected by test"}})
				continue
			}
			responses = append(responses, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": json.RawMessage(`"` + id + `"`)})
		}
		if len(responses) == 1 {
			writeJSON(w, http.StatusOK, responses[0])
			return
		}
		writeJSON(w, http.StatusOK, responses)
	}
}

// methodCodesNode 启动按 method 回 JSON-RPC 错误对象的节点服务端，节点带上 opts；返回节点与它的
// 请求计数。
func methodCodesNode(t *testing.T, id string, codes map[string]int, opts ...selector.NodeOption) (selector.Node, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	return newNodeServer(t, id, methodCodesHandler(id, &hits, codes), opts...), &hits
}

// 回灌给 Balancer 的结论与返回给调用方的 *ClassifiedError 必须出自同一份分类：分类器在两处看到的
// 都是出错的 method 与给出应答的节点，而不是空 method 与 nil 节点。
func TestClassifierSeesTheMethodAndNodeForDoneAndTheReturnedError(t *testing.T) {
	pruned, _ := methodCodesNode(t, "n1", map[string]int{"getblock": -5, "gettx": -5}, btcVendor)
	sel, rec := newRecordingSelector(t, pruned)
	classifier := &routeClassifier{vendor: "btc"}
	client := mustSelectorClient(t, sel, WithClassifier(classifier))

	tests := []struct {
		name          string
		method        string
		wantKind      ErrorKind
		wantOutcome   selector.Outcome
		wantRetryable bool
	}{
		{"method the classifier knows", "getblock", KindDataUnavailable, selector.OutcomeDataUnavailable, true},
		{"method the classifier does not know", "gettx", KindUnknown, selector.OutcomeNodeError, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := callRawErr(t.Context(), client, tt.method, nil)
			got := classificationOf(t, err)
			if got.Kind != tt.wantKind || got.Outcome != tt.wantOutcome || got.Retryable != tt.wantRetryable {
				t.Fatalf("returned error is classified as %+v, want kind %s with outcome %s (retryable %t)",
					got, tt.wantKind, tt.wantOutcome, tt.wantRetryable)
			}
			if IsRetryable(err) != tt.wantRetryable {
				t.Fatalf("IsRetryable = %t, want %t", IsRetryable(err), tt.wantRetryable)
			}
			dones := rec.doneList()
			last := dones[len(dones)-1]
			if last.Outcome != got.Outcome || last.RetryAfter != got.RetryAfter {
				t.Fatalf("done = %+v, want the same verdict as the returned error %+v", last, got)
			}
			if !classifier.saw(tt.method, "n1") {
				t.Fatalf("the classifier never saw (%s, n1): %+v", tt.method, classifier.contexts())
			}
		})
	}
}

// Failover 靠返回的错误携带的结论决定换不换节点：依赖 method 的分类必须原样到达它。
func TestFailoverFollowsTheMethodAwareClassification(t *testing.T) {
	pruned, hitsPruned := methodCodesNode(t, "n1", map[string]int{"getblock": -5}, btcVendor)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, pruned, healthy)
	client := mustSelectorClient(t, sel, WithClassifier(&routeClassifier{vendor: "btc"}), WithMiddlewares(retryingFailover()))

	resp, err := client.CallRaw(t.Context(), "getblock", nil)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result after failing over", resp, err)
	}
	if hitsPruned.Load() != 1 || hitsHealthy.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want one attempt on each node", hitsPruned.Load(), hitsHealthy.Load())
	}
	// 缺数据的节点按缺数据记账，不按节点故障重罚。
	if dones := rec.doneList(); len(dones) != 2 || dones[0].Outcome != selector.OutcomeDataUnavailable ||
		dones[1].Outcome != selector.OutcomeSuccess {
		t.Fatalf("dones = %+v, want data unavailable then success", dones)
	}
}

// 直连模式没有 selector：返回的错误同样带着出错的 method 交给分类器。
func TestDirectModePassesTheMethodToTheClassifier(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(methodCodesHandler("direct", &hits, map[string]int{"getblock": -5, "gettx": -5}))
	t.Cleanup(server.Close)
	classifier := &routeClassifier{}
	client, err := NewClient(server.URL, WithHTTPClient(server.Client()), WithClassifier(classifier))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	err = callRawErr(t.Context(), client, "getblock", nil)
	if got := classificationOf(t, err); got.Kind != KindDataUnavailable || !IsRetryable(err) {
		t.Fatalf("getblock error is classified as %+v, want the method-aware data-unavailable verdict", got)
	}
	err = callRawErr(t.Context(), client, "gettx", nil)
	if got := classificationOf(t, err); got.Kind != KindUnknown || IsRetryable(err) {
		t.Fatalf("gettx error is classified as %+v, want the default verdict for an unknown code", got)
	}
	if !classifier.saw("getblock", directNodeID) || !classifier.saw("gettx", directNodeID) {
		t.Fatalf("the classifier did not see the methods with the direct node: %+v", classifier.contexts())
	}
}

// 批次里的每一项都以它自己的 method 与实际应答的节点分类，而不是整批的操作名。
func TestBatchItemsAreClassifiedWithTheirOwnMethodAndNode(t *testing.T) {
	pruned, _ := methodCodesNode(t, "n1", map[string]int{"getblock": -5, "invalid": -32602}, btcVendor)
	sel, rec := newRecordingSelector(t, pruned)
	classifier := &routeClassifier{vendor: "btc"}
	client := mustSelectorClient(t, sel, WithClassifier(classifier))
	requests := []RawRequest{{Method: "getblock"}, {Method: "invalid"}, {Method: "healthy"}}

	responses, err := client.BatchRaw(t.Context(), requests)
	if err != nil {
		t.Fatalf("BatchRaw: %v", err)
	}
	if responses[0].Error == nil || responses[1].Error == nil || responses[2].Error != nil {
		t.Fatalf("item errors = %v / %v / %v, want the first two items failing", responses[0].Error, responses[1].Error, responses[2].Error)
	}
	// getblock 的 -5 是缺数据，invalid 的 -32602 是透传的确定性错误：归并出缺数据。
	// 若每一项都被当成 "batch" 分类，getblock 的 -5 只能按未知错误记成节点故障。
	dones := rec.doneList()
	if len(dones) != 1 || dones[0].Outcome != selector.OutcomeDataUnavailable {
		t.Fatalf("dones = %+v, want the batch reduced to data unavailable", dones)
	}
	for _, method := range []string{"getblock", "invalid"} {
		if !classifier.saw(method, "n1") {
			t.Fatalf("the classifier never saw (%s, n1): %+v", method, classifier.contexts())
		}
	}
	if slices.ContainsFunc(classifier.contexts(), func(c ClassifyContext) bool { return c.Method == OperationBatch }) {
		t.Fatalf("an item was classified as the whole batch: %+v", classifier.contexts())
	}

	// Batch 把同样的结论写进 BatchElem.Error。
	elems := []BatchElem{{Method: "getblock"}, {Method: "invalid"}, {Method: "healthy", Result: new(string)}}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if got := classificationOf(t, elems[0].Error); got.Kind != KindDataUnavailable || !IsRetryable(elems[0].Error) {
		t.Fatalf("getblock elem error is classified as %+v, want the method-aware data-unavailable verdict", got)
	}
	if got := classificationOf(t, elems[1].Error); got.Kind != KindInvalidRequest || IsRetryable(elems[1].Error) {
		t.Fatalf("invalid elem error is classified as %+v, want the deterministic invalid-request verdict", got)
	}
	if elems[2].Error != nil || elems[2].Result == nil || *elems[2].Result.(*string) != "n1" {
		t.Fatalf("healthy elem = %+v, want its result decoded and no error", elems[2])
	}
}

// Batch 经 Failover 换到另一个节点后，单项错误按实际应答的节点分类，而不是按第一个失败的节点。
func TestBatchClassifiesItemErrorsWithTheNodeThatServedTheBatch(t *testing.T) {
	broken, hitsBroken := statusNode(t, "n1", http.StatusBadGateway, btcVendor)
	// n2 不是 btc 厂商的节点：它给出的 -5 不满足依赖节点的规则。
	other, hitsOther := methodCodesNode(t, "n2", map[string]int{"getblock": -5})
	sel, rec := newRecordingSelector(t, broken, other)
	classifier := &routeClassifier{vendor: "btc"}
	client := mustSelectorClient(t, sel, WithClassifier(classifier), WithMiddlewares(retryingFailover()))

	elems := []BatchElem{{Method: "getblock"}, {Method: "healthy"}}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if hitsBroken.Load() != 1 || hitsOther.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want the batch to fail over to n2", hitsBroken.Load(), hitsOther.Load())
	}
	if got := classificationOf(t, elems[0].Error); got.Kind != KindUnknown || IsRetryable(elems[0].Error) {
		t.Fatalf("elem error is classified as %+v, want the default verdict: n2 is not a btc-vendor node", got)
	}
	if elems[1].Error != nil {
		t.Fatalf("healthy elem error = %v, want none", elems[1].Error)
	}
	// 502 的那一轮在 n1 上，单项错误的分类在 n2 上。
	if !classifier.saw("getblock", "n2") || classifier.saw("getblock", "n1") {
		t.Fatalf("the classifier saw the item error on the wrong node: %+v", classifier.contexts())
	}
	dones := rec.doneList()
	if len(dones) != 2 || dones[0].Outcome != selector.OutcomeNodeError || dones[1].Outcome != selector.OutcomeNodeError {
		t.Fatalf("dones = %+v, want the 502 on n1 then the unknown error on n2, both node errors", dones)
	}

	// 调用方预注入的 Peer 照常被写上实际应答的节点。
	peer := &selector.Peer{}
	if err := client.Batch(selector.NewPeerContext(t.Context(), peer), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if peer.Node() == nil || peer.Node().ID() != "n2" {
		t.Fatalf("caller's peer node = %v, want n2", peer.Node())
	}
}
