package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

func TestSelectorModeSelectsPerCallAndReportsDoneOnce(t *testing.T) {
	n1, hits1 := staticNode(t, "n1", `"n1"`)
	n2, hits2 := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, n1, n2)
	client := mustSelectorClient(t, sel)

	peer := &selector.Peer{}
	resp, err := client.CallRaw(selector.NewPeerContext(t.Context(), peer), "eth_blockNumber", nil)
	if err != nil || string(resp.Result) != `"n1"` {
		t.Fatalf("CallRaw = (%+v, %v), want n1", resp, err)
	}
	if peer.Node() == nil || peer.Node().ID() != "n1" {
		t.Fatalf("peer node = %v, want the selector's choice n1", peer.Node())
	}
	if hits1.Load() != 1 || hits2.Load() != 0 {
		t.Fatalf("hits = n1:%d n2:%d, want only n1", hits1.Load(), hits2.Load())
	}

	// 调用方显式传入的选点选项生效：排除 n1 后落到 n2。
	resp, err = client.CallRaw(t.Context(), "eth_blockNumber", nil, WithSelectOptions(selector.WithExclude("n1")))
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw excluding n1 = (%+v, %v), want n2", resp, err)
	}
	// context 透传的选项同样生效；method 作为显式的 Operation 盖过 context 里的 Operation。
	ctx := selector.WithContextOptions(t.Context(), selector.WithExclude("n1"), selector.WithOperation("from-context"))
	if _, err := client.CallRaw(ctx, "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw with context options: %v", err)
	}
	if _, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}}); err != nil {
		t.Fatalf("BatchRaw: %v", err)
	}

	picks := rec.pickList()
	if len(picks) != 4 {
		t.Fatalf("got %d picks, want 4", len(picks))
	}
	if picks[0].Operation != "eth_blockNumber" || picks[0].PinNodeID != "" {
		t.Errorf("pick 0 = %+v, want the method as Operation and no pin", picks[0])
	}
	if got := picks[1].Exclude; len(got) != 1 || got[0] != "n1" {
		t.Errorf("pick 1 exclude = %v, want [n1]", got)
	}
	if picks[2].Operation != "eth_blockNumber" {
		t.Errorf("pick 2 operation = %q, want the method to win over the context option", picks[2].Operation)
	}
	if picks[3].Operation != OperationBatch {
		t.Errorf("pick 3 operation = %q, want %q", picks[3].Operation, OperationBatch)
	}

	// 每次逻辑调用恰好回灌一次，成功调用的结论是 OutcomeSuccess。
	dones := rec.doneList()
	if len(dones) != 4 {
		t.Fatalf("got %d done calls, want exactly one per logical call", len(dones))
	}
	for i, info := range dones {
		if info.Err != nil || info.Outcome != selector.OutcomeSuccess || info.RetryAfter != 0 {
			t.Errorf("done %d = %+v, want a clean success", i, info)
		}
	}
}

func TestSelectorModeReportsStructuredOutcomeForEachErrorClass(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		header     string
		body       func(id string) string
		outcome    selector.Outcome
		retryAfter time.Duration
		noError    bool
	}{
		{name: "success", status: http.StatusOK, body: func(id string) string { return `{"jsonrpc":"2.0","id":` + id + `,"result":1}` },
			outcome: selector.OutcomeSuccess, noError: true},
		{name: "rpc method not found", status: http.StatusOK, body: func(id string) string {
			return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32601,"message":"no"}}`
		},
			outcome: selector.OutcomeUnsupported},
		{name: "rpc invalid params", status: http.StatusOK, body: func(id string) string {
			return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32602,"message":"bad"}}`
		},
			outcome: selector.OutcomeSuccess},
		{name: "rpc internal error", status: http.StatusOK, body: func(id string) string {
			return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32603,"message":"boom"}}`
		},
			outcome: selector.OutcomeNodeError},
		{name: "rpc rate limited", status: http.StatusOK, body: func(id string) string {
			return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32005,"message":"slow"}}`
		},
			outcome: selector.OutcomeRateLimited},
		{name: "http 429", status: http.StatusTooManyRequests, header: "3",
			body:    func(string) string { return `{"error":{"code":-32005,"message":"slow"}}` },
			outcome: selector.OutcomeRateLimited, retryAfter: 3 * time.Second},
		{name: "http 502", status: http.StatusBadGateway, body: func(string) string { return "<html/>" }, outcome: selector.OutcomeNodeError},
		{name: "http 404", status: http.StatusNotFound, body: func(string) string { return "" }, outcome: selector.OutcomeUnsupported},
		{name: "http 401", status: http.StatusUnauthorized, body: func(string) string { return "" }, outcome: selector.OutcomeNodeError},
		{name: "http 413", status: http.StatusRequestEntityTooLarge, body: func(string) string { return "" }, outcome: selector.OutcomeSuccess},
		{name: "http 400", status: http.StatusBadRequest, body: func(string) string { return "" }, outcome: selector.OutcomeSuccess},
		{name: "missing result", status: http.StatusOK, body: func(id string) string { return `{"jsonrpc":"2.0","id":` + id + `}` }, outcome: selector.OutcomeNodeError},
		{name: "malformed body", status: http.StatusOK, body: func(string) string { return "nope" }, outcome: selector.OutcomeNodeError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
				requests := decodeRequest(r)
				if requests == nil {
					return
				}
				if tt.header != "" {
					w.Header().Set("Retry-After", tt.header)
				}
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body(string(requests[0].ID)))
			})
			sel, rec := newRecordingSelector(t, node)
			client := mustSelectorClient(t, sel)

			_, err := client.CallRaw(t.Context(), "eth_call", nil)
			if (err == nil) != tt.noError {
				t.Fatalf("CallRaw error = %v, noError = %t", err, tt.noError)
			}
			dones := rec.doneList()
			if len(dones) != 1 {
				t.Fatalf("got %d done calls, want exactly one", len(dones))
			}
			info := dones[0]
			if info.Outcome != tt.outcome || info.RetryAfter != tt.retryAfter || (info.Err == nil) != tt.noError {
				t.Fatalf("done = %+v, want outcome %s retry-after %s err==nil:%t", info, tt.outcome, tt.retryAfter, tt.noError)
			}
		})
	}
}

func TestSelectorModeReducesBatchOutcomeBeforeDone(t *testing.T) {
	tests := []struct {
		name        string
		methods     []string
		outcome     selector.Outcome
		cleanReport bool
	}{
		{"all ok", []string{"ok", "ok"}, selector.OutcomeSuccess, true},
		{"invalid params does not penalize", []string{"err:-32602", "ok"}, selector.OutcomeSuccess, false},
		{"method unsupported beats success", []string{"err:-32601", "err:-32602", "ok"}, selector.OutcomeUnsupported, false},
		{"rate limited beats everything", []string{"err:-32005", "err:-32601", "ok"}, selector.OutcomeRateLimited, false},
		{"node error beats unsupported", []string{"err:-32603", "err:-32601"}, selector.OutcomeNodeError, false},
		{"missing response is a node error", []string{"missing", "ok"}, selector.OutcomeNodeError, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
				requests := decodeRequest(r)
				if requests == nil {
					return
				}
				responses := make([]map[string]any, 0, len(requests))
				for i := len(requests) - 1; i >= 0; i-- {
					if requests[i].Method == "missing" {
						continue
					}
					response := map[string]any{"jsonrpc": "2.0", "id": requests[i].ID, "result": 1}
					if code, found := strings.CutPrefix(requests[i].Method, "err:"); found {
						number, _ := strconv.Atoi(code)
						response["error"] = map[string]any{"code": number, "message": "fixture"}
						delete(response, "result")
					}
					responses = append(responses, response)
				}
				writeJSON(w, http.StatusOK, responses)
			})
			sel, rec := newRecordingSelector(t, node)
			client := mustSelectorClient(t, sel)

			reqs := make([]RawRequest, len(tt.methods))
			for i, method := range tt.methods {
				reqs[i] = RawRequest{Method: method}
			}
			// 单项错误留在响应项里，不是批次级错误。
			responses, err := client.BatchRaw(t.Context(), reqs)
			if err != nil || len(responses) != len(tt.methods) {
				t.Fatalf("BatchRaw = (%d responses, %v), want the whole batch back without a batch-level error", len(responses), err)
			}
			dones := rec.doneList()
			if len(dones) != 1 {
				t.Fatalf("got %d done calls, want exactly one for the whole batch", len(dones))
			}
			// 整批回灌一次，结论是各项错误归并出的最严重的一个；有单项错误时 Err 是它们的合并。
			info := dones[0]
			if info.Outcome != tt.outcome || (info.Err == nil) != tt.cleanReport {
				t.Fatalf("done = %+v, want outcome %s err==nil:%t", info, tt.outcome, tt.cleanReport)
			}
		})
	}
}

func TestSelectorModeSelectionFailureSkipsDoneAndKeepsTheReason(t *testing.T) {
	// 节点池为空：DefaultSelector 在交给 Balancer 之前就拒绝。
	rec := &doneRecorder{inner: pickFirstBalancer{}}
	client := mustSelectorClient(t, selector.NewDefaultSelector(rec))
	_, err := client.CallRaw(t.Context(), "eth_call", nil)
	if !errors.Is(err, selector.ErrNoAvailable) {
		t.Fatalf("CallRaw error = %v, want it wrapping selector.ErrNoAvailable", err)
	}
	var unavailable *selector.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonEmptyPool {
		t.Fatalf("error = %v, want *UnavailableError with ReasonEmptyPool in the chain", err)
	}
	if len(rec.doneList()) != 0 || len(rec.pickList()) != 0 {
		t.Fatal("a failed selection must neither pick nor report done")
	}
	// 选点失败不属于应答错误：不做分类，保留 selector 的结构化原因。
	if _, classified := ClassificationOf(err); classified || IsRetryable(err) {
		t.Fatalf("selection failure must stay unclassified, got %v", err)
	}

	// Balancer 自己拒绝（如熔断）：原因同样原样保留，也不会有 done。
	rec = &doneRecorder{inner: pickFirstBalancer{fail: &selector.UnavailableError{Reason: selector.ReasonCircuitOpen, RetryAfter: time.Second}}}
	rejecting := selector.NewDefaultSelector(rec)
	rejecting.Apply([]selector.Node{testNode(t, "n1", "http://n1.invalid")})
	client = mustSelectorClient(t, rejecting)
	_, err = client.CallRaw(t.Context(), "eth_call", nil)
	if !errors.As(err, &unavailable) || unavailable.Reason != selector.ReasonCircuitOpen || unavailable.RetryAfter != time.Second {
		t.Fatalf("error = %v, want the balancer's reason and retry-after kept", err)
	}
	if len(rec.doneList()) != 0 {
		t.Fatal("a failed selection must not report done")
	}
}

func TestPinSessionBindsEverySubCallToTheFirstNode(t *testing.T) {
	n1, hits1 := staticNode(t, "n1", `"n1"`)
	n2, hits2 := staticNode(t, "n2", `"n2"`)
	n3, hits3 := staticNode(t, "n3", `"n3"`)
	sel, rec := newRecordingSelector(t, n1, n2, n3)
	client := mustSelectorClient(t, sel)

	session := NewPinSession()
	ctx := WithPinSession(t.Context(), session)
	if session.NodeID() != "" || !selector.IsPinnedContext(ctx) {
		t.Fatalf("a fresh session has node %q, want no node and a guarded context", session.NodeID())
	}
	for range 3 {
		resp, err := client.CallRaw(ctx, "eth_call", nil)
		if err != nil || string(resp.Result) != `"n1"` {
			t.Fatalf("CallRaw = (%+v, %v), want every sub call on n1", resp, err)
		}
	}
	if session.NodeID() != "n1" || hits1.Load() != 3 || hits2.Load() != 0 || hits3.Load() != 0 {
		t.Fatalf("session node = %q hits = %d/%d/%d, want n1 serving all three calls", session.NodeID(), hits1.Load(), hits2.Load(), hits3.Load())
	}
	picks := rec.pickList()
	if len(picks) != 3 || picks[0].PinNodeID != "" || picks[1].PinNodeID != "n1" || picks[2].PinNodeID != "n1" {
		t.Fatalf("pins = %q/%q/%q, want the first pick unpinned and the rest pinned to n1", picks[0].PinNodeID, picks[1].PinNodeID, picks[2].PinNodeID)
	}

	// 节点顺序变了、n1 不再是首选，已有会话仍固定在 n1；新会话才按新顺序选点。
	sel.Apply([]selector.Node{n2, n3, n1})
	resp, err := client.CallRaw(ctx, "eth_call", nil)
	if err != nil || string(resp.Result) != `"n1"` {
		t.Fatalf("CallRaw after a topology change = (%+v, %v), want the session still on n1", resp, err)
	}
	fresh := NewPinSession()
	resp, err = client.CallRaw(WithPinSession(t.Context(), fresh), "eth_call", nil)
	if err != nil || string(resp.Result) != `"n2"` || fresh.NodeID() != "n2" {
		t.Fatalf("a fresh session = (%+v, %v, node %q), want n2", resp, err, fresh.NodeID())
	}
}

func TestPinSessionFirstSelectNeverHoldsTheLockAcrossNetworkIO(t *testing.T) {
	sel, _ := newRecordingSelector(t, testNode(t, "n1", "http://n1.invalid"), testNode(t, "n2", "http://n2.invalid"))
	slowEntered := make(chan struct{})
	release := make(chan struct{})
	client, err := NewClient("logical", WithSelector(sel), WithHTTPClient(http.DefaultClient), WithNodeTransport(transportFunc(
		func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
			id := strconvItoa(req.Requests[0].ID)
			if strings.Contains(string(req.Requests[0].Params), "slow") {
				close(slowEntered)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return okResponse(`{"jsonrpc":"2.0","id":` + id + `,"result":"` + req.Node.ID() + `"}`), nil
		})))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	session := NewPinSession()
	ctx := WithPinSession(t.Context(), session)
	slowDone := make(chan error, 1)
	go func() {
		_, err := client.CallRaw(ctx, "slow", json.RawMessage(`["slow"]`))
		slowDone <- err
	}()
	select {
	case <-slowEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("the slow request never reached the transport")
	}
	// 慢请求正在网络 I/O 中：此时会话已经 Pin，另一个子调用必须不被首次选点的锁挡住而立即完成。
	fastDone := make(chan error, 1)
	go func() {
		_, err := client.CallRaw(ctx, "fast", json.RawMessage(`["fast"]`))
		fastDone <- err
	}()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("the concurrent fast call failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("a concurrent sub call was blocked while another sub call was in network I/O: the session lock leaked across I/O")
	}
	if session.NodeID() != "n1" {
		t.Fatalf("session node = %q, want n1", session.NodeID())
	}
	close(release)
	if err := <-slowDone; err != nil {
		t.Fatalf("the slow call failed: %v", err)
	}
}

// blockingFirstBalancer 让第一次 Pick 阻塞在 Pick 里，直到 release 被关闭，用来把并发子调用同时压进首次选点。
type blockingFirstBalancer struct {
	picks   atomic.Int32
	enter   chan struct{}
	release chan struct{}
}

// Pick 在第一次调用时发出信号并等待 release；总是返回第一个候选节点。
func (b *blockingFirstBalancer) Pick(_ context.Context, _ selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	if b.picks.Add(1) == 1 {
		b.enter <- struct{}{}
		<-b.release
	}
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

func TestPinSessionConcurrentFirstSelectPinsExactlyOnce(t *testing.T) {
	n1, hits1 := staticNode(t, "n1", `"n1"`)
	n2, hits2 := staticNode(t, "n2", `"n2"`)
	balancer := &blockingFirstBalancer{enter: make(chan struct{}, 1), release: make(chan struct{})}
	rec := &doneRecorder{inner: balancer}
	sel := selector.NewDefaultSelector(rec)
	sel.Apply([]selector.Node{n1, n2})
	client := mustSelectorClient(t, sel)

	const callers = 16
	ctx := WithPinSession(t.Context(), NewPinSession())
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := client.CallRaw(ctx, "eth_call", nil)
			errs <- err
		}()
	}
	select {
	case <-balancer.enter:
	case <-time.After(5 * time.Second):
		t.Fatal("no caller reached the first selection")
	}
	// 首次选点还卡在 Pick 里时，其他并发子调用都只能等会话的锁：此刻只发生过一次不带 Pin 的选点。
	if got := len(rec.pickList()); got != 1 {
		t.Fatalf("Select ran %d times while the first selection was still blocked, want 1", got)
	}
	close(balancer.release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent sub call failed: %v", err)
		}
	}
	// 整个会话只有一次不带 Pin 的首次选点，其余子调用都是带着 Pin 的快速路径，且全部固定到同一个节点。
	var unpinned, pinned int
	for _, pick := range rec.pickList() {
		switch pick.PinNodeID {
		case "":
			unpinned++
		case "n1":
			pinned++
		default:
			t.Fatalf("a sub call was pinned to %q, want n1", pick.PinNodeID)
		}
	}
	if unpinned != 1 || pinned != callers-1 {
		t.Fatalf("picks = %d unpinned / %d pinned to n1, want 1 / %d", unpinned, pinned, callers-1)
	}
	if hits1.Load() != callers || hits2.Load() != 0 {
		t.Fatalf("hits = n1:%d n2:%d, want every concurrent sub call on the node won by the first selection", hits1.Load(), hits2.Load())
	}
}

func TestPinSessionDirectModeRecordsTheDirectNode(t *testing.T) {
	server, _ := newEchoServer(t)
	client := mustClient(t, server)
	session := NewPinSession()
	if _, err := client.CallRaw(WithPinSession(t.Context(), session), "eth_call", nil); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	if session.NodeID() != directNodeID {
		t.Fatalf("direct mode session node = %q, want %q", session.NodeID(), directNodeID)
	}
}
