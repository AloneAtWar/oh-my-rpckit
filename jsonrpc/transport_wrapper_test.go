package jsonrpc

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// sendTrace 记录一次调用依次经过的传输名，用来断言包裹的嵌套顺序。
type sendTrace struct {
	mu    sync.Mutex
	names []string
}

// wrap 返回给传输打上 name 标记的包裹函数：Send 先记下 name 再交给 next。
func (s *sendTrace) wrap(name string) func(NodeTransport) NodeTransport {
	return func(next NodeTransport) NodeTransport {
		return transportFunc(func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
			s.record(name)
			return next.Send(ctx, req)
		})
	}
}

// stub 返回记下 name 的桩传输，每个请求的应答回显其 id、result 固定为 "stub"；多个请求时应答数组。
func (s *sendTrace) stub(name string) NodeTransport {
	return transportFunc(func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
		s.record(name)
		responses := make([]string, 0, len(req.Requests))
		for _, wire := range req.Requests {
			responses = append(responses, `{"jsonrpc":"2.0","id":`+strconvItoa(wire.ID)+`,"result":"stub"}`)
		}
		body := strings.Join(responses, ",")
		if len(responses) > 1 {
			body = "[" + body + "]"
		}
		return okResponse(body), nil
	})
}

// record 把 name 追加到当前调用的轨迹里。
func (s *sendTrace) record(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.names = append(s.names, name)
}

// take 返回并清空至今的轨迹。
func (s *sendTrace) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := s.names
	s.names = nil
	return names
}

// hitCounter 是记录请求数的 RoundTripper，请求交给 next。
type hitCounter struct {
	next http.RoundTripper
	hits *atomic.Int32
}

// RoundTrip 计数后把请求交给 next。
func (c hitCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	c.hits.Add(1)
	return c.next.RoundTrip(r)
}

// filteringWrapper 返回一个传输包裹：它把请求交给底层传输，并为每一次尝试挂上 filter。微批攒包器
// 就是这样把「回灌给 Balancer 的结论」与「交给调用方的错误」分开的。
func filteringWrapper(filter func(selector.Outcome) selector.Outcome) func(NodeTransport) NodeTransport {
	return func(next NodeTransport) NodeTransport {
		return transportFunc(func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
			req.OutcomeFilter = filter
			return next.Send(ctx, req)
		})
	}
}

// rewrite 返回把 from 改记为 to 的回灌过滤器，其余结论原样放行；calls 记录调用次数。
func rewrite(from, to selector.Outcome, calls *atomic.Int32) func(selector.Outcome) selector.Outcome {
	return func(outcome selector.Outcome) selector.Outcome {
		calls.Add(1)
		if outcome == from {
			return to
		}
		return outcome
	}
}

// statusNodeWithRetryAfter 启动对每个请求都回 status 的节点服务端；retryAfter 为正数时带上 Retry-After
// 响应头。
func statusNodeWithRetryAfter(t *testing.T, id string, status, retryAfter int) selector.Node {
	t.Helper()
	return newNodeServer(t, id, func(w http.ResponseWriter, r *http.Request) {
		if decodeRequest(r) == nil {
			return
		}
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconvItoa(int64(retryAfter)))
		}
		w.WriteHeader(status)
	})
}

func TestNodeRequestCarriesTheClientVersion(t *testing.T) {
	var seen []Version
	trace := &sendTrace{}
	capture := transportFunc(func(_ context.Context, req *NodeRequest) (*NodeResponse, error) {
		seen = append(seen, req.Version)
		return trace.stub("capture").Send(t.Context(), req)
	})
	for _, tt := range []struct {
		name    string
		version Version
	}{
		{"default", Version20},
		{"json-rpc 1.0", Version10},
	} {
		client, err := NewClient("http://stub", WithNodeTransport(capture), WithVersion(tt.version))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
			t.Fatalf("CallRaw: %v", err)
		}
		if _, err := client.BatchRaw(t.Context(), []RawRequest{{Method: "a"}, {Method: "b"}}); err != nil {
			t.Fatalf("BatchRaw: %v", err)
		}
		if got := seen[len(seen)-2:]; got[0] != tt.version || got[1] != tt.version {
			t.Errorf("%s: the transport saw versions %q, want %q on the single and the batch request", tt.name, got, tt.version)
		}
	}
}

func TestOutcomeFilterRewritesOnlyTheOutcomeReportedToTheBalancer(t *testing.T) {
	tests := []struct {
		name string
		node selector.Node
		// status 是节点的 HTTP 状态码；wantKind / wantOutcome 是调用方拿到的真实结论。
		status      int
		wantKind    ErrorKind
		wantOutcome selector.Outcome
		wantWait    time.Duration
	}{
		{"503", statusNodeWithRetryAfter(t, "n1", http.StatusServiceUnavailable, 0), http.StatusServiceUnavailable,
			KindTransient, selector.OutcomeNodeError, 0},
		{"429", statusNodeWithRetryAfter(t, "n1", http.StatusTooManyRequests, 7), http.StatusTooManyRequests,
			KindRateLimited, selector.OutcomeRateLimited, 7 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// 对照：不挂过滤器时，回灌的是真实结论与冷却时长。
			controlSel, control := newRecordingSelector(t, tt.node)
			_ = callRawErr(t.Context(), mustSelectorClient(t, controlSel), "eth_blockNumber", nil)
			if dones := control.doneList(); len(dones) != 1 || dones[0].Outcome != tt.wantOutcome || dones[0].RetryAfter != tt.wantWait {
				t.Fatalf("without a filter dones = %+v, want %v after %s", dones, tt.wantOutcome, tt.wantWait)
			}

			sel, rec := newRecordingSelector(t, tt.node)
			var calls atomic.Int32
			client := mustSelectorClient(t, sel, WithTransportWrapper(filteringWrapper(rewrite(tt.wantOutcome, selector.OutcomeCanceled, &calls))))

			err := callRawErr(t.Context(), client, "eth_blockNumber", nil)
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != tt.status {
				t.Fatalf("error = %v, want the node's %d", err, tt.status)
			}
			classification := classificationOf(t, err)
			if classification.Kind != tt.wantKind || classification.Outcome != tt.wantOutcome || !classification.Retryable {
				t.Fatalf("the caller's classification = %+v, want the real verdict kept", classification)
			}
			if !IsRetryable(err) {
				t.Fatal("IsRetryable must read the caller's classification, not the filtered outcome")
			}
			// 回灌给 Balancer 的结论被改写为取消，冷却时长一并清零；DoneInfo.Err 仍是原始错误。
			dones := rec.doneList()
			if len(dones) != 1 || dones[0].Outcome != selector.OutcomeCanceled || dones[0].RetryAfter != 0 {
				t.Fatalf("dones = %+v, want one canceled report without RetryAfter", dones)
			}
			if !errors.As(dones[0].Err, &httpErr) || httpErr.StatusCode != tt.status {
				t.Fatalf("DoneInfo.Err = %v, want the original error kept", dones[0].Err)
			}
			if calls.Load() != 1 {
				t.Fatalf("the filter was called %d times, want exactly once for the attempt", calls.Load())
			}
		})
	}
}

func TestOutcomeFilterDoesNotChangeWhatFailoverSees(t *testing.T) {
	broken, hitsBroken := statusNode(t, "n1", http.StatusServiceUnavailable)
	healthy, hitsHealthy := staticNode(t, "n2", `"n2"`)
	sel, rec := newRecordingSelector(t, broken, healthy)
	var calls atomic.Int32
	client := mustSelectorClient(t, sel,
		WithTransportWrapper(filteringWrapper(rewrite(selector.OutcomeNodeError, selector.OutcomeCanceled, &calls))),
		WithMiddlewares(retryingFailover()),
	)

	resp, err := client.CallRaw(t.Context(), "eth_blockNumber", nil)
	if err != nil || string(resp.Result) != `"n2"` {
		t.Fatalf("CallRaw = (%+v, %v), want the healthy node's result", resp, err)
	}
	// 回灌：坏节点那一次被改记为取消；换节点重试照常发生。
	dones := rec.doneList()
	if len(dones) != 2 || dones[0].Outcome != selector.OutcomeCanceled || dones[1].Outcome != selector.OutcomeSuccess {
		t.Fatalf("dones = %+v, want canceled then success", dones)
	}
	if hitsBroken.Load() != 1 || hitsHealthy.Load() != 1 {
		t.Fatalf("hits = n1:%d n2:%d, want one attempt on each node", hitsBroken.Load(), hitsHealthy.Load())
	}
	if calls.Load() != 2 {
		t.Fatalf("the filter was called %d times, want once per attempt (two attempts)", calls.Load())
	}
}

func TestOutcomeFilterSeesInspectorVerdicts(t *testing.T) {
	// 节点对每个请求都回 result: null，ResultInspector 把它改判为可重试的缺数据。
	nullNode, _ := staticNode(t, "n1", "null")
	sel, rec := newRecordingSelector(t, nullNode)
	client := mustSelectorClient(t, sel,
		WithTransportWrapper(filteringWrapper(rewrite(selector.OutcomeDataUnavailable, selector.OutcomeCanceled, &atomic.Int32{}))),
		WithResultInspector(ResultInspectorFunc(func(_ InspectContext, resp RawResponse) InspectResult {
			if resp.IsNull() {
				return InspectResult{Err: NewClassifiedError(errors.New("null result"), DefaultClassification(KindDataUnavailable))}
			}
			return InspectResult{}
		})),
	)

	err := callRawErr(t.Context(), client, "getBlock", nil)
	classification := classificationOf(t, err)
	if classification.Kind != KindDataUnavailable || classification.Outcome != selector.OutcomeDataUnavailable || !classification.Retryable {
		t.Fatalf("the caller's classification = %+v, want the inspector's verdict kept", classification)
	}
	dones := rec.doneList()
	if len(dones) != 1 || dones[0].Outcome != selector.OutcomeCanceled {
		t.Fatalf("dones = %+v, want the inspector's outcome rewritten to canceled", dones)
	}
}

func TestOutcomeFilterAppliesToReducedBatchItemErrors(t *testing.T) {
	// 批次里第一项带 -32005（限流），第二项成功：回灌的结论是各项归并出来的限流。
	mixed := newNodeServer(t, "n1", func(w http.ResponseWriter, r *http.Request) {
		requests := decodeRequest(r)
		if len(requests) != 2 {
			http.Error(w, "want a batch of two", http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, []map[string]any{
			{"jsonrpc": "2.0", "id": requests[0].ID, "error": map[string]any{"code": -32005, "message": "rate limited"}},
			{"jsonrpc": "2.0", "id": requests[1].ID, "result": "ok"},
		})
	})
	sel, rec := newRecordingSelector(t, mixed)
	var calls atomic.Int32
	client := mustSelectorClient(t, sel,
		WithTransportWrapper(filteringWrapper(rewrite(selector.OutcomeRateLimited, selector.OutcomeCanceled, &calls))))

	elems := []BatchElem{{Method: "a"}, {Method: "b", Result: new(string)}}
	if err := client.Batch(t.Context(), elems); err != nil {
		t.Fatalf("Batch: %v", err)
	}
	// 单项错误的分类保持真实结论，不受过滤器影响。
	if elems[0].Error == nil {
		t.Fatal("the first element must carry the server's error")
	}
	classification := classificationOf(t, elems[0].Error)
	if classification.Kind != KindRateLimited || classification.Outcome != selector.OutcomeRateLimited || !classification.Retryable {
		t.Fatalf("element classification = %+v, want the real rate-limited verdict kept", classification)
	}
	decoded, ok := elems[1].Result.(*string)
	if elems[1].Error != nil || !ok || *decoded != "ok" {
		t.Fatalf("the second element = (%v, %v), want the decoded result", elems[1].Result, elems[1].Error)
	}
	dones := rec.doneList()
	if len(dones) != 1 || dones[0].Outcome != selector.OutcomeCanceled || calls.Load() != 1 {
		t.Fatalf("dones = %+v after %d filter calls, want the reduced outcome rewritten by one call", dones, calls.Load())
	}
}

func TestTransportWrapperNestsAroundTheInjectedTransport(t *testing.T) {
	tests := []struct {
		name string
		opts func(*sendTrace) []Option
	}{
		{"wrappers before the transport", func(s *sendTrace) []Option {
			return []Option{WithTransportWrapper(s.wrap("first")), WithTransportWrapper(s.wrap("second")), WithNodeTransport(s.stub("stub"))}
		}},
		{"wrappers after the transport", func(s *sendTrace) []Option {
			return []Option{WithNodeTransport(s.stub("stub")), WithTransportWrapper(s.wrap("first")), WithTransportWrapper(s.wrap("second"))}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trace := &sendTrace{}
			client, err := NewClient("logical", tt.opts(trace)...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			if _, err := client.CallRaw(t.Context(), "m", nil); err != nil {
				t.Fatalf("CallRaw: %v", err)
			}
			// 依次包裹：first 直接包住底层传输，second 包住 first 的结果，因此请求先经过 second。
			if got, want := trace.take(), []string{"second", "first", "stub"}; !slices.Equal(got, want) {
				t.Fatalf("the call went through %v, want %v", got, want)
			}
		})
	}
}

func TestTransportWrapperWrapsTheConfiguredHTTPTransport(t *testing.T) {
	server, _ := newEchoServer(t)
	tests := []struct {
		name string
		opts func(*http.Client, func(NodeTransport) NodeTransport) []Option
	}{
		{"wrapper before WithHTTPClient", func(httpClient *http.Client, wrap func(NodeTransport) NodeTransport) []Option {
			return []Option{WithMaxResponseBytes(1024), WithTransportWrapper(wrap), WithHTTPClient(httpClient)}
		}},
		{"wrapper after WithHTTPClient", func(httpClient *http.Client, wrap func(NodeTransport) NodeTransport) []Option {
			return []Option{WithTransportWrapper(wrap), WithMaxResponseBytes(1024), WithHTTPClient(httpClient)}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var hits atomic.Int32
			httpClient := &http.Client{Transport: hitCounter{next: http.DefaultTransport, hits: &hits}}
			var inner NodeTransport
			client, err := NewClient(server.URL, tt.opts(httpClient, func(next NodeTransport) NodeTransport {
				inner = next
				return next
			})...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
				t.Fatalf("CallRaw: %v", err)
			}
			// wrap 拿到的是客户端最终使用的默认传输：带着 WithHTTPClient 的连接池与 WithMaxResponseBytes 的上限。
			transport, ok := inner.(*httpNodeTransport)
			if !ok || transport.client != httpClient || transport.maxResponseBytes != 1024 {
				t.Fatalf("the wrapped transport = %#v, want the default HTTP transport built from the client's options", inner)
			}
			if hits.Load() != 1 {
				t.Fatalf("the configured http.Client handled %d requests, want 1", hits.Load())
			}
		})
	}
}

func TestTransportWrapperIgnoresNil(t *testing.T) {
	server, _ := newEchoServer(t)
	trace := &sendTrace{}
	client, err := NewClient(server.URL,
		Option(nil),
		WithTransportWrapper(nil),
		WithTransportWrapper(func(NodeTransport) NodeTransport { return nil }),
		WithTransportWrapper(trace.wrap("kept")),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := client.CallRaw(t.Context(), "eth_blockNumber", nil); err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	// nil 选项、nil 包裹函数与返回 nil 的包裹函数都被忽略，只有 kept 生效。
	if got, want := trace.take(), []string{"kept"}; !slices.Equal(got, want) {
		t.Fatalf("the call went through %v, want %v", got, want)
	}
}
