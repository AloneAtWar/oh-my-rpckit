package batcher

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// laneOf 给出测试里 method 所属的隔离通道。
func laneOf(method string) string {
	if strings.HasPrefix(method, "full_") {
		return "full_block"
	}
	return ""
}

func TestMethodPolicyLanesNeverShareABatch(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	// 凑批等待很长：只有同一个通道凑满两条才会刷出。
	transport, err := New(rec, WithMaxSize(2), WithMaxWait(time.Hour), WithHooks(hooks.hook()),
		WithMethodPolicy(func(req *jsonrpc.NodeRequest) MethodPolicy {
			if lane := laneOf(req.Requests[0].Method); lane != "" {
				return MethodPolicy{Lane: lane}
			}
			return MethodPolicy{}
		}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reqs := requestsOf(testNode(t, "n"), []string{"full_getBlock|[]", "eth_call|[]", "full_getBlock|[]", "eth_blockNumber|[]"})
	for i, oc := range sendAll(transport, reqs...) {
		if oc.err != nil {
			t.Fatalf("request %d: %v", i, oc.err)
		}
	}
	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("the underlying transport got %d sends, want one batch per lane", len(calls))
	}
	lanes := make([]string, 0, len(calls))
	for _, call := range calls {
		lane := laneOf(call.wire[0].Method)
		for _, w := range call.wire {
			if laneOf(w.Method) != lane {
				t.Fatalf("a batch mixes lanes: %+v", call.wire)
			}
		}
		lanes = append(lanes, lane)
	}
	slices.Sort(lanes)
	if !slices.Equal(lanes, []string{"", "full_block"}) {
		t.Fatalf("batches were sent on lanes %q, want one default batch and one full_block batch", lanes)
	}
	for _, event := range hooks.list() {
		if event.Size != 2 || event.Reason != FlushBySize {
			t.Errorf("flush event = %+v, want two requests flushed by size", event)
		}
	}
}

func TestNodePolicyFuncDecidesPerNode(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	// 默认策略很宽松：是否攒包、上限多大完全由 fn 按节点决定。
	transport, err := New(rec, WithMaxSize(100), WithMaxWait(time.Hour), WithHooks(hooks.hook()),
		WithNodePolicy(func(node selector.Node) NodePolicy {
			switch node.ID() {
			case "strict":
				return NodePolicy{SupportsBatch: true, MaxSize: 2, MaxBytes: 1 << 10, MaxWait: time.Millisecond}
			case "plain":
				return NodePolicy{SupportsBatch: false}
			default:
				// fn 里同样可以组合 Metadata 标签。
				return ResolveNodePolicyFromMetadata(node, DefaultNodePolicy())
			}
		}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mustSucceed := func(reqs ...*jsonrpc.NodeRequest) {
		t.Helper()
		for i, oc := range sendAll(transport, reqs...) {
			if oc.err != nil {
				t.Fatalf("request %d: %v", i, oc.err)
			}
		}
	}
	sent := func() int { return len(rec.snapshot()) }
	flushes := func() int { return len(hooks.list()) }

	// strict：两条即刷，用的是 fn 给的条数上限而不是默认的 100。
	before := flushes()
	mustSucceed(requestsOf(testNode(t, "strict"), []string{"a|[]", "b|[]"})...)
	if calls := rec.snapshot(); len(calls) != 1 || len(calls[0].wire) != 2 {
		t.Fatalf("strict node: sends = %d, want one batch of two", len(calls))
	}
	if hooks.list()[before].Reason != FlushBySize {
		t.Fatalf("strict node flushed by %s, want size", hooks.list()[before].Reason)
	}

	// strict 的字节上限只有 1 KiB：超过它的单条请求原样直达，不产生刷出事件。
	before, sentBefore := flushes(), sent()
	big := newRequest(testNode(t, "strict"), 7, "big", `"`+strings.Repeat("x", 2048)+`"`)
	mustSucceed(big)
	if calls := rec.snapshot()[sentBefore:]; len(calls) != 1 || !sentDirectly(calls[0], 7) || flushes() != before {
		t.Fatalf("an oversized request on the strict node was not passed through unchanged: %+v", rec.snapshot()[sentBefore:])
	}

	// plain：节点策略说不攒包，每条原样直达（两条并发，到达顺序不定）。
	sentBefore = sent()
	mustSucceed(requestsOf(testNode(t, "plain"), []string{"a|[]", "b|[]"})...)
	calls := rec.snapshot()[sentBefore:]
	direct := 0
	for _, call := range calls {
		if sentDirectly(call, 100) || sentDirectly(call, 101) {
			direct++
		}
	}
	if len(calls) != 2 || direct != 2 {
		t.Fatalf("plain node: sends = %d direct = %d, want two direct ones", len(calls), direct)
	}

	// tagged：fn 读了 Metadata，batch_max_size=3 让三条凑成一批。
	sentBefore = sent()
	mustSucceed(requestsOf(testNode(t, "tagged", selector.WithMetadata(map[string]string{"batch_max_size": "3"})),
		[]string{"a|[]", "b|[]", "c|[]"})...)
	if calls := rec.snapshot()[sentBefore:]; len(calls) != 1 || len(calls[0].wire) != 3 {
		t.Fatalf("tagged node: sends = %d, want one batch of three", len(calls))
	}
}

func TestANodePolicyWithNoWaitFlushesEveryEnqueue(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	// 节点策略先让请求耐心排队，随后改成不等凑批：fn 的返回值按原值生效，MaxWait 为 0 时不等待、入队即刷。
	var wait atomic.Int64
	wait.Store(int64(time.Hour))
	transport, err := New(rec, WithHooks(hooks.hook()), WithNodePolicy(func(selector.Node) NodePolicy {
		return NodePolicy{SupportsBatch: true, MaxSize: 10, MaxBytes: 1024, MaxWait: time.Duration(wait.Load())}
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]", "c|[3]", "d|[4]", "e|[5]"})

	// 前两条照常排队，等一个小时的定时器。
	joinA := startSends(context.Background(), transport, reqs[0])
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })
	joinB := startSends(context.Background(), transport, reqs[1])
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 2 })
	// 随后到来的请求不等凑批：排队的两条连同它自己立刻整批刷出，不等定时器。
	wait.Store(0)
	joinC := startSends(context.Background(), transport, reqs[2])
	results := append(mustSucceed(t, "no wait", joinA()), mustSucceed(t, "no wait", joinB())...)
	assertEchoed(t, "no wait", reqs[:3], append(results, mustSucceed(t, "no wait", joinC())...))
	if calls := rec.snapshot(); len(calls) != 1 || len(calls[0].wire) != 3 {
		t.Fatalf("sends = %d, want the two queued requests and the impatient one in a single batch", len(calls))
	}

	// 之后每一条都是单条入队即刷出：原样单发，同样不等待（两条并发，到达顺序不定）。
	rest := mustSucceed(t, "no wait", sendAll(transport, reqs[3:]...))
	assertEchoed(t, "no wait", reqs[3:], rest)
	calls := rec.snapshot()
	direct := 0
	for _, call := range calls[1:] {
		if sentDirectly(call, reqs[3].Requests[0].ID) || sentDirectly(call, reqs[4].Requests[0].ID) {
			direct++
		}
	}
	if len(calls) != 3 || direct != 2 {
		t.Fatalf("sends = %d direct = %d, want the two impatient requests passed through one by one", len(calls), direct)
	}
	events := hooks.list()
	if len(events) != 3 || events[0].Size != 3 || events[1].Size != 1 || events[2].Size != 1 {
		t.Fatalf("flush events = %+v, want one flush of three followed by two single flushes", events)
	}
	for i, event := range events {
		if event.Reason != FlushByTimer {
			t.Errorf("flush %d was caused by %s, want the zero wait reported as a timer flush", i, event.Reason)
		}
	}
	// 没有定时器留下来：分桶在最后一批结束后立即回收。
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestANodePolicyWithNoByteCapDisablesBatching(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	// 字节上限不为正数：按原值生效，等效关闭攒包。
	transport, err := New(rec, WithHooks(hooks.hook()), WithNodePolicy(func(selector.Node) NodePolicy {
		return NodePolicy{SupportsBatch: true, MaxSize: 10, MaxBytes: 0, MaxWait: time.Hour}
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]", "c|[3]"})
	// 在算分桶键之前就已经绕过，请求根本不进分桶。
	for _, req := range reqs {
		if _, ok := transport.plan(req); ok {
			t.Fatalf("request %s would join a bucket although the node has no byte cap", req.Requests[0].Method)
		}
	}
	assertEchoed(t, "no byte cap", reqs, mustSucceed(t, "no byte cap", sendAll(transport, reqs...)))
	// 三条并发到达的请求各自原样单发：零等待透传，不产生刷出事件，也不建分桶。
	calls := rec.snapshot()
	direct := 0
	for _, call := range calls {
		for _, req := range reqs {
			if sentDirectly(call, req.Requests[0].ID) {
				direct++
			}
		}
	}
	if len(calls) != 3 || direct != 3 {
		t.Fatalf("sends = %d direct = %d, want each request passed through unchanged", len(calls), direct)
	}
	if events := hooks.list(); len(events) != 0 {
		t.Fatalf("flush events = %+v, want none for a node without batching", events)
	}
	if transport.bucketCount() != 0 {
		t.Fatalf("bucketCount() = %d, want 0: bypassed requests never join a bucket", transport.bucketCount())
	}
}

func TestWithMicroBatcherWrapsTheClientTransport(t *testing.T) {
	orders := []struct {
		name  string
		order func(stub jsonrpc.NodeTransport, batch jsonrpc.Option) []jsonrpc.Option
	}{
		{"micro batcher before the stub", func(stub jsonrpc.NodeTransport, batch jsonrpc.Option) []jsonrpc.Option {
			return []jsonrpc.Option{batch, jsonrpc.WithNodeTransport(stub)}
		}},
		{"micro batcher after the stub", func(stub jsonrpc.NodeTransport, batch jsonrpc.Option) []jsonrpc.Option {
			return []jsonrpc.Option{jsonrpc.WithNodeTransport(stub), batch}
		}},
	}
	for _, tt := range orders {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recorder{}
			client, err := jsonrpc.NewClient("http://stub",
				tt.order(rec, WithMicroBatcher(WithMaxSize(2), WithMaxWait(time.Second)))...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			// 两个并发的 CallRaw 合成一次发送，各自拿回自己的结果。
			results := make([]jsonrpc.RawResponse, 2)
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i := range results {
				wg.Add(1)
				go func() {
					defer wg.Done()
					results[i], errs[i] = client.CallRaw(t.Context(), "eth_blockNumber", json.RawMessage(fmt.Sprintf("[%d]", i)))
				}()
			}
			wg.Wait()
			calls := rec.snapshot()
			if len(calls) != 1 || len(calls[0].wire) != 2 || calls[0].Body[0] != '[' {
				t.Fatalf("the client's transport got %+v, want one JSON array carrying both requests", calls)
			}
			for i := range results {
				if errs[i] != nil || string(results[i].Result) != fmt.Sprintf(`"eth_blockNumber|[%d]"`, i) {
					t.Errorf("call %d = (%+v, %v), want its own echoed result", i, results[i], errs[i])
				}
			}
		})
	}
}
