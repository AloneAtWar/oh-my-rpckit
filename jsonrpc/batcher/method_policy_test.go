package batcher

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// fullBlock 是按参数判定的方法策略：params 里带 true 的请求被认作重请求，绕过攒包。
func fullBlock(req *jsonrpc.NodeRequest) MethodPolicy {
	return MethodPolicy{Bypass: bytes.Contains(req.Requests[0].Params, []byte("true"))}
}

func TestRequestsBypassBatchingForListedMethodsAndParams(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
		// reqs 是并发发出的请求，写作 "method|params"；direct 是其中必须零等待直达底层传输的请求。
		reqs   []string
		direct []string
	}{
		{"exact methods", []Option{WithBypassMethods("a", "eth_sendRawTransaction")},
			[]string{"a|[]", "ab|[]", "A|[]", "eth_sendRawTransaction|[]", "eth_call|[]"},
			[]string{"a|[]", "eth_sendRawTransaction|[]"}},
		{"method prefixes", []Option{WithBypassMethodPrefixes("debug_", "trace_")},
			[]string{"debug_traceTransaction|[]", "trace_block|[]", "eth_blockNumber|[]", "xtrace_block|[]"},
			[]string{"debug_traceTransaction|[]", "trace_block|[]"}},
		{"params", []Option{WithMethodPolicy(fullBlock)},
			[]string{`eth_getBlockByNumber|["0x10",true]`, `eth_getBlockByNumber|["0x10",false]`},
			[]string{`eth_getBlockByNumber|["0x10",true]`}},
		{"lists and method policy together",
			[]Option{WithBypassMethods("a"), WithBypassMethodPrefixes("debug_"), WithMethodPolicy(fullBlock)},
			[]string{"a|[]", `eth_getBlockByNumber|["0x10",true]`, `eth_getBlockByNumber|["0x10",false]`, "debug_trace|[]"},
			[]string{"a|[]", `eth_getBlockByNumber|["0x10",true]`, "debug_trace|[]"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recorder{}
			hooks := &flushRecorder{}
			// 凑批等待很长：不绕过的请求会一直排队，直到各自的 ctx 超时。
			transport, err := New(rec, append(tt.opts, WithMaxWait(time.Hour), WithHooks(hooks.hook()))...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			reqs := requestsOf(testNode(t, "n"), tt.reqs)
			results := sendAllWithTimeout(transport, 150*time.Millisecond, reqs...)

			calls := rec.snapshot()
			if len(calls) != len(tt.direct) {
				t.Fatalf("the underlying transport got %d sends, want the %d direct ones", len(calls), len(tt.direct))
			}
			for i, text := range tt.reqs {
				// 直达的请求成功返回；排队等凑批的请求等不到刷出，直到 ctx 超时。
				if direct := slices.Contains(tt.direct, text); direct != (results[i].err == nil) {
					t.Errorf("request %q: err = %v, want direct = %v", text, results[i].err, direct)
				}
			}
			for _, call := range calls {
				// 直达的请求原样单发：单个 JSON 对象、原始 ID 与原始参数。
				if !slices.ContainsFunc(reqs, func(req *jsonrpc.NodeRequest) bool {
					return sentDirectly(call, req.Requests[0].ID) && call.wire[0].Method == req.Requests[0].Method
				}) {
					t.Errorf("a direct send was rewritten: %s", call.Body)
				}
			}
			if len(hooks.list()) != 0 {
				t.Errorf("bypassed requests must not produce flush events, got %+v", hooks.list())
			}
		})
	}
}

// queueStep 是一段确定性入队脚本里的一步：请求写作 "method|params"，带着它自己的方法策略。
type queueStep struct {
	policy MethodPolicy
	text   string
}

func TestAQueuedRequestNeverEndsUpInABatchAboveItsOwnLimit(t *testing.T) {
	sizeOf := func(text string) int {
		return newItem(requestsOf(testNode(t, "n"), []string{text})[0], limits{maxSize: 8}).size
	}
	loose := MethodPolicy{}
	tests := []struct {
		name string
		// steps 依次入队；want 是各个批次的 method，批内用 "+" 连接，最后一项是收尾取出的尾批。
		steps []queueStep
		want  []string
	}{
		{"a stricter request joins a looser queue",
			[]queueStep{{loose, "light_1|[]"}, {loose, "light_2|[]"}, {loose, "light_3|[]"},
				{MethodPolicy{MaxSize: 2}, "heavy_1|[1]"}, {MethodPolicy{MaxSize: 2}, "heavy_2|[2]"},
				{MethodPolicy{MaxSize: 2}, "heavy_3|[3]"}},
			[]string{"light_1+light_2+light_3", "heavy_1+heavy_2", "heavy_3"}},
		{"a stricter request is already in the queue",
			[]queueStep{{MethodPolicy{MaxSize: 4}, "heavy_1|[1]"}, {loose, "light_1|[]"}, {loose, "light_2|[]"},
				{loose, "light_3|[]"}, {loose, "light_4|[]"}, {loose, "light_5|[]"}},
			[]string{"heavy_1+light_1+light_2+light_3", "light_4+light_5"}},
		{"a stricter byte limit",
			[]queueStep{{loose, "light_1|[]"}, {loose, "light_2|[]"},
				{MethodPolicy{MaxBytes: 2*sizeOf("heavy_1|[1]") - 1}, "heavy_1|[1]"},
				{MethodPolicy{MaxBytes: 2*sizeOf("heavy_2|[2]") - 1}, "heavy_2|[2]"}},
			[]string{"light_1+light_2", "heavy_1", "heavy_2"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recorder{}
			// 等待时长拉满：脚本里只有条数与字节数会触发刷出，尾批由测试自己取出。
			transport, err := New(rec, WithMaxSize(8), WithMaxBytes(1<<20), WithMaxWait(time.Hour))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			node := testNode(t, "n")
			b, lims := &bucket{}, map[*item]limits{}
			var batches []*batch
			for _, step := range tt.steps {
				lim := resolveLimits(transport.defaults, step.policy)
				it := newItem(requestsOf(node, []string{step.text})[0], lim)
				lims[it] = lim
				batches = append(batches, transport.pushLocked(b, it, lim)...)
			}
			if tail := b.takeLocked(FlushByTimer); tail != nil {
				batches = append(batches, tail)
			}

			var got []string
			for _, bt := range batches {
				names := make([]string, 0, len(bt.items))
				for _, it := range bt.items {
					names = append(names, it.req.Requests[0].Method)
					if lim := lims[it]; len(bt.items) > lim.maxSize || bt.bytes > lim.maxBytes {
						t.Errorf("batch holding %s has %d items and %d bytes, above its own limit of %d and %d",
							it.req.Requests[0].Method, len(bt.items), bt.bytes, lim.maxSize, lim.maxBytes)
					}
				}
				got = append(got, strings.Join(names, "+"))
				transport.dispatch(bt)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("batches = %v, want %v", got, tt.want)
			}
			waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
		})
	}
}

func TestCancelingAStricterRequestLoosensTheQueueLimits(t *testing.T) {
	node := testNode(t, "n")
	sizeOf := func(text string) int {
		return newItem(requestsOf(node, []string{text})[0], limits{maxSize: 4}).size
	}
	tests := []struct {
		name   string
		strict MethodPolicy
	}{
		// 条数上限 3：它和一条普通请求（上限 4）还装得下同一批，被摘掉后却会把四条普通请求拆成 3 + 1。
		{"a stricter size cap", MethodPolicy{MaxSize: 3}},
		// 字节上限容得下「小上限请求 + 一条普通请求」，容不下两条普通请求。
		{"a stricter byte cap", MethodPolicy{MaxBytes: sizeOf("s|[]") + sizeOf("a|[1]") + 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recorder{}
			hooks := &flushRecorder{}
			// 节点的条数上限是 4、等待时长拉满：只有条数或字节数会触发刷出。
			transport := newObserved(t, rec, hooks, WithMaxSize(4), WithMaxWait(time.Hour),
				WithMethodPolicy(func(req *jsonrpc.NodeRequest) MethodPolicy {
					if req.Requests[0].Method == "s" {
						return tt.strict
					}
					return MethodPolicy{}
				}))
			strict := newRequest(node, 1, "s", "[]")
			others := requestsOf(node, []string{"a|[1]", "b|[2]", "c|[3]", "d|[4]"})

			// 小上限的请求先入队，把队列的生效上限拉低；随后一条普通请求入队，两者还装得下同一批。
			ctxStrict, cancelStrict := context.WithCancel(context.Background())
			joinStrict := startSends(ctxStrict, transport, strict)
			waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })
			joinA := startSends(context.Background(), transport, others[0])
			waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 2 })

			// 小上限的请求在刷出前取消：它的上限不再约束留在队列里的普通请求。
			cancelStrict()
			if oc := joinStrict()[0]; !errors.Is(oc.err, context.Canceled) {
				t.Fatalf("the stricter request ended with %v, want context.Canceled", oc.err)
			}
			waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })

			// 再来三条普通请求：四条凑成一批 4 条，没有被已取消请求的上限提前拆开。
			ctx, cancel := timedContext(5 * time.Second)
			defer cancel()
			rest := startSends(ctx, transport, others[1:]...)
			results := append(mustSucceed(t, tt.name, joinA()), mustSucceed(t, tt.name, rest())...)
			assertEchoed(t, tt.name, others, results)
			if calls := rec.snapshot(); len(calls) != 1 || len(calls[0].wire) != 4 {
				t.Fatalf("sends = %d, want the four remaining requests in a single batch of four", len(calls))
			}
			if events := hooks.list(); len(events) != 1 || events[0].Size != 4 || events[0].Reason != FlushBySize {
				t.Fatalf("flush events = %+v, want one size flush of four requests", events)
			}
			waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
		})
	}
}

func TestRemoveLockedRecomputesTheQueueLimits(t *testing.T) {
	rec := &recorder{}
	transport, err := New(rec)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	node := testNode(t, "n")
	request := func(text string) *jsonrpc.NodeRequest { return requestsOf(node, []string{text})[0] }
	loose := limits{maxSize: 5, maxBytes: 1 << 20, maxWait: time.Hour}
	tight := loose
	tight.maxSize, tight.maxBytes = 4, 200
	steps := []struct {
		lim  limits
		text string
	}{{tight, "a|[1]"}, {loose, "b|[2]"}, {tight, "c|[3]"}}
	b := &bucket{}
	for _, s := range steps {
		transport.pushLocked(b, newItem(request(s.text), s.lim), s.lim)
	}
	// 三条排队：上限取最紧的那条，定时器在等。
	a, second, c := b.pending[0], b.pending[1], b.pending[2]
	if len(b.pending) != 3 || b.queueMaxSize != 4 || b.queueMaxBytes != 200 || b.timer == nil {
		t.Fatalf("queue = %d items with limits (%d, %d) and timer %v, want three items limited by the stricter ones",
			len(b.pending), b.queueMaxSize, b.queueMaxBytes, b.timer)
	}
	total := b.pendingBytes

	// 不在队列里的项被摘除时什么也不变。
	b.removeLocked(newItem(request("orphan|[9]"), loose))
	if len(b.pending) != 3 || b.pendingBytes != total || b.queueMaxSize != 4 || b.queueMaxBytes != 200 {
		t.Fatalf("removing an absent request changed the queue: %d items, %d bytes, limits (%d, %d)",
			len(b.pending), b.pendingBytes, b.queueMaxSize, b.queueMaxBytes)
	}
	// 摘掉一条小上限的：另一条小上限的还在，队列仍按它切分。
	b.removeLocked(a)
	if len(b.pending) != 2 || b.pendingBytes != total-a.size || b.queueMaxSize != 4 || b.queueMaxBytes != 200 || b.timer == nil {
		t.Fatalf("after removing a: %d items, %d bytes, limits (%d, %d), timer %v", len(b.pending), b.pendingBytes, b.queueMaxSize, b.queueMaxBytes, b.timer)
	}
	// 最后一条小上限的也走了：上限放宽到剩余请求里最紧的那个，而不是卡在已被摘除的请求上。
	b.removeLocked(c)
	if len(b.pending) != 1 || b.pending[0] != second || b.pendingBytes != second.size || b.queueMaxSize != 5 || b.queueMaxBytes != 1<<20 {
		t.Fatalf("after removing c: %d items, %d bytes, limits (%d, %d), want only the loose request left with its own limits",
			len(b.pending), b.pendingBytes, b.queueMaxSize, b.queueMaxBytes)
	}
	if b.timer == nil {
		t.Fatal("the timer must keep waiting while a request is still queued")
	}
	// 摘空：定时器停掉，上限清零。
	b.removeLocked(second)
	if len(b.pending) != 0 || b.pendingBytes != 0 || b.queueMaxSize != 0 || b.queueMaxBytes != 0 || b.timer != nil {
		t.Fatalf("after emptying the queue: %d items, %d bytes, limits (%d, %d), timer %v, want all cleared",
			len(b.pending), b.pendingBytes, b.queueMaxSize, b.queueMaxBytes, b.timer)
	}
}

func TestAMethodCapHoldsUnderConcurrentMixedTraffic(t *testing.T) {
	const heavyMethod, heavyCap = "heavy_call", 4
	rec := &recorder{}
	transport, err := New(rec, WithMaxSize(32), WithMaxWait(time.Millisecond),
		WithMethodPolicy(func(req *jsonrpc.NodeRequest) MethodPolicy {
			if req.Requests[0].Method == heavyMethod {
				return MethodPolicy{MaxSize: heavyCap}
			}
			return MethodPolicy{}
		}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	node := testNode(t, "n")
	reqs := make([]*jsonrpc.NodeRequest, 0, 400)
	for i := range 400 {
		method := "light_call"
		if i%2 == 0 {
			method = heavyMethod
		}
		reqs = append(reqs, newRequest(node, int64(i), method, "[]"))
	}
	results := sendAll(transport, reqs...)

	for i, oc := range results {
		if got := resultOf(t, oc); string(got) != echoOf(reqs[i]) {
			t.Fatalf("request %d: result = %s, want %s", i, got, echoOf(reqs[i]))
		}
	}
	delivered := 0
	for _, call := range rec.snapshot() {
		delivered += len(call.wire)
		if slices.ContainsFunc(call.wire, func(w wireCall) bool { return w.Method == heavyMethod }) && len(call.wire) > heavyCap {
			t.Errorf("a batch holding a %s request carries %d requests, above the cap %d", heavyMethod, len(call.wire), heavyCap)
		}
	}
	if delivered != len(reqs) {
		t.Errorf("the underlying transport got %d requests, want %d", delivered, len(reqs))
	}
}
