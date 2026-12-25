package selector

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSelectWithoutBalancerReturnsExplicitError(t *testing.T) {
	selector := NewDefaultSelector(nil)
	node, done, err := selector.Select(context.Background())
	if !errors.Is(err, errNilBalancer) {
		t.Fatalf("Select without a balancer error = %v, want errNilBalancer", err)
	}
	// 缺少 Balancer 是配置错误，不能被误判成「暂时没有可用节点」。
	if errors.Is(err, ErrNoAvailable) {
		t.Fatal("a missing balancer must not match ErrNoAvailable")
	}
	if node != nil || done != nil {
		t.Fatalf("Select without a balancer = (%v, %t), want (nil, nil)", node, done != nil)
	}

	// 零值 DefaultSelector 行为一致，Apply 与 Report 不 panic。
	var zero DefaultSelector
	if _, _, err := zero.Select(context.Background()); !errors.Is(err, errNilBalancer) {
		t.Fatalf("zero DefaultSelector.Select error = %v, want errNilBalancer", err)
	}
	zero.Apply([]Node{mustNode(t, "n1")})
	zero.Report(context.Background(), "n1", "op", DoneInfo{})
}

func TestNewDefaultSelectorCopiesDefaultOptions(t *testing.T) {
	opts := []SelectOption{WithOperation("original"), nil}
	stub := &balancerStub{}
	selector := NewDefaultSelector(stub, opts...)
	selector.Apply(nodesByIDs(t, "n1"))
	opts[0] = WithOperation("mutated")

	if _, _, err := selector.Select(context.Background()); err != nil {
		t.Fatalf("Select error = %v", err)
	}
	if got := stub.onlyCall(t).req.Operation; got != "original" {
		t.Fatalf("Operation = %q after mutating the input slice, want %q", got, "original")
	}
	if got := len(selector.defaultOpts); got != 1 {
		t.Fatalf("selector kept %d default options, want 1 (nil dropped)", got)
	}
}

func TestDefaultBuilderBuildsAnIndependentSelectorPerCall(t *testing.T) {
	builder := &builderStub{}
	factory := &DefaultBuilder{
		Balancer:       builder,
		DefaultOptions: []SelectOption{WithOperation("op"), nil},
	}
	var typed Builder = factory
	first := typed.Build().(*DefaultSelector)
	second := typed.Build().(*DefaultSelector)

	if builder.builds != 2 || len(builder.products) != 2 {
		t.Fatalf("BalancerBuilder.Build was called %d times and produced %d balancers, want 2 and 2", builder.builds, len(builder.products))
	}
	if first == second || first.balancer != builder.products[0] || second.balancer != builder.products[1] {
		t.Fatalf("selectors share state: %p/%p with balancers %p/%p", first, second, first.balancer, second.balancer)
	}

	// 构造时拷贝并过滤了默认选项；之后修改 builder 不影响已构造的选择器。
	factory.DefaultOptions[0] = WithOperation("changed")
	for i, selector := range []*DefaultSelector{first, second} {
		selector.Apply(nodesByIDs(t, "n1"))
		if _, _, err := selector.Select(context.Background()); err != nil {
			t.Fatalf("selector %d: Select error = %v", i, err)
		}
		if got := builder.products[i].onlyCall(t).req.Operation; got != "op" {
			t.Errorf("selector %d: Operation = %q, want %q", i, got, "op")
		}
	}
}

func TestDefaultBuilderWithoutBalancerDefersTheErrorToSelect(t *testing.T) {
	builders := map[string]*DefaultBuilder{
		"nil BalancerBuilder":   {},
		"builder returning nil": {Balancer: balancerBuilderFunc(func() Balancer { return nil })},
	}
	for name, builder := range builders {
		selector := builder.Build()
		if selector == nil {
			t.Fatalf("%s: Build() = nil selector", name)
		}
		if _, _, err := selector.Select(context.Background()); !errors.Is(err, errNilBalancer) {
			t.Errorf("%s: Select error = %v, want errNilBalancer instead of a panic", name, err)
		}
	}
}

func TestApplyFiltersNilNodesAndDeduplicatesByIDKeepingLastWrite(t *testing.T) {
	selector, stub := newRecordingSelector(t, nil)
	first := mustNode(t, "n1", WithVersion("first"))
	second := mustNode(t, "n2")
	last := mustNode(t, "n1", WithVersion("last"))
	selector.Apply([]Node{first, nil, second, last, nil})

	if _, _, err := selector.Select(context.Background()); err != nil {
		t.Fatalf("Select error = %v", err)
	}
	call := stub.onlyCall(t)
	// nil 被丢弃，重复 ID 收敛成一个，取后写者，先出现的位置保留。
	if got := nodeIDs(call.candidates); !slices.Equal(got, []string{"n1", "n2"}) {
		t.Fatalf("pool = %v, want nil dropped and duplicates collapsed to [n1 n2]", got)
	}
	if call.candidates[0] != last || call.candidates[0].Version() != "last" {
		t.Fatalf("node n1 has version %q, want the last write (version %q)", call.candidates[0].Version(), "last")
	}

	// Pin 按 ID 命中的同样是后写者。
	stub.calls = nil
	node, _, err := selector.Select(context.Background(), WithPin("n1"))
	if err != nil || node != last {
		t.Fatalf("pinned Select got (%v, %v), want the last write of n1", node, err)
	}
	if got := nodeIDs(stub.onlyCall(t).candidates); !slices.Equal(got, []string{"n1"}) {
		t.Fatalf("pinned candidates = %v, want only [n1]", got)
	}
}

func TestApplyForwardsAnIndependentCopyToRebalancerBalancer(t *testing.T) {
	stub := &balancerStub{}
	spy := &applySpy{}
	selector := NewDefaultSelector(&rebalancingBalancer{balancerStub: stub, applySpy: spy})
	nodes := nodesByIDs(t, "n1", "n2")

	selector.Apply(nodes)

	// 同步转发：Apply 返回时 Balancer 已经收到一份与入参相同的拷贝。
	if len(spy.applies) != 1 {
		t.Fatalf("balancer received %d Apply calls, want 1", len(spy.applies))
	}
	forwarded := spy.applies[0]
	if !slices.Equal(forwarded, nodes) {
		t.Fatalf("forwarded %v, want %v", nodeIDs(forwarded), nodeIDs(nodes))
	}
	if sharesFirstElement(forwarded, nodes) {
		t.Fatal("the balancer received the caller's slice; it must get its own copy")
	}

	// 调用方之后改写入参、Balancer 原地改写它收到的副本，都不影响快照。
	nodes[0] = nil
	forwarded[1] = nil
	if _, _, err := selector.Select(context.Background()); err != nil {
		t.Fatalf("Select error = %v", err)
	}
	if got := nodeIDs(stub.onlyCall(t).candidates); !slices.Equal(got, []string{"n1", "n2"}) {
		t.Fatalf("pool after in-place writes = %v, want an intact [n1 n2]", got)
	}
}

func TestApplySerializesWritesAndForwardsInOrder(t *testing.T) {
	var inside atomic.Int32
	entered := make(chan string, 2)
	release := make(chan struct{})
	blocked := applyFunc(func(nodes []Node) {
		if depth := inside.Add(1); depth != 1 {
			t.Errorf("%d Apply calls are inside the balancer at once, want 1", depth)
		}
		entered <- nodes[0].ID()
		<-release
		inside.Add(-1)
	})
	stub := &balancerStub{}
	selector := NewDefaultSelector(&applyFuncBalancer{balancerStub: stub, applyFunc: blocked})
	first, second := nodesByIDs(t, "n1"), nodesByIDs(t, "n2")

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		selector.Apply(first)
	}()
	if id := <-entered; id != "n1" {
		t.Fatalf("the first Apply forwarded %q, want n1", id)
	}

	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		selector.Apply(second)
	}()
	// 第一次 Apply 仍停在 Balancer 内部时，第二次不得进入 Balancer。
	time.Sleep(50 * time.Millisecond)
	select {
	case id := <-entered:
		t.Fatalf("the second Apply forwarded %q while the first was still inside the balancer", id)
	default:
	}
	close(release)
	if id := <-entered; id != "n2" {
		t.Fatalf("after the release the second Apply forwarded %q, want n2", id)
	}
	<-firstDone
	<-secondDone

	// 快照与最后一次转发一致。
	if _, _, err := selector.Select(context.Background()); err != nil {
		t.Fatalf("Select error = %v", err)
	}
	if got := nodeIDs(stub.onlyCall(t).candidates); !slices.Equal(got, []string{"n2"}) {
		t.Fatalf("pool = %v, want the last Apply [n2]", got)
	}
}

func TestSelectReportsWhyNoNodeIsAvailable(t *testing.T) {
	pool := nodesByIDs(t, "n1", "n2", "n3")
	all := []string{"n1", "n2", "n3"}
	cooldown := &UnavailableError{Reason: ReasonRateLimited, RetryAfter: 3 * time.Second, Detail: "429 from every node"}
	hasID := func(id string) NodeFilter { return FilterFunc(func(n Node) bool { return n.ID() == id }) }
	hasAnyID := func(ids ...string) NodeFilter {
		return FilterFunc(func(n Node) bool { return slices.Contains(ids, n.ID()) })
	}
	tests := []struct {
		name       string
		nodes      []Node
		opts       []SelectOption
		pickErr    error
		wantIDs    []string          // Balancer 看到的候选集；nil 表示不应调用 Balancer
		wantReason UnavailableReason // 期望结构化原因
		wantRetry  time.Duration     // 透传的 RetryAfter
		wantDetail string            // 透传的 Detail
		wantErrIs  error             // 与可用性无关、应原样返回的错误
	}{
		{name: "pool never applied", wantReason: ReasonEmptyPool},
		{name: "pool applied empty", nodes: []Node{}, wantReason: ReasonEmptyPool},
		{name: "all excluded", nodes: pool, opts: []SelectOption{WithExclude(all...)}, wantReason: ReasonAllExcluded},
		{name: "all filtered", nodes: pool, opts: []SelectOption{WithFilter(hasID("other"))}, wantReason: ReasonAllFiltered},
		{
			name:       "exclude then filter empties the pool",
			nodes:      pool,
			opts:       []SelectOption{WithExclude("n2", "n3"), WithFilter(hasID("n2"))},
			wantReason: ReasonAllFiltered,
		},
		{
			name:       "second filter empties the pool",
			nodes:      pool,
			opts:       []SelectOption{WithFilter(hasID("n3"), hasID("n1"))},
			wantReason: ReasonAllFiltered,
		},
		{name: "exclude narrows the candidates", nodes: pool, opts: []SelectOption{WithExclude("n2")}, wantIDs: []string{"n1", "n3"}},
		{name: "filters narrow the candidates step by step", nodes: pool, opts: []SelectOption{WithFilter(hasAnyID("n2", "n3"), hasID("n3"))}, wantIDs: []string{"n3"}},
		{name: "nothing to narrow passes the whole pool", nodes: pool, wantIDs: all},
		{
			name:       "balancer reports rate limiting",
			nodes:      pool,
			pickErr:    cooldown,
			wantIDs:    all,
			wantReason: ReasonRateLimited,
			wantRetry:  3 * time.Second,
			wantDetail: "429 from every node",
		},
		{
			name:       "balancer reports an open circuit",
			nodes:      pool,
			pickErr:    &UnavailableError{Reason: ReasonCircuitOpen},
			wantIDs:    all,
			wantReason: ReasonCircuitOpen,
		},
		{name: "balancer error unrelated to availability", nodes: pool, pickErr: errPlumber, wantIDs: all, wantErrIs: errPlumber},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &balancerStub{err: tt.pickErr}
			selector := NewDefaultSelector(stub)
			selector.Apply(tt.nodes)

			node, done, err := selector.Select(context.Background(), tt.opts...)

			if tt.wantIDs == nil {
				if len(stub.calls) != 0 {
					t.Fatalf("balancer got %d Pick calls, want none", len(stub.calls))
				}
				if node != nil || done != nil {
					t.Fatalf("Select = (%v, %t) with an error, want (nil, nil)", node, done != nil)
				}
				if !errors.Is(err, ErrNoAvailable) {
					t.Fatalf("Select error = %v, want it to match ErrNoAvailable", err)
				}
				if errors.Is(err, ErrPinnedNodeUnavailable) {
					t.Fatalf("Select error = %v; a plain select must not carry the pin sentinel", err)
				}
				var uerr *UnavailableError
				if !errors.As(err, &uerr) || uerr.Reason != tt.wantReason {
					t.Fatalf("Select error = %v, want reason %s", err, tt.wantReason)
				}
				// 选择器自己产生的错误不带明细与冷却时长。
				if uerr.Detail != "" || uerr.RetryAfter != 0 {
					t.Fatalf("reason %s carries detail %q and retry after %s, want both empty", uerr.Reason, uerr.Detail, uerr.RetryAfter)
				}
				return
			}
			if len(stub.calls) != 1 {
				t.Fatalf("balancer got %d Pick calls, want exactly 1", len(stub.calls))
			}
			if got := nodeIDs(stub.calls[0].candidates); !slices.Equal(got, tt.wantIDs) {
				t.Fatalf("candidates = %v, want %v", got, tt.wantIDs)
			}
			if tt.pickErr == nil {
				if err != nil || node == nil || done == nil {
					t.Fatalf("Select = (%v, %t, %v), want a node with a done func", node, done != nil, err)
				}
				return
			}
			// Balancer 的错误原样返回：不重新包装，原因、RetryAfter 与 Detail 全部保留。
			if err != tt.pickErr {
				t.Fatalf("Select error = %v, want the balancer's own error %v", err, tt.pickErr)
			}
			if tt.wantErrIs != nil && !errors.Is(err, tt.wantErrIs) {
				t.Fatalf("Select error = %v, want it to match %v", err, tt.wantErrIs)
			}
			if errors.Is(err, ErrPinnedNodeUnavailable) {
				t.Fatalf("Select error = %v; a plain select must not carry the pin sentinel", err)
			}
			if tt.wantReason != 0 {
				var uerr *UnavailableError
				if !errors.As(err, &uerr) || uerr.Reason != tt.wantReason || uerr.RetryAfter != tt.wantRetry || uerr.Detail != tt.wantDetail {
					t.Fatalf("reason = (%d, %s, %q), want (%s, %s, %q)", uerr.Reason, uerr.RetryAfter, uerr.Detail, tt.wantReason, tt.wantRetry, tt.wantDetail)
				}
			}
		})
	}
}

func TestSelectPinnedNodeReportsEveryRejection(t *testing.T) {
	two := nodesByIDs(t, "n1", "n2")
	cooldown := &UnavailableError{Reason: ReasonRateLimited, RetryAfter: 5 * time.Second, Detail: "cooling down"}
	alreadyWrapped := fmt.Errorf("%w: %w", ErrPinnedNodeUnavailable, cooldown)
	keepN1 := FilterFunc(func(n Node) bool { return n.ID() == "n1" })
	tests := []struct {
		name       string
		nodes      []Node
		opts       []SelectOption
		pickErr    error
		wantID     string            // 成功时选中的节点；为空表示期望失败
		wantCands  []string          // Balancer 看到的候选集；为空表示不应调用 Balancer
		wantReason UnavailableReason // 期望随错误返回的结构化原因
		wantRetry  time.Duration
		wantDetail string
		wantMsg    string // 错误文本必须包含的片段
		wantErr    error  // 应原样返回的错误
	}{
		{name: "empty pool", opts: []SelectOption{WithPin("n1")}, wantReason: ReasonEmptyPool},
		{name: "node not in pool", nodes: two, opts: []SelectOption{WithPin("n3")}, wantMsg: `node "n3" not found`},
		{name: "pinned node excluded", nodes: two, opts: []SelectOption{WithPin("n1"), WithExclude("n1")}, wantReason: ReasonAllExcluded},
		{name: "pinned node filtered out", nodes: two, opts: []SelectOption{WithPin("n2"), WithFilter(keepN1)}, wantReason: ReasonAllFiltered},
		{
			name:       "balancer rejects the pinned node",
			nodes:      two,
			opts:       []SelectOption{WithPin("n1")},
			pickErr:    cooldown,
			wantCands:  []string{"n1"},
			wantReason: ReasonRateLimited,
			wantRetry:  5 * time.Second,
			wantDetail: "cooling down",
		},
		{
			name:      "balancer error already carries the pin sentinel",
			nodes:     two,
			opts:      []SelectOption{WithPin("n1")},
			pickErr:   alreadyWrapped,
			wantCands: []string{"n1"},
			wantErr:   alreadyWrapped,
		},
		{
			name:      "excluding other nodes keeps the pinned one",
			nodes:     two,
			opts:      []SelectOption{WithPin("n2"), WithExclude("n1", "n3")},
			wantID:    "n2",
			wantCands: []string{"n2"},
		},
		{
			name:      "filter keeping the pinned node",
			nodes:     two,
			opts:      []SelectOption{WithPin("n1"), WithFilter(keepN1)},
			wantID:    "n1",
			wantCands: []string{"n1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &balancerStub{err: tt.pickErr}
			selector := NewDefaultSelector(stub)
			selector.Apply(tt.nodes)

			node, done, err := selector.Select(context.Background(), tt.opts...)

			if err == nil {
				if tt.wantID == "" {
					t.Fatalf("Select succeeded with %q, want an error", node.ID())
				}
				if node.ID() != tt.wantID || done == nil {
					t.Fatalf("Select = (%q, %t), want node %s with a done func", node.ID(), done != nil, tt.wantID)
				}
				call := stub.onlyCall(t)
				if call.req.PinNodeID != tt.wantID {
					t.Errorf("Pick saw PinNodeID %q, want %q", call.req.PinNodeID, tt.wantID)
				}
				if got := nodeIDs(call.candidates); !slices.Equal(got, tt.wantCands) {
					t.Errorf("Pick saw candidates %v, want %v", got, tt.wantCands)
				}
				return
			}

			// 任何拦截都带 Pin 哨兵，且不返回节点与 done。
			if !errors.Is(err, ErrPinnedNodeUnavailable) {
				t.Fatalf("Select error = %v, want it to match ErrPinnedNodeUnavailable", err)
			}
			if node != nil || done != nil {
				t.Fatalf("Select = (%v, %t) with an error, want (nil, nil)", node, done != nil)
			}
			if tt.wantMsg != "" && !strings.Contains(err.Error(), tt.wantMsg) {
				t.Fatalf("Select error = %q, want it to contain %q", err, tt.wantMsg)
			}
			if tt.wantCands == nil && len(stub.calls) != 0 {
				t.Fatalf("balancer got %d Pick calls, want none", len(stub.calls))
			}
			if tt.wantCands != nil {
				call := stub.onlyCall(t)
				if call.req.PinNodeID == "" || !slices.Equal(nodeIDs(call.candidates), tt.wantCands) {
					t.Fatalf("Pick saw (%q, %v), want the pinned single candidate %v", call.req.PinNodeID, nodeIDs(call.candidates), tt.wantCands)
				}
			}
			if tt.wantErr != nil {
				// 已带 Pin 哨兵的错误原样返回，不重复包装。
				if err != tt.wantErr {
					t.Fatalf("Select error = %v, want the balancer's own error %v", err, tt.wantErr)
				}
				if got := strings.Count(err.Error(), ErrPinnedNodeUnavailable.Error()); got != 1 {
					t.Fatalf("error mentions the pin sentinel %d times, want 1: %v", got, err)
				}
				return
			}
			var uerr *UnavailableError
			if tt.wantReason == 0 {
				// 不在池中与可用性无关：既不匹配 ErrNoAvailable，也没有结构化原因。
				if errors.Is(err, ErrNoAvailable) || errors.As(err, &uerr) {
					t.Fatalf("Select error = %v; a missing node must not look like ErrNoAvailable", err)
				}
				return
			}
			// 其余拦截同时命中 ErrPinnedNodeUnavailable 与 ErrNoAvailable，并保留结构与冷却信息。
			if !errors.Is(err, ErrNoAvailable) {
				t.Fatalf("Select error = %v, want it to also match ErrNoAvailable", err)
			}
			if !errors.As(err, &uerr) || uerr.Reason != tt.wantReason || uerr.RetryAfter != tt.wantRetry || uerr.Detail != tt.wantDetail {
				t.Fatalf("Select error = %v, want reason %s, retry after %s, detail %q", err, tt.wantReason, tt.wantRetry, tt.wantDetail)
			}
		})
	}
}

func TestSelectPassesContextAndRequestToFilters(t *testing.T) {
	type traceKey struct{}
	marker := context.WithValue(context.Background(), traceKey{}, "trace-7")
	var seenCtx context.Context
	var seenReq PickRequest
	spy := func(ctx context.Context, req PickRequest, nodes []Node) []Node {
		seenCtx, seenReq = ctx, req
		return nodes
	}
	selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1", "n2"))

	if _, _, err := selector.Select(marker, WithOperation("eth_getBlockByNumber"), WithFilter(spy)); err != nil {
		t.Fatalf("Select error = %v", err)
	}
	if seenCtx != marker {
		t.Fatalf("filter saw ctx %v, want the caller's context", seenCtx)
	}
	if seenReq.Operation != "eth_getBlockByNumber" {
		t.Fatalf("filter saw Operation %q, want %q", seenReq.Operation, "eth_getBlockByNumber")
	}
	if call := stub.onlyCall(t); call.ctx != marker || call.req.Operation != "eth_getBlockByNumber" {
		t.Fatalf("balancer saw (%v, %q), want the caller's context and request", call.ctx, call.req.Operation)
	}
}

func TestSelectStopsRunningFiltersOnceCandidatesAreEmpty(t *testing.T) {
	var log []string
	drops := func(_ context.Context, _ PickRequest, _ []Node) []Node {
		log = append(log, "drop")
		return nil
	}
	selector, _ := newRecordingSelector(t, nodesByIDs(t, "n1"))

	_, _, err := selector.Select(context.Background(), WithFilter(drops, markerFilter(&log, "skipped")))
	if got := unavailableReason(t, err); got != ReasonAllFiltered {
		t.Fatalf("reason = %s, want %s", got, ReasonAllFiltered)
	}
	if got := []string{"drop"}; !slices.Equal(log, got) {
		t.Fatalf("filters ran %v, want %v: later filters are skipped once the pool is empty", log, got)
	}
}

func TestSelectDoesNotExposeSnapshotArrayToFilters(t *testing.T) {
	// 一个不守约定、原地改写候选切片的过滤器。
	corrupt := func(_ context.Context, _ PickRequest, nodes []Node) []Node {
		for i := range nodes {
			nodes[i] = nil
		}
		return nodes
	}
	tests := []struct {
		name string
		opts []SelectOption
	}{
		{name: "filter only", opts: []SelectOption{WithFilter(corrupt)}},
		{name: "non-matching exclude then filter", opts: []SelectOption{WithExclude("other"), WithFilter(corrupt)}},
		{name: "matching exclude then filter", opts: []SelectOption{WithExclude("n3"), WithFilter(corrupt)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &balancerStub{}
			selector := NewDefaultSelector(stub)
			selector.Apply(nodesByIDs(t, "n1", "n2", "n3"))

			if _, _, err := selector.Select(context.Background(), tt.opts...); err != nil {
				t.Fatalf("Select with the corrupting filter error = %v", err)
			}

			// 快照没有被污染：去掉过滤器后仍能看到完整节点池。
			node, _, err := selector.Select(context.Background())
			if err != nil || node == nil || node.ID() != "n1" {
				t.Fatalf("plain Select = (%v, %v), want n1 from an intact pool", node, err)
			}
			if got := nodeIDs(stub.calls[1].candidates); !slices.Equal(got, []string{"n1", "n2", "n3"}) {
				t.Fatalf("pool = %v after the filter ran in place, want an intact [n1 n2 n3]", got)
			}
		})
	}
}

func TestSelectReturnsBalancerDoneFuncUnwrapped(t *testing.T) {
	var infos []DoneInfo
	want := DoneFunc(func(_ context.Context, info DoneInfo) {
		infos = append(infos, info)
	})
	stub := &balancerStub{done: want}
	selector := NewDefaultSelector(stub)
	selector.Apply(nodesByIDs(t, "n1"))

	_, done, err := selector.Select(context.Background())
	if err != nil {
		t.Fatalf("Select error = %v", err)
	}
	if done == nil {
		t.Fatal("Select returned a nil DoneFunc")
	}
	if reflect.ValueOf(done).Pointer() != reflect.ValueOf(want).Pointer() {
		t.Fatal("Select wrapped the balancer's DoneFunc; it must return the very same function")
	}

	// 没有 sync.Once 包装，也没有自动计时：调用方传什么，Balancer 收到什么。
	done(context.Background(), DoneInfo{Outcome: OutcomeSuccess})
	done(context.Background(), DoneInfo{Outcome: OutcomeNodeError})
	if len(infos) != 2 {
		t.Fatalf("the balancer's DoneFunc ran %d times for 2 calls, want 2", len(infos))
	}
	for i, want := range []Outcome{OutcomeSuccess, OutcomeNodeError} {
		if got := infos[i]; got.Outcome != want || got.Duration != 0 {
			t.Errorf("call %d delivered (%s, %s), want (%s, 0s)", i, got.Outcome, got.Duration, want)
		}
	}
}

func TestSelectWritesSelectedNodeIntoPeerContext(t *testing.T) {
	selector, _ := newRecordingSelector(t, nodesByIDs(t, "n1", "n2"))
	peer := &Peer{}
	ctx := NewPeerContext(context.Background(), peer)

	node, _, err := selector.Select(ctx, WithPin("n2"))
	if err != nil || node.ID() != "n2" || peer.Node() != node {
		t.Fatalf("pinned Select = (%v, %v) with peer %v, want n2 written into the peer", node, err, peer.Node())
	}
	node, _, err = selector.Select(ctx)
	if err != nil || node.ID() != "n1" || peer.Node() != node {
		t.Fatalf("plain Select = (%v, %v) with peer %v, want n1 written into the peer", node, err, peer.Node())
	}

	// 选点失败不改写 Peer。
	keep := mustNode(t, "keep")
	peer.SetNode(keep)
	if _, _, err := selector.Select(ctx, WithPin("missing")); err == nil {
		t.Fatal("pinned Select on a missing node succeeded, want an error")
	}
	if got := peer.Node(); got != keep {
		t.Fatalf("peer = %v after a failed select, want the untouched %v", got, keep)
	}

	// ctx 里的 *Peer 为 nil 或没有 Peer 时正常工作。
	nilPeer := context.WithValue(context.Background(), peerKey{}, (*Peer)(nil))
	if _, _, err := selector.Select(nilPeer); err != nil {
		t.Fatalf("Select with a nil peer error = %v", err)
	}
	if _, _, err := selector.Select(context.Background()); err != nil {
		t.Fatalf("Select without a peer error = %v", err)
	}
}

func TestReportDelegatesOnlyToBalancerImplementingReporter(t *testing.T) {
	info := DoneInfo{
		Err:        errPlumber,
		Outcome:    OutcomeRateLimited,
		RetryAfter: time.Second,
		Attrs:      NewAttrs(keyRank.Value(3)),
	}
	ctx := context.Background()

	// 实现 Reporter 的 Balancer 原样收到全部参数。
	spy := &reportSpy{}
	var reporter Reporter = NewDefaultSelector(&reportingBalancer{balancerStub: &balancerStub{}, reportSpy: spy})
	reporter.Report(ctx, "n1", "eth_blockNumber", info)
	if len(spy.reports) != 1 {
		t.Fatalf("balancer received %d Report calls, want 1", len(spy.reports))
	}
	got := spy.reports[0]
	if got.ctx != ctx || got.nodeID != "n1" || got.op != "eth_blockNumber" {
		t.Fatalf("balancer received (%v, %q, %q), want the forwarded arguments", got.ctx, got.nodeID, got.op)
	}
	if got.info.Outcome != OutcomeRateLimited || got.info.RetryAfter != time.Second || !errors.Is(got.info.Err, errPlumber) {
		t.Fatalf("balancer received %+v, want the forwarded DoneInfo", got.info)
	}
	assertAttr(t, got.info.Attrs, keyRank, 3)

	// 未实现 Reporter 的 Balancer：no-op，不 panic，也不会误触发 Pick。
	stub := &balancerStub{}
	NewDefaultSelector(stub).Report(ctx, "n1", "op", info)
	if len(stub.calls) != 0 {
		t.Fatalf("balancer got %d Pick calls from Report, want none", len(stub.calls))
	}
	// Balancer 为 nil 时同样是 no-op。
	NewDefaultSelector(nil).Report(ctx, "n1", "op", info)
}

// invariantBalancer 是并发安全的 Balancer + Rebalancer + Reporter。Pick 校验候选集的不变量，
// Apply 像不守约定的实现那样原地改写收到的切片，违例通过 errInvariant 暴露给测试。
type invariantBalancer struct {
	known  map[string]bool
	picks  atomic.Int64
	events atomic.Int64
}

var errInvariant = errors.New("candidate invariant violated")

// Pick 校验候选集并返回第一个候选。
func (b *invariantBalancer) Pick(ctx context.Context, req PickRequest, nodes []Node) (Node, DoneFunc, error) {
	b.picks.Add(1)
	if ctx == nil || !uniqueKnownNodes(b.known, nodes) {
		return nil, nil, errInvariant
	}
	if req.PinNodeID != "" && (len(nodes) != 1 || nodes[0].ID() != req.PinNodeID) {
		return nil, nil, errInvariant
	}
	return nodes[0], noopDone, nil
}

// Apply 原地改写收到的节点副本；选择器必须转发拷贝而不是快照本身。
func (b *invariantBalancer) Apply(nodes []Node) {
	b.events.Add(1)
	for i := range nodes {
		nodes[i] = nil
	}
}

// Report 统计带外回灌次数。
func (b *invariantBalancer) Report(ctx context.Context, nodeID, op string, info DoneInfo) {
	b.events.Add(1)
}

func TestDefaultSelectorConcurrentApplySelectAndReport(t *testing.T) {
	knownIDs := []string{"n1", "n2", "n3", "n4", "n5", "n6"}
	known := make(map[string]bool, len(knownIDs))
	for _, id := range knownIDs {
		known[id] = true
	}
	full := nodesByIDs(t, knownIDs...)
	pools := [][]Node{
		full,
		nodesByIDs(t, "n1", "n2", "n3"),
		{full[4], nil, full[5], full[4]},
		{},
		nil,
		{full[1], full[2]},
	}
	balancer := &invariantBalancer{known: known}
	selector := NewDefaultSelector(balancer)
	base := WithContextOptions(context.Background(), WithOperation("concurrent"))

	// 成功时必须拿到已知节点与 done；失败只可能是两个哨兵之一，或候选集违例（单独计数）。
	var violations atomic.Int64
	check := func(node Node, done DoneFunc, err error) {
		t.Helper()
		if err == nil {
			if node == nil || done == nil || !known[node.ID()] {
				t.Errorf("Select = (%v, %t), want a known node with a done func", node, done != nil)
			}
			return
		}
		if node != nil || done != nil {
			t.Errorf("Select = (%v, %t) with error %v, want (nil, nil)", node, done != nil, err)
		}
		switch {
		case errors.Is(err, errInvariant):
			violations.Add(1)
		case errors.Is(err, ErrNoAvailable), errors.Is(err, ErrPinnedNodeUnavailable):
		default:
			t.Errorf("Select error = %v, want ErrNoAvailable, ErrPinnedNodeUnavailable or an invariant error", err)
		}
	}

	var wg sync.WaitGroup
	start := func(body func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body()
		}()
	}
	for writer := range 4 {
		start(func() {
			for i := range 400 {
				selector.Apply(pools[(i+writer)%len(pools)])
			}
		})
	}
	for reader := range 8 {
		start(func() {
			for i := range 400 {
				id := knownIDs[(i+reader)%len(knownIDs)]
				ctx, opts := base, []SelectOption(nil)
				switch (i + reader) % 4 {
				case 1: // 软 Pin
					opts = []SelectOption{WithPin(id)}
				case 2: // Context 透传 Exclude + 显式过滤器
					other := knownIDs[(i+1)%len(knownIDs)]
					ctx = WithContextOptions(base, WithExclude(id))
					opts = []SelectOption{WithFilter(PreferFilter(func(n Node) bool { return n.ID() != other }))}
				case 3: // 独立 Peer + 显式 Exclude
					ctx = NewPeerContext(base, &Peer{})
					opts = []SelectOption{WithExclude(id, knownIDs[(i+3)%len(knownIDs)])}
				}
				node, done, err := selector.Select(ctx, opts...)
				check(node, done, err)
			}
		})
	}
	for prober := range 4 {
		start(func() {
			for i := range 400 {
				selector.Report(base, knownIDs[(i+prober)%len(knownIDs)], "probe", DoneInfo{Outcome: OutcomeSuccess})
			}
		})
	}
	wg.Wait()

	if got := balancer.picks.Load(); got == 0 {
		t.Fatal("no Pick call reached the balancer; the test did not exercise Select")
	}
	if got, want := balancer.events.Load(), int64(4*400+4*400); got != want {
		t.Fatalf("balancer received %d Apply/Report events, want %d", got, want)
	}
	if got := violations.Load(); got != 0 {
		t.Fatalf("%d picks saw nil, unknown, duplicate or non-pinned candidates", got)
	}
}

// uniqueKnownNodes 报告 nodes 是否非空、不含 nil、没有重复且全部属于已知节点。
func uniqueKnownNodes(known map[string]bool, nodes []Node) bool {
	seen := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if node == nil || !known[node.ID()] || seen[node.ID()] {
			return false
		}
		seen[node.ID()] = true
	}
	return len(seen) > 0
}
