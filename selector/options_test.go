package selector

import (
	"context"
	"slices"
	"sync"
	"testing"
)

func TestWithContextOptionsReturnsOriginalContextWhenNothingIsValid(t *testing.T) {
	ctx := context.Background()
	if got := WithContextOptions(ctx); got != ctx {
		t.Fatal("WithContextOptions() returned a new context, want ctx itself")
	}
	if got := WithContextOptions(ctx, nil, nil); got != ctx {
		t.Fatal("WithContextOptions(ctx, nil, nil) returned a new context, want ctx itself")
	}

	// ctx 为 nil 时得到一个可用的 Background context。
	got := WithContextOptions(nil)
	if got == nil || got.Err() != nil || got.Value(selectOptionsKey{}) != nil {
		t.Fatalf("WithContextOptions(nil) = %v, want an empty context.Background()", got)
	}
}

func TestContextOptionsAppendAfterParentWithoutSharingStorage(t *testing.T) {
	parent := WithContextOptions(context.Background(), WithOperation("parent"))
	child := WithContextOptions(parent, WithOperation("child"), WithExclude("n2"))
	sibling := WithContextOptions(parent, WithOperation("sibling"))

	// 父 context 存储的选项没有被派生改写，也没有留下可供原地追加的剩余容量。
	parentStored, _ := parent.Value(selectOptionsKey{}).([]SelectOption)
	childStored, _ := child.Value(selectOptionsKey{}).([]SelectOption)
	if len(parentStored) != 1 || cap(parentStored) != 1 {
		t.Fatalf("parent stores %d options with cap %d, want 1/1", len(parentStored), cap(parentStored))
	}
	if len(childStored) != 3 || cap(childStored) != 3 {
		t.Fatalf("child stores %d options with cap %d, want 3/3", len(childStored), cap(childStored))
	}
	if &parentStored[0] == &childStored[0] {
		t.Fatal("child options share the parent's backing array")
	}

	// 派生之后父 context 的行为不变，兄弟 context 互不影响。
	selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1", "n2", "n3"))
	steps := []struct {
		ctx     context.Context
		wantOp  string
		wantIDs []string
	}{
		{parent, "parent", []string{"n1", "n2", "n3"}},
		{child, "child", []string{"n1", "n3"}},
		{sibling, "sibling", []string{"n1", "n2", "n3"}},
		{parent, "parent", []string{"n1", "n2", "n3"}},
	}
	for i, step := range steps {
		if _, _, err := selector.Select(step.ctx); err != nil {
			t.Fatalf("step %d: Select error = %v", i, err)
		}
		call := stub.calls[i]
		if call.req.Operation != step.wantOp {
			t.Errorf("step %d: Operation = %q, want %q", i, call.req.Operation, step.wantOp)
		}
		if got := nodeIDs(call.candidates); !slices.Equal(got, step.wantIDs) {
			t.Errorf("step %d: candidates = %v, want %v", i, got, step.wantIDs)
		}
	}
}

func TestSelectMergesOptionsAcrossThreeLayers(t *testing.T) {
	var log []string
	selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1", "n2", "n3"),
		WithOperation("default-op"),
		WithExclude("default-exclude"),
		WithFilter(markerFilter(&log, "default")),
		WithAttr(keyRank, 1),
		WithAttr(keyLabel, "default"),
	)
	ctx := WithContextOptions(context.Background(),
		WithOperation("context-op"),
		WithExclude("context-exclude"),
		WithFilter(markerFilter(&log, "context")),
		WithAttr(keyRank, 2),
	)

	node, done, err := selector.Select(ctx,
		WithOperation("explicit-op"),
		WithExclude("explicit-exclude"),
		WithFilter(markerFilter(&log, "explicit")),
		WithAttr(keyLabel, "explicit"),
	)
	if err != nil || node == nil || done == nil {
		t.Fatalf("Select = (%v, %t, %v), want a node with a done func", node, done != nil, err)
	}

	req := stub.onlyCall(t).req
	// Operation：显式 > Context > 全局默认。
	if req.Operation != "explicit-op" {
		t.Errorf("Operation = %q, want %q", req.Operation, "explicit-op")
	}
	// Exclude：三层按顺序追加。
	wantExclude := []string{"default-exclude", "context-exclude", "explicit-exclude"}
	if !slices.Equal(req.Exclude, wantExclude) {
		t.Errorf("Exclude = %v, want %v", req.Exclude, wantExclude)
	}
	// NodeFilter：三层按顺序追加并依次执行。
	wantLog := []string{"default", "context", "explicit"}
	if !slices.Equal(log, wantLog) {
		t.Errorf("filters ran in order %v, want %v", log, wantLog)
	}
	// Attrs：按键覆盖，未被覆盖的键保留。
	assertAttr(t, req.Attrs, keyRank, 2)
	assertAttr(t, req.Attrs, keyLabel, "explicit")
	assertAttrMissing(t, req.Attrs, keyArchive)
}

func TestContextOptionsInnerLayerOverridesOuterLayer(t *testing.T) {
	outer := WithContextOptions(context.Background(), WithOperation("outer"), WithExclude("n1"))
	inner := WithContextOptions(outer, WithOperation("inner"), WithExclude("n2"))
	selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1", "n2", "n3"))

	check := func(step int, ctx context.Context, wantOp string, wantExclude []string) {
		if _, _, err := selector.Select(ctx); err != nil {
			t.Fatalf("step %d: Select error = %v", step, err)
		}
		req := stub.calls[step].req
		if req.Operation != wantOp || !slices.Equal(req.Exclude, wantExclude) {
			t.Errorf("step %d: got (%q, %v), want (%q, %v)", step, req.Operation, req.Exclude, wantOp, wantExclude)
		}
	}
	check(0, outer, "outer", []string{"n1"})
	check(1, inner, "inner", []string{"n1", "n2"})
	check(2, outer, "outer", []string{"n1"})
}

func TestSelectOperationOverwritesAcrossLayers(t *testing.T) {
	op := func(value string) []SelectOption { return []SelectOption{WithOperation(value)} }
	tests := []struct {
		name     string
		defaults []SelectOption
		context  []SelectOption
		explicit []SelectOption
		want     string
	}{
		{name: "only the default", defaults: op("default"), want: "default"},
		{name: "context overrides the default", defaults: op("default"), context: op("context"), want: "context"},
		{name: "explicit overrides context and default", defaults: op("default"), context: op("context"), explicit: op("explicit"), want: "explicit"},
		{name: "explicit empty clears the inherited value", defaults: op("default"), context: op("context"), explicit: op("")},
		{name: "context empty clears the default", defaults: op("default"), context: op("")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1"), tt.defaults...)
			ctx := context.Background()
			if tt.context != nil {
				ctx = WithContextOptions(ctx, tt.context...)
			}
			if _, _, err := selector.Select(ctx, tt.explicit...); err != nil {
				t.Fatalf("Select error = %v", err)
			}
			if got := stub.onlyCall(t).req.Operation; got != tt.want {
				t.Fatalf("Operation = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSelectPinInheritsFromLowerPriorityLayersAndCanBeCleared(t *testing.T) {
	// 全局默认的 Pin 被继承。
	selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1", "n2", "n3"), WithPin("n1"))
	node, _, err := selector.Select(context.Background())
	if err != nil || node.ID() != "n1" {
		t.Fatalf("Select got (%v, %v), want the default pinned node n1", node, err)
	}
	if req := stub.onlyCall(t).req; req.PinNodeID != "n1" {
		t.Fatalf("PinNodeID = %q, want n1", req.PinNodeID)
	}

	// Context 的 Pin 覆盖全局默认，显式的 Pin 再覆盖 Context。
	ctx := WithContextOptions(context.Background(), WithPin("n2"))
	for i, want := range []string{"n2", "n3"} {
		var opts []SelectOption
		if i == 1 {
			opts = []SelectOption{WithPin(want)}
		}
		node, _, err = selector.Select(ctx, opts...)
		if err != nil || node.ID() != want {
			t.Fatalf("step %d: Select got (%v, %v), want the pinned node %s", i, node, err, want)
		}
		if got := nodeIDs(stub.calls[i+1].candidates); !slices.Equal(got, []string{want}) {
			t.Fatalf("step %d: candidates = %v, want only [%s]", i, got, want)
		}
	}

	// 显式 WithPin("") 清除继承的 Pin，回到候选集为整个节点池的常规选点。
	if _, _, err = selector.Select(ctx, WithPin("")); err != nil {
		t.Fatalf("Select with WithPin(\"\") error = %v", err)
	}
	call := stub.calls[3]
	if call.req.PinNodeID != "" {
		t.Fatalf("PinNodeID = %q after WithPin(\"\"), want it cleared", call.req.PinNodeID)
	}
	if got := nodeIDs(call.candidates); !slices.Equal(got, []string{"n1", "n2", "n3"}) {
		t.Fatalf("candidates after WithPin(\"\") = %v, want the whole pool", got)
	}
}

func TestSelectOptionBuildersSanitizeInput(t *testing.T) {
	keep := FilterFunc(func(Node) bool { return true })
	resolved := NewDefaultSelector(nil).resolveOptions(context.Background(), []SelectOption{
		nil,
		WithExclude("a", "", "b", ""),
		WithFilter(nil, keep, nil),
		WithAttr(AttrKey[int]{}, 1),
		WithAttrs(Attr{}, Attr{val: "orphan"}),
	})
	if want := []string{"a", "b"}; !slices.Equal(resolved.exclude, want) {
		t.Errorf("exclude = %v, want %v (empty IDs dropped)", resolved.exclude, want)
	}
	if len(resolved.filters) != 1 || resolved.filters[0] == nil {
		t.Errorf("filters = %v, want exactly the one non-nil filter", resolved.filters)
	}
	// 零值键与无键的 Attr 被丢弃。
	if got := resolved.attrs.Len(); got != 0 {
		t.Errorf("attrs = %v, want none", resolved.attrs.entries)
	}
	if resolved.operation != "" || resolved.pinNodeID != "" {
		t.Errorf("operation/pin = %q/%q, want empty", resolved.operation, resolved.pinNodeID)
	}

	// 有效属性正常追加。
	withAttrs := NewDefaultSelector(nil).resolveOptions(context.Background(), []SelectOption{
		WithAttrs(keyRank.Value(3)), WithAttr(keyLabel, "x"),
	})
	assertAttr(t, withAttrs.attrs, keyRank, 3)
	assertAttr(t, withAttrs.attrs, keyLabel, "x")
}

func TestSelectAcceptsNilContextAndNilOptions(t *testing.T) {
	selector, stub := newRecordingSelector(t, nodesByIDs(t, "n1", "n2"))
	node, done, err := selector.Select(nil, nil, WithOperation("op"), nil)
	if err != nil || node == nil || done == nil {
		t.Fatalf("Select = (%v, %t, %v), want a node with a done func", node, done != nil, err)
	}
	call := stub.onlyCall(t)
	if call.ctx == nil || call.ctx.Err() != nil || call.ctx.Value(selectOptionsKey{}) != nil {
		t.Fatalf("balancer got ctx %v, want a live context.Background()", call.ctx)
	}
	if call.req.Operation != "op" {
		t.Fatalf("Operation = %q, want %q", call.req.Operation, "op")
	}
}

func TestContextOptionsSharedByConcurrentHedgeBranches(t *testing.T) {
	parent := WithContextOptions(context.Background(), WithOperation("hedge"), WithExclude("n3"))
	pick := balancerFunc(func(_ context.Context, req PickRequest, nodes []Node) (Node, DoneFunc, error) {
		wantExclude, wantIDs := []string{"n3"}, []string{"n1", "n2"}
		// 奇数 rank 的分支额外排除了 n2。
		if rank, ok := GetAttr(req.Attrs, keyRank); ok && rank%2 == 1 {
			wantExclude, wantIDs = []string{"n3", "n2"}, []string{"n1"}
		}
		if req.Operation != "hedge" {
			t.Errorf("Operation = %q, want %q", req.Operation, "hedge")
		}
		if !slices.Equal(req.Exclude, wantExclude) {
			t.Errorf("Exclude = %v, want %v", req.Exclude, wantExclude)
		}
		if got := nodeIDs(nodes); !slices.Equal(got, wantIDs) {
			t.Errorf("candidates = %v, want %v", got, wantIDs)
		}
		return nodes[0], noopDone, nil
	})
	selector := NewDefaultSelector(pick)
	selector.Apply(nodesByIDs(t, "n1", "n2", "n3"))

	var wg sync.WaitGroup
	for branch := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 300 {
				// 奇数分支不断从同一个父 context 派生带新选项的子 context，偶数分支直接用父 context 选点。
				ctx := parent
				if branch%2 == 1 {
					ctx = WithContextOptions(parent, WithAttr(keyRank, 2*i+1), WithExclude("n2"))
				}
				node, done, err := selector.Select(ctx)
				if err != nil || node == nil || done == nil {
					t.Errorf("branch %d: Select = (%v, %t, %v), want a node with a done func", branch, node, done != nil, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestContextPinNodeIDResolvesTransparentOptions(t *testing.T) {
	// nil ctx 与没有透传选项的 ctx 都返回空串。
	if got := ContextPinNodeID(nil); got != "" {
		t.Fatalf("ContextPinNodeID(nil) = %q, want empty", got)
	}
	if got := ContextPinNodeID(context.Background()); got != "" {
		t.Fatalf("ContextPinNodeID(Background) = %q, want empty", got)
	}

	// 只透传了非 Pin 选项时返回空串；nil 选项被忽略。
	plain := WithContextOptions(context.Background(), WithOperation("op"), WithExclude("n1"), nil)
	if got := ContextPinNodeID(plain); got != "" {
		t.Fatalf("ContextPinNodeID = %q without any WithPin, want empty", got)
	}

	// 后应用的 WithPin 覆盖先应用的。
	pinned := WithContextOptions(plain, WithPin("n1"))
	pinned = WithContextOptions(pinned, WithPin("n2"), WithPin("n3"))
	if got := ContextPinNodeID(pinned); got != "n3" {
		t.Fatalf("ContextPinNodeID = %q, want n3 (last WithPin wins)", got)
	}

	// 显式 WithPin("") 清除继承的 Pin，且不改写父 context。
	cleared := WithContextOptions(pinned, WithPin(""))
	if got := ContextPinNodeID(cleared); got != "" {
		t.Fatalf("ContextPinNodeID = %q after WithPin(\"\"), want empty", got)
	}
	if got := ContextPinNodeID(pinned); got != "n3" {
		t.Fatalf("ContextPinNodeID(parent) = %q after deriving a cleared child, want n3", got)
	}
}

func TestContextPinNodeIDIgnoresSelectorDefaultPin(t *testing.T) {
	// 全局默认的 Pin 让 Select 固定打到 n1，但它不在 ctx 上，ContextPinNodeID 看不到。
	selector, _ := newRecordingSelector(t, nodesByIDs(t, "n1", "n2"), WithPin("n1"))
	ctx := context.Background()
	if got := ContextPinNodeID(ctx); got != "" {
		t.Fatalf("ContextPinNodeID = %q, want empty for a selector-level default pin", got)
	}
	node, _, err := selector.Select(ctx)
	if err != nil || node.ID() != "n1" {
		t.Fatalf("Select got (%v, %v), want the default pinned node n1", node, err)
	}
}

func TestPinGuardMarksContextAsPinned(t *testing.T) {
	if IsPinnedContext(nil) || IsPinnedContext(context.Background()) {
		t.Fatal("a nil or plain context must not be pinned")
	}

	// 守卫不携带节点 ID；nil ctx 回退到 context.Background()。
	guarded := WithPinGuard(nil)
	if guarded == nil || guarded.Err() != nil {
		t.Fatal("WithPinGuard(nil) must return a usable context.Background()")
	}
	if !IsPinnedContext(guarded) || ContextPinNodeID(guarded) != "" {
		t.Fatalf("guarded context: IsPinnedContext=%t pin=%q, want true with an empty node ID", IsPinnedContext(guarded), ContextPinNodeID(guarded))
	}

	// 守卫随 WithContextOptions 派生保留；显式 Pin 的 ID 可读出。
	derived := WithContextOptions(guarded, WithPin("n1"))
	if !IsPinnedContext(derived) || ContextPinNodeID(derived) != "n1" {
		t.Fatalf("derived context: IsPinnedContext=%t pin=%q, want true and n1", IsPinnedContext(derived), ContextPinNodeID(derived))
	}

	// 清除节点 ID 后守卫仍在，仍然算 Pin 会话。
	cleared := WithContextOptions(derived, WithPin(""))
	if !IsPinnedContext(cleared) || ContextPinNodeID(cleared) != "" {
		t.Fatalf("cleared context: IsPinnedContext=%t pin=%q, want the guard to survive", IsPinnedContext(cleared), ContextPinNodeID(cleared))
	}

	// 只有显式 Pin、没有守卫的 context 也算 Pin。
	if !IsPinnedContext(WithContextOptions(context.Background(), WithPin("n2"))) {
		t.Fatal("a context with an explicit pin must be pinned")
	}
}

func TestPinContextHelpersSharedByConcurrentBranches(t *testing.T) {
	parent := WithContextOptions(WithPinGuard(context.Background()), WithOperation("hedge"), WithPin("n1"))
	var wg sync.WaitGroup
	for branch := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 300 {
				// 奇数分支派生清除 Pin 的子 context，偶数分支直接读父 context，结果互不影响。
				ctx, wantPin := parent, "n1"
				if branch%2 == 1 {
					ctx, wantPin = WithContextOptions(parent, WithExclude("n2"), WithPin("")), ""
				}
				if got := ContextPinNodeID(ctx); got != wantPin {
					t.Errorf("branch %d: ContextPinNodeID = %q, want %q", branch, got, wantPin)
					return
				}
				if !IsPinnedContext(ctx) {
					t.Errorf("branch %d: the pin guard must keep derived contexts pinned", branch)
					return
				}
			}
		}()
	}
	wg.Wait()
}
