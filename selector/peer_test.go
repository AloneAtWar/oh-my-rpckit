package selector

import (
	"context"
	"sync"
	"testing"
)

// altNode 是与 *staticNode 不同的 Node 实现，用来验证 Peer 能在不同具体类型之间切换。
type altNode struct {
	Node
	id string
}

func (n altNode) ID() string {
	return n.id
}

func TestPeerZeroValueAndNilPointerReadAsEmpty(t *testing.T) {
	var peer Peer
	if got := peer.Node(); got != nil {
		t.Fatalf("zero Peer.Node() = %v, want nil", got)
	}
	var absent *Peer
	if got := absent.Node(); got != nil {
		t.Fatalf("nil *Peer.Node() = %v, want nil", got)
	}

	// 对 nil *Peer 调用 SetNode、对从未设置的 Peer 清空，都不 panic 且保持为空。
	absent.SetNode(mustNode(t, "n1"))
	peer.SetNode(nil)
	if got := peer.Node(); got != nil {
		t.Fatalf("Node() after clearing an empty peer = %v, want nil", got)
	}
}

func TestPeerSetNodeAndClear(t *testing.T) {
	var peer Peer
	first, second := mustNode(t, "first"), mustNode(t, "second")

	peer.SetNode(first)
	if got := peer.Node(); got != first {
		t.Fatalf("Node() = %v, want the first node", got)
	}
	peer.SetNode(second)
	if got := peer.Node(); got != second {
		t.Fatalf("Node() = %v, want the second node", got)
	}
	peer.SetNode(nil)
	if got := peer.Node(); got != nil {
		t.Fatalf("Node() after SetNode(nil) = %v, want nil", got)
	}
	peer.SetNode(first)
	if got := peer.Node(); got != first {
		t.Fatalf("Node() after re-setting = %v, want the first node again", got)
	}
}

func TestPeerSwitchesBetweenConcreteNodeTypes(t *testing.T) {
	var peer Peer
	// 一个是指针实现，一个是值实现，中间穿插 nil。
	sequence := []Node{
		mustNode(t, "pointer"),
		altNode{Node: mustNode(t, "value"), id: "value"},
		nil,
		altNode{Node: mustNode(t, "value"), id: "value"},
		mustNode(t, "pointer"),
	}
	for round := range 50 {
		for step, want := range sequence {
			peer.SetNode(want)
			if got := peer.Node(); got != want {
				t.Fatalf("round %d step %d: Node() = %v, want %v", round, step, got, want)
			}
		}
	}
}

func TestPeerConcurrentSetAndReadAreRaceFree(t *testing.T) {
	var peer Peer
	first, second := mustNode(t, "first"), mustNode(t, "second")
	candidates := []Node{first, second, altNode{Node: first, id: "alt"}, nil}
	valid := map[string]bool{"first": true, "second": true, "alt": true}

	var wg sync.WaitGroup
	for writer := range 4 {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for i := range 4000 {
				peer.SetNode(candidates[(i+offset)%len(candidates)])
				if got := peer.Node(); got != nil && !valid[got.ID()] {
					t.Errorf("writer %d read %q, want a known node or nil", offset, got.ID())
				}
			}
		}(writer)
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8000 {
				got := peer.Node()
				if got == nil {
					continue
				}
				if !valid[got.ID()] {
					t.Errorf("reader read %q, want a known node or nil", got.ID())
				}
			}
		}()
	}
	wg.Wait()
}

func TestPeerContextRoundTrip(t *testing.T) {
	outer, inner := &Peer{}, &Peer{}
	ctx := NewPeerContext(context.Background(), outer)
	if got, ok := FromPeerContext(ctx); !ok || got != outer {
		t.Fatalf("FromPeerContext = (%v, %t), want the stored peer and true", got, ok)
	}

	// 派生 context 继承 Peer，内层 Peer 覆盖外层。
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	if got, ok := FromPeerContext(child); !ok || got != outer {
		t.Fatalf("FromPeerContext(child) = (%v, %t), want the inherited peer and true", got, ok)
	}
	if got, ok := FromPeerContext(NewPeerContext(ctx, inner)); !ok || got != inner {
		t.Fatalf("FromPeerContext(inner) = (%v, %t), want the inner peer and true", got, ok)
	}

	// nil ctx 回退到 Background，仍然能取回 Peer。
	if got, ok := FromPeerContext(NewPeerContext(nil, outer)); !ok || got != outer {
		t.Fatalf("FromPeerContext(NewPeerContext(nil, p)) = (%v, %t), want the stored peer and true", got, ok)
	}

	// 存入 nil *Peer、未携带 Peer 或 ctx 为 nil 时都视为没有 Peer。
	missing := []context.Context{
		NewPeerContext(ctx, nil),
		context.Background(),
		nil,
	}
	for i, c := range missing {
		if got, ok := FromPeerContext(c); ok || got != nil {
			t.Errorf("FromPeerContext(case %d) = (%v, %t), want (nil, false)", i, got, ok)
		}
	}
}
