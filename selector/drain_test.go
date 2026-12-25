package selector

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// renamedNode 用 id 覆盖内嵌节点的 ID，其余行为不变，用来构造 ID 为空串的节点。
type renamedNode struct {
	Node
	id string
}

// ID 返回覆盖后的节点 ID。
func (n renamedNode) ID() string { return n.id }

// channelState 报告通知 channel 的三态：nil、已关闭或仍在等待。
func channelState(ch <-chan struct{}) string {
	switch {
	case ch == nil:
		return "nil"
	default:
		select {
		case <-ch:
			return "closed"
		default:
			return "open"
		}
	}
}

// assertChannel 断言通知 channel 处于 want 状态（nil、closed 或 open）。
func assertChannel(t *testing.T, what, want string, ch <-chan struct{}) {
	t.Helper()
	if got := channelState(ch); got != want {
		t.Fatalf("%s = %s, want %s", what, got, want)
	}
}

// assertDrain 断言 nodeID 的下线通知与活跃状态符合 wantCh（nil、closed 或 open）与 wantActive。
func assertDrain(t *testing.T, d *DrainNotifier, nodeID, wantCh string, wantActive bool) {
	t.Helper()
	assertChannel(t, "Drained("+nodeID+")", wantCh, d.Drained(nodeID))
	if got := d.IsActive(nodeID); got != wantActive {
		t.Fatalf("IsActive(%q) = %t, want %t", nodeID, got, wantActive)
	}
}

func TestDrainNotifierColdStartNeverNotifies(t *testing.T) {
	d := NewDrainNotifier(&applySpy{})
	assertDrain(t, d, "a", "nil", false)
	assertDrain(t, d, "", "nil", false)
}

func TestDrainNotifierTracksTopologyChanges(t *testing.T) {
	spy := &applySpy{}
	d := NewDrainNotifier(spy)
	nodes := nodesByIDs(t, "a", "b")
	d.Apply(nodes)
	assertDrain(t, d, "a", "open", true)
	assertDrain(t, d, "b", "open", true)

	// 拓扑不变时沿用同一代际：重复 Apply 不会制造虚假的下线通知。
	chanA := d.Drained("a")
	d.Apply(nodesByIDs(t, "a", "b"))
	if got := d.Drained("a"); got != chanA {
		t.Fatal("an unchanged topology replaced the notification channel of node a")
	}
	assertChannel(t, "Drained(a) after an unchanged Apply", "open", chanA)

	// a 下线：它的 channel 被关闭，之后查询直接返回已关闭的 channel；b 不受影响。
	chanB := d.Drained("b")
	d.Apply(nodesByIDs(t, "b"))
	assertChannel(t, "the channel of the drained node a", "closed", chanA)
	assertDrain(t, d, "a", "closed", false)
	assertDrain(t, d, "b", "open", true)
	if got := d.Drained("b"); got != chanB {
		t.Fatal("draining node a replaced the notification channel of the staying node b")
	}

	// a 重新上线：得到全新的代际，旧 channel 保持关闭。
	d.Apply(nodesByIDs(t, "a", "b"))
	reborn := d.Drained("a")
	if reborn == nil || reborn == chanA {
		t.Fatal("a returning node must get a fresh notification channel")
	}
	assertChannel(t, "the fresh channel of the returning node a", "open", reborn)
	assertChannel(t, "the stale channel of node a", "closed", chanA)
	assertDrain(t, d, "a", "open", true)

	// 全部下线，回到空拓扑。
	d.Apply(nil)
	assertDrain(t, d, "a", "closed", false)
	assertDrain(t, d, "b", "closed", false)
	assertChannel(t, "the channel of node b after leaving", "closed", chanB)
	assertChannel(t, "the fresh channel of node a after leaving", "closed", reborn)

	if got := len(spy.applies); got != 5 {
		t.Fatalf("downstream got %d Apply calls, want 5", got)
	}
}

func TestDrainNotifierIgnoresNilNodesAndEmptyIDs(t *testing.T) {
	spy := &applySpy{}
	d := NewDrainNotifier(spy)
	blank := renamedNode{Node: mustNode(t, "hidden"), id: ""}
	d.Apply([]Node{nil, blank, mustNode(t, "a"), nil})
	assertDrain(t, d, "a", "open", true)
	assertDrain(t, d, "", "nil", false)
	assertDrain(t, d, "hidden", "closed", false)

	// 转发给下游的仍是入参的完整拷贝（含 nil 节点），由下游自行过滤。
	if got := nodeIDs(spy.applies[0]); !slices.Equal(got, []string{"<nil>", "", "a", "<nil>"}) {
		t.Fatalf("downstream topology = %v, want a verbatim copy of the input", got)
	}
}

func TestDrainNotifierForwardsDefensiveCopies(t *testing.T) {
	spy := &applySpy{}
	d := NewDrainNotifier(spy)
	nodes := nodesByIDs(t, "a", "b")
	d.Apply(nodes)
	if len(spy.applies) != 1 || !slices.Equal(nodeIDs(spy.applies[0]), []string{"a", "b"}) {
		t.Fatalf("downstream topology = %v, want [a b] once", spy.applies)
	}
	if sharesFirstElement(nodes, spy.applies[0]) {
		t.Fatal("downstream received the caller's slice instead of a copy")
	}
	// 事后改写入参不影响下游已收到的拓扑。
	nodes[0] = nil
	if got := nodeIDs(spy.applies[0]); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("mutating the input changed the downstream topology to %v", got)
	}
}

func TestDrainNotifierWorksWithoutDownstream(t *testing.T) {
	d := NewDrainNotifier(nil)
	d.Apply(nodesByIDs(t, "a"))
	assertDrain(t, d, "a", "open", true)
	d.Apply(nil)
	assertDrain(t, d, "a", "closed", false)
}

// blockingRebalancer 在 Apply 里阻塞到 release 关闭，用来观察转发是否发生在锁外。
type blockingRebalancer struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// Apply 通知 entered 后阻塞到 release 关闭。
func (r *blockingRebalancer) Apply([]Node) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
}

func TestDrainNotifierForwardsOutsideTheLock(t *testing.T) {
	downstream := &blockingRebalancer{entered: make(chan struct{}), release: make(chan struct{})}
	d := NewDrainNotifier(downstream)
	go d.Apply(nodesByIDs(t, "a", "b"))
	select {
	case <-downstream.entered:
	case <-time.After(time.Second):
		t.Fatal("downstream.Apply was not invoked")
	}

	// 下游仍阻塞在 Apply 里：diff 已经生效，查询不需要等它返回，说明转发发生在锁外。
	type query struct {
		ch     <-chan struct{}
		active bool
	}
	result := make(chan query, 1)
	go func() {
		result <- query{ch: d.Drained("a"), active: d.IsActive("a")}
	}()
	select {
	case got := <-result:
		assertChannel(t, "Drained(a) while the downstream Apply is blocked", "open", got.ch)
		if !got.active {
			t.Fatal("IsActive(a) = false while the downstream Apply is blocked")
		}
	case <-time.After(time.Second):
		close(downstream.release)
		t.Fatal("queries blocked while the downstream Apply was still running: forwarding holds the lock")
	}
	close(downstream.release)
}

// reentrantRebalancer 在 Apply 里反向查询通知器，验证转发期间不持有通知器的锁。
type reentrantRebalancer struct {
	notifier *DrainNotifier
	problems int
}

// Apply 反向调用 IsActive 与 Drained；转发期间若仍持锁，这里会死锁直到测试超时。
func (r *reentrantRebalancer) Apply([]Node) {
	if !r.notifier.IsActive("a") {
		r.problems++
	}
	if channelState(r.notifier.Drained("a")) != "open" {
		r.problems++
	}
}

func TestDrainNotifierDownstreamMayQueryTheNotifier(t *testing.T) {
	reentrant := &reentrantRebalancer{}
	reentrant.notifier = NewDrainNotifier(reentrant)
	reentrant.notifier.Apply(nodesByIDs(t, "a"))
	if reentrant.problems != 0 {
		t.Fatalf("reentrant queries saw %d unexpected states, want the already-updated topology", reentrant.problems)
	}
}

func TestDrainNotifierWakesWaiterWhenNodeLeaves(t *testing.T) {
	d := NewDrainNotifier(&applySpy{})
	d.Apply(nodesByIDs(t, "a", "b"))
	woke := make(chan struct{}, 1)
	go func() {
		<-d.Drained("a")
		woke <- struct{}{}
	}()
	select {
	case <-woke:
		t.Fatal("the waiter woke before the node left the topology")
	case <-time.After(20 * time.Millisecond):
	}
	d.Apply(nodesByIDs(t, "b"))
	select {
	case <-woke:
	case <-time.After(time.Second):
		t.Fatal("the waiter was not woken by the node leaving the topology")
	}
}

// topologySpy 是并发安全的下游调用计数器。
type topologySpy struct {
	mu    sync.Mutex
	calls int
}

// Apply 计数。
func (s *topologySpy) Apply([]Node) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
}

func TestDrainNotifierConcurrentApplyAndQueries(t *testing.T) {
	const workers, rounds = 8, 200
	spy := &topologySpy{}
	d := NewDrainNotifier(spy)
	names := []string{"a", "b", "c", "d"}
	d.Apply(nodesByIDs(t, names...))
	// 拓扑在协程启动前构造好：测试辅助函数不得在非测试协程里调用 t.Fatalf。
	topologies := make(map[string][]Node, len(names))
	for _, name := range names {
		topologies[name] = nodesByIDs(t, name, "z")
	}

	var wg sync.WaitGroup
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := names[worker%len(names)]
			for round := range rounds {
				if round%3 == 0 {
					d.Apply(topologies[id])
					continue
				}
				// 不变量：先取到通知 channel、再看到节点不活跃，这个 channel 一定已经关闭——
				// 节点在线时取到的代际随节点离开被关闭，节点不在线时取到的本就是已关闭的 channel。
				ch := d.Drained(id)
				if ch == nil || d.IsActive(id) {
					continue
				}
				select {
				case <-ch:
				default:
					t.Errorf("node %q is inactive but its notification channel is still open", id)
				}
			}
		}()
	}
	wg.Wait()

	// 开头的全量 Apply 加上每个 worker 在 round 为 3 的倍数时推的 67 次拓扑。
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if want := 1 + workers*((rounds+2)/3); spy.calls != want {
		t.Fatalf("downstream Apply calls = %d, want %d", spy.calls, want)
	}
}

// gatedRebalancer 把拓扑转交给 sel。hold 置位后，下一次 Apply 先通知 entered，再阻塞到 release
// 关闭才发布：调用方得以在下游切换之前观察通知器。
type gatedRebalancer struct {
	sel     *DefaultSelector
	hold    atomic.Bool
	entered chan struct{}
	release chan struct{}
}

// Apply 在 hold 置位时先通知 entered 并等到 release 关闭，然后把 nodes 交给 sel。
func (g *gatedRebalancer) Apply(nodes []Node) {
	if g.hold.Swap(false) {
		close(g.entered)
		<-g.release
	}
	g.sel.Apply(nodes)
}

// 下线通知必须晚于下游的拓扑切换：等到 Drained(a) 的调用方随即重新选点，不能再命中刚摘除的 a。
func TestDrainNotifierWakesWaitersOnlyAfterTheDownstreamSwitched(t *testing.T) {
	sel := NewDefaultSelector(balancerFunc(func(_ context.Context, _ PickRequest, nodes []Node) (Node, DoneFunc, error) {
		return nodes[0], noopDone, nil
	}))
	gate := &gatedRebalancer{sel: sel, entered: make(chan struct{}), release: make(chan struct{})}
	d := NewDrainNotifier(gate)
	onlyB := nodesByIDs(t, "b")
	d.Apply(nodesByIDs(t, "a", "b"))
	chanA := d.Drained("a")

	// 每个等待方先拿到 a 的通知 channel 再等它关闭；醒来后立刻重新选点并上报命中的节点。
	const waiters = 16
	subscribed := make(chan (<-chan struct{}), waiters)
	picked := make(chan string, waiters)
	for range waiters {
		go func() {
			notify := d.Drained("a")
			subscribed <- notify
			<-notify
			node, done, err := sel.Select(context.Background())
			if err != nil {
				picked <- "error: " + err.Error()
				return
			}
			done(context.Background(), DoneInfo{Outcome: OutcomeSuccess})
			picked <- node.ID()
		}()
	}
	for range waiters {
		assertChannel(t, "Drained(a) handed to a waiter before the drain", "open", <-subscribed)
	}

	// 摘除 a：下游的转发被挡在发布新快照之前。
	gate.hold.Store(true)
	applied := make(chan struct{})
	go func() {
		d.Apply(onlyB)
		close(applied)
	}()
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("the drain never reached the downstream")
	}
	// 下游还在旧拓扑上：a 的 channel 此时必须还没关闭，否则此刻醒来的等待方会重新选中 a。
	assertChannel(t, "the channel of the leaving node a while the downstream is switching", "open", chanA)
	assertDrain(t, d, "a", "open", true)
	assertDrain(t, d, "b", "open", true)

	close(gate.release)
	select {
	case <-applied:
	case <-time.After(time.Second):
		t.Fatal("Apply did not return after the downstream was released")
	}
	assertChannel(t, "the channel of the leaving node a after the switch", "closed", chanA)
	assertDrain(t, d, "a", "closed", false)
	for range waiters {
		select {
		case id := <-picked:
			if id != "b" {
				t.Fatalf("after the drain a waiter picked %q, want b", id)
			}
		case <-time.After(time.Second):
			t.Fatal("a waiter woken by the drain did not pick a node")
		}
	}
}

// 并发的 Apply 被串行化：后到的 Apply 要等前一次的下游转发与 channel 关闭全部完成才生效。
func TestDrainNotifierSerializesConcurrentApplies(t *testing.T) {
	downstream := &blockingRebalancer{entered: make(chan struct{}), release: make(chan struct{})}
	d := NewDrainNotifier(downstream)
	onlyA, onlyB := nodesByIDs(t, "a"), nodesByIDs(t, "b")
	first := make(chan struct{})
	go func() {
		d.Apply(onlyA)
		close(first)
	}()
	select {
	case <-downstream.entered:
	case <-time.After(time.Second):
		t.Fatal("the first Apply never reached the downstream")
	}

	second := make(chan struct{})
	go func() {
		d.Apply(onlyB)
		close(second)
	}()
	// 第一次 Apply 被下游挡住：第二次不得超前，a 还没下线、b 也还没上线。
	select {
	case <-second:
		t.Fatal("the second Apply overtook the first one")
	case <-time.After(20 * time.Millisecond):
	}
	assertDrain(t, d, "a", "open", true)
	assertDrain(t, d, "b", "closed", false)

	close(downstream.release)
	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatal("the first Apply did not return after the downstream was released")
	}
	select {
	case <-second:
	case <-time.After(time.Second):
		t.Fatal("the second Apply did not return")
	}
	// 先 a 下线、后 b 上线：通知表的最终状态与下游收到的拓扑顺序一致。
	assertDrain(t, d, "a", "closed", false)
	assertDrain(t, d, "b", "open", true)
}

// orderedSpy 按到达顺序记录每次 Apply 的节点 ID，并发安全。
type orderedSpy struct {
	mu         sync.Mutex
	topologies [][]string
}

// Apply 记录 nodes 的 ID 列表。
func (s *orderedSpy) Apply(nodes []Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topologies = append(s.topologies, nodeIDs(nodes))
}

// 并发 Apply 全部结束后，通知表与下游最后收到的拓扑一致：下线通知与下游的拓扑切换不会错位。
func TestDrainNotifierConcurrentAppliesEndWhereTheDownstreamEnds(t *testing.T) {
	spy := &orderedSpy{}
	d := NewDrainNotifier(spy)
	topologies := [][]Node{
		nodesByIDs(t, "a", "b"),
		nodesByIDs(t, "b"),
		nodesByIDs(t, "a"),
		nil,
		nodesByIDs(t, "b", "c"),
		nodesByIDs(t, "c", "a"),
	}
	var wg sync.WaitGroup
	for _, nodes := range topologies {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.Apply(nodes)
		}()
	}
	wg.Wait()

	spy.mu.Lock()
	defer spy.mu.Unlock()
	if got := len(spy.topologies); got != len(topologies) {
		t.Fatalf("downstream got %d Apply calls, want %d", got, len(topologies))
	}
	last := spy.topologies[len(spy.topologies)-1]
	for _, id := range []string{"a", "b", "c"} {
		wantCh, wantActive := "closed", false
		if slices.Contains(last, id) {
			wantCh, wantActive = "open", true
		}
		assertDrain(t, d, id, wantCh, wantActive)
	}
}
