package batcher

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// blockingRecorder 是收到发送后挂起的桩传输：每次发送在 entered 里交给测试，直到 release 关闭或
// 底层 ctx 结束才应答；aborted 记录底层 ctx 被结束的次数。
type blockingRecorder struct {
	recorder
	entered chan *recorded
	release chan struct{}
	aborted atomic.Int32
}

// newBlockingRecorder 构造挂起式的桩传输。
func newBlockingRecorder() *blockingRecorder {
	b := &blockingRecorder{entered: make(chan *recorded, 16), release: make(chan struct{})}
	b.respond = func(_ int, call *recorded) (*jsonrpc.NodeResponse, error) {
		b.entered <- call
		select {
		case <-b.release:
			return echoResponse(call), nil
		case <-call.Ctx.Done():
			b.aborted.Add(1)
			return nil, call.Ctx.Err()
		}
	}
	return b
}

func TestCanceledContextNeverTouchesABucket(t *testing.T) {
	rec := &recorder{}
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(2), WithMaxWait(time.Hour))
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	for _, tt := range []struct {
		name string
		ctx  context.Context
		want error
	}{{"canceled", canceled, context.Canceled}, {"deadline exceeded", expired, context.DeadlineExceeded}} {
		resp, err := transport.Send(tt.ctx, newRequest(testNode(t, "n"), 1, "a", "[]"))
		if !errors.Is(err, tt.want) || resp != nil {
			t.Errorf("%s ctx: Send = (%v, %v), want (nil, %v)", tt.name, resp, err, tt.want)
		}
	}
	if len(rec.snapshot()) != 0 || transport.bucketCount() != 0 {
		t.Fatalf("sends = %d, buckets = %d, want none for already-finished contexts", len(rec.snapshot()), transport.bucketCount())
	}
}

func TestCancelingAQueuedRequestOnlyRemovesThatOne(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	transport := newObserved(t, rec, hooks, WithMaxSize(3), WithMaxWait(time.Hour))
	reqs := requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]", "d|[]"})

	// 前两条在排队；第一条的 ctx 先结束，它被从队列里摘掉。
	ctxA, cancelA := context.WithCancel(context.Background())
	joinA := startSends(ctxA, transport, reqs[0])
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })
	joinB := startSends(context.Background(), transport, reqs[1])
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 2 })
	cancelA()
	if oc := joinA()[0]; !errors.Is(oc.err, context.Canceled) {
		t.Fatalf("the canceled request ended with %v, want context.Canceled", oc.err)
	}
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })

	// 之后两条入队凑满条数刷出：批里只有没被取消的三条，被摘掉的那条不在其中。
	joinC := startSends(context.Background(), transport, reqs[2], reqs[3])
	results := append(joinB(), joinC()...)
	assertEchoed(t, "queued cancel", reqs[1:], mustSucceed(t, "queued cancel", results))
	calls := rec.snapshot()
	// 三条存活的请求入队顺序不定，按 method 排序后比较。
	methods := make([]string, 0, 3)
	for _, w := range calls[0].wire {
		methods = append(methods, w.Method)
	}
	slices.Sort(methods)
	if len(calls) != 1 || !slices.Equal(methods, []string{"b", "c", "d"}) {
		t.Fatalf("sends = %d, want one batch holding only the three live requests, got %v", len(calls), methods)
	}
	if events := hooks.list(); len(events) != 1 || events[0].Size != 3 {
		t.Fatalf("flush events = %+v, want one flush of three requests", events)
	}
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestCancelingEveryQueuedRequestSendsNothing(t *testing.T) {
	rec := &recorder{}
	hooks := &flushRecorder{}
	// 条数上限是 4：三条请求都留在队列里等凑批。
	transport := newObserved(t, rec, hooks, WithMaxSize(4), WithMaxWait(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	join := startSends(ctx, transport, requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]"})...)
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 3 })
	cancel()
	for i, oc := range join() {
		if !errors.Is(oc.err, context.Canceled) {
			t.Errorf("request %d ended with %v, want context.Canceled", i, oc.err)
		}
	}
	// 全员在刷出前取消：一次 HTTP 请求都不发，队列定时器随之停掉，分桶立即回收。
	time.Sleep(50 * time.Millisecond)
	if len(rec.snapshot()) != 0 || len(hooks.list()) != 0 {
		t.Fatalf("sends = %d, flush events = %+v, want none", len(rec.snapshot()), hooks.list())
	}
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestCancelingAnInFlightRequestLeavesTheOthersAlone(t *testing.T) {
	b := newBlockingRecorder()
	transport := newObserved(t, &b.recorder, &flushRecorder{}, WithMaxSize(3), WithMaxWait(time.Hour))
	reqs := requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]"})

	// 三条凑成一批，已经在途；其中一条的调用方取消。
	ctxA, cancelA := context.WithCancel(context.Background())
	joinA := startSends(ctxA, transport, reqs[0])
	joinOthers := startSends(context.Background(), transport, reqs[1], reqs[2])
	call := <-b.entered
	cancelA()
	if oc := joinA()[0]; !errors.Is(oc.err, context.Canceled) {
		t.Fatalf("the canceled request ended with %v, want context.Canceled", oc.err)
	}
	// 只是它自己离开：底层请求没有被中止，同批另外两条照常等待。
	if b.aborted.Load() != 0 || call.Ctx.Err() != nil {
		t.Fatalf("one canceled waiter aborted the shared request: aborted = %d, ctx err = %v", b.aborted.Load(), call.Ctx.Err())
	}
	close(b.release)
	assertEchoed(t, "in-flight cancel", reqs[1:], mustSucceed(t, "in-flight cancel", joinOthers()))
	if len(b.snapshot()) != 1 {
		t.Fatalf("the underlying transport got %d sends, want the one shared batch", len(b.snapshot()))
	}
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestTheCallerThatTriggersTheFlushStillHonorsItsOwnContext(t *testing.T) {
	b := newBlockingRecorder()
	transport := newObserved(t, &b.recorder, &flushRecorder{}, WithMaxSize(3), WithMaxWait(time.Hour))
	reqs := requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]"})

	// 前两条在排队；第三条入队凑满条数、触发了这次刷出，它自己的 ctx 随后结束。
	joinOthers := startSends(context.Background(), transport, reqs[0], reqs[1])
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 2 })
	ctxTrigger, cancelTrigger := context.WithCancel(context.Background())
	joined := make(chan []outcome, 1)
	go func() { joined <- startSends(ctxTrigger, transport, reqs[2])() }()
	call := <-b.entered
	cancelTrigger()

	// 触发刷出的调用方并不承担发送：它和别人一样停在 select 上，ctx 结束立即返回。
	select {
	case outcomes := <-joined:
		if oc := outcomes[0]; !errors.Is(oc.err, context.Canceled) {
			t.Fatalf("the triggering request ended with %v, want context.Canceled", oc.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the caller that triggered the flush did not return after its own ctx ended")
	}
	// 它只是离开了：同批另外两条照常等待，底层请求没有被中止。
	if b.aborted.Load() != 0 || call.Ctx.Err() != nil {
		t.Fatalf("one canceled waiter aborted the shared request: aborted = %d, ctx err = %v", b.aborted.Load(), call.Ctx.Err())
	}
	close(b.release)
	assertEchoed(t, "trigger cancel", reqs[:2], mustSucceed(t, "trigger cancel", joinOthers()))
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestCancelingEveryInFlightRequestAbortsTheUnderlyingSend(t *testing.T) {
	b := newBlockingRecorder()
	defer close(b.release)
	transport := newObserved(t, &b.recorder, &flushRecorder{}, WithMaxSize(3), WithMaxWait(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	join := startSends(ctx, transport, requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]"})...)
	<-b.entered
	cancel()
	for i, oc := range join() {
		if !errors.Is(oc.err, context.Canceled) {
			t.Errorf("request %d ended with %v, want context.Canceled", i, oc.err)
		}
	}
	// 批内已经无人等待：底层请求被立即中止，不必等服务端应答（release 始终没关）。
	waitUntil(t, 5*time.Second, func() bool { return b.aborted.Load() == 1 })
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}
