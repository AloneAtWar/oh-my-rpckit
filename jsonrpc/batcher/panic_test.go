package batcher

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// panickingTransport 是一个每次 Send 都 panic 的底层传输，用来验证 panic 不会冲垮进程。
type panickingTransport struct {
	sends atomic.Int32
}

// Send 计数后 panic。
func (p *panickingTransport) Send(context.Context, *jsonrpc.NodeRequest) (*jsonrpc.NodeResponse, error) {
	p.sends.Add(1)
	panic("boom injected by test")
}

func TestAPanickingNodeTransportBecomesAnErrorForEveryCaller(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
	}{
		// 4 条并发入队，第 4 条凑满条数上限：刷出由入队触发，在 launch 的独立协程里发送。
		{"flush on enqueue", []Option{WithMaxSize(4)}},
		// 条数上限凑不满：刷出由等待到时触发，在定时器回调协程里发送。
		{"flush on timer", []Option{WithMaxWait(2 * time.Millisecond)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := &panickingTransport{}
			transport, err := New(next, tt.opts...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			results := sendAll(transport, requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]", "d|[]"})...)

			for i, oc := range results {
				if oc.err == nil || !strings.Contains(oc.err.Error(), "panicked") || !strings.Contains(oc.err.Error(), "boom") {
					t.Errorf("caller %d: err = %v, want the panic reported as an error", i, oc.err)
				}
				if oc.resp != nil {
					t.Errorf("caller %d: resp = %+v, want nil", i, oc.resp)
				}
			}
			if next.sends.Load() == 0 {
				t.Errorf("the underlying transport was never called")
			}
			// 失败的批次照常收尾：在途计数归零，分桶被回收。
			waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
		})
	}
}

func TestAPanickingFlushHookNeitherFailsNorStallsTheBatch(t *testing.T) {
	rec := &recorder{}
	// 等待时长拉满：前两条一直排队，第 3 条凑满条数上限触发刷出，入队顺序由 sendInOrder 保证。
	transport, err := New(rec, WithMaxSize(3), WithMaxWait(time.Hour), WithHooks(Hooks{OnFlush: func(FlushEvent) {
		panic("hook boom injected by test")
	}}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reqs := requestsOf(testNode(t, "n"), []string{"a|[]", "b|[]", "c|[]"})
	results := sendInOrder(t, transport, reqs...)()

	// 观测钩子是旁路：它出错了，这一批照样发出，每个调用方照常拿到自己的结果。
	for i, oc := range results {
		if got := resultOf(t, oc); string(got) != echoOf(reqs[i]) {
			t.Errorf("caller %d: result = %s, want %s", i, got, echoOf(reqs[i]))
		}
	}
	if calls := rec.snapshot(); len(calls) != 1 || len(calls[0].wire) != 3 {
		t.Errorf("the underlying transport got %d send(s), want exactly one batch of 3", len(calls))
	}
	// 钩子 panic 过的批次也照常收尾：在途计数归零，分桶被回收。
	waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
}

func TestAPanicAfterADeliveryNeverStrandsTheSender(t *testing.T) {
	reqs := requestsOf(testNode(t, "n"), []string{"a|[1]", "b|[2]"})
	lim := limits{maxSize: 2, maxBytes: 1 << 20, maxWait: time.Hour}
	items := []*item{newItem(reqs[0], lim), newItem(reqs[1], lim)}
	// 第一条的等待者已经拿到结果并离开：它的结果通道是满的，再往里放东西也不会有人来取。
	items[0].res <- sendResult{resp: okResponse(`{"id":100,"jsonrpc":"2.0","result":"delivered"}`)}
	bt := &batch{items: items}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer catchPanic(bt)
		panic("boom injected by test")
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("catchPanic blocked on a result channel that nobody will read")
	}
	// 还在等待的第二条拿到了 panic 转成的错误；第一条已经交付的结果没有被覆盖。
	if res := <-items[1].res; res.err == nil || !strings.Contains(res.err.Error(), "boom") {
		t.Errorf("the waiting caller got %+v, want the panic reported as an error", res)
	}
	if res := <-items[0].res; res.err != nil || !strings.Contains(string(res.resp.Body), "delivered") {
		t.Errorf("the departed caller's result = %+v, want the one delivered before the panic", res)
	}
}
