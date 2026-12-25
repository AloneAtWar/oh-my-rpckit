package batcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// settledWithin 等待 join 在 within 内返回结果；超时返回 false，用来断言「及时完成」与「被拖住」。
func settledWithin(join func() []outcome, within time.Duration) ([]outcome, bool) {
	done := make(chan []outcome, 1)
	go func() { done <- join() }()
	select {
	case outcomes := <-done:
		return outcomes, true
	case <-time.After(within):
		return nil, false
	}
}

// goroutinesSettled 等 runtime.NumGoroutine() 回到不超过 baseline+slack，否则终止测试。
func goroutinesSettled(t *testing.T, baseline, slack int) {
	t.Helper()
	waitUntil(t, 10*time.Second, func() bool { return runtime.NumGoroutine() <= baseline+slack })
}

// load 生成 n 个发给 node 的回显请求，参数各不相同。
func load(node selector.Node, n int) []*jsonrpc.NodeRequest {
	texts := make([]string, 0, n)
	for i := range n {
		texts = append(texts, fmt.Sprintf("m%d|[%d]", i, i))
	}
	return requestsOf(node, texts)
}

func TestIdleBucketsAreReclaimedAndGoroutinesReturnToBaseline(t *testing.T) {
	rec := &recorder{}
	// 条数上限 7、等待 5ms：不足 7 条的轮次靠定时器刷出，正好 7 条的轮次靠条数刷出。
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(7), WithMaxWait(5*time.Millisecond))
	round := func(id string, n int) {
		reqs := load(testNode(t, id), n)
		assertEchoed(t, "round "+id, reqs, mustSucceed(t, "round "+id, sendAll(transport, reqs...)))
		waitUntil(t, 5*time.Second, func() bool { return transport.bucketCount() == 0 })
	}

	// 预热一轮之后再取协程基线。
	round("warm-up", 7)
	baseline := runtime.NumGoroutine()
	// 多轮动态节点上下线：每轮都是没见过的新节点，用完即被回收。
	for i := range 12 {
		round(fmt.Sprintf("node-%d", i), 5+i%3)
	}
	if transport.bucketCount() != 0 {
		t.Fatalf("bucketCount() = %d, want 0: idle buckets of offline nodes must be reclaimed", transport.bucketCount())
	}
	// 没有常驻协程：发送批次的协程与定时器回调协程都已结束。
	goroutinesSettled(t, baseline, 2)
	if total := len(rec.snapshot()); total == 0 {
		t.Fatal("the rounds never reached the underlying transport")
	}
}

func TestConcurrentLoadKeepsEveryResultWithItsCaller(t *testing.T) {
	rec := &recorder{}
	transport := newObserved(t, rec, &flushRecorder{}, WithMaxSize(25), WithMaxWait(2*time.Millisecond))
	node := testNode(t, "n")
	// 64 个调用方各发 40 次；约八分之一的调用带着极短的截止时间，会在攒包过程中放弃。
	const workers, calls = 64, 40
	run := func() {
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for c := range calls {
					req := newRequest(node, int64(w*1000+c), "eth_call", fmt.Sprintf("[%d,%d]", w, c))
					// 约八分之一的调用带着极短的截止时间，会在攒包过程中放弃（由下标决定的确定性分布）。
					budget := time.Second
					if (w*7+c*13)%8 == 0 {
						budget = time.Duration((w*31+c*17)%400) * time.Microsecond
					}
					ctx, cancel := context.WithTimeout(context.Background(), budget)
					resp, err := transport.Send(ctx, req)
					cancel()
					switch {
					case err == nil:
						var fields struct {
							Result json.RawMessage `json:"result"`
						}
						if json.Unmarshal(resp.Body, &fields) != nil || string(fields.Result) != echoOf(req) {
							t.Errorf("call %d/%d got %s, want its own result %s", w, c, resp.Body, echoOf(req))
							return
						}
					case !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded):
						t.Errorf("call %d/%d ended with %v, want success or its own ctx error", w, c, err)
						return
					}
				}
			}()
		}
		wg.Wait()
	}

	run()
	baseline := runtime.NumGoroutine()
	run()
	if transport.bucketCount() != 0 {
		t.Fatalf("bucketCount() = %d, want 0 after the load", transport.bucketCount())
	}
	goroutinesSettled(t, baseline, 2)
	// 并发下确实攒了包，而且没有任何一次发送超过条数上限。
	batched := 0
	for i, call := range rec.snapshot() {
		if len(call.wire) > 25 {
			t.Fatalf("send %d carried %d requests, want at most the size limit", i, len(call.wire))
		}
		if len(call.wire) > 1 {
			batched++
		}
	}
	if batched == 0 {
		t.Fatal("no request was batched under concurrent load")
	}
}
