package batcher

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// slowRecorder 让含有 trace_block 的发送挂起，直到 release 关闭或底层 ctx 结束；其余发送立即回显。
type slowRecorder struct {
	recorder
	release chan struct{}
	entered chan struct{}
}

// newSlowRecorder 构造会挂起慢请求的桩传输。
func newSlowRecorder() *slowRecorder {
	s := &slowRecorder{release: make(chan struct{}), entered: make(chan struct{}, 16)}
	s.respond = func(_ int, call *recorded) (*jsonrpc.NodeResponse, error) {
		for _, w := range call.wire {
			if w.Method != "trace_block" {
				continue
			}
			s.entered <- struct{}{}
			select {
			case <-s.release:
			case <-call.Ctx.Done():
				return nil, call.Ctx.Err()
			}
			break
		}
		return echoResponse(call), nil
	}
	return s
}

// waitEntered 等桩传输收到那一条慢请求。
func (s *slowRecorder) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the slow request never reached the underlying transport")
	}
}

// methods 返回一次发送里的全部 method，按字典序排列。
func methods(call *recorded) []string {
	names := make([]string, 0, len(call.wire))
	for _, w := range call.wire {
		names = append(names, w.Method)
	}
	slices.Sort(names)
	return names
}

func TestSlowRequestsDoNotHoldUpFastOnes(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
	}{
		{"slow method bypassed", []Option{WithBypassMethods("trace_block")}},
		{"slow method in its own lane", []Option{WithMethodPolicy(func(req *jsonrpc.NodeRequest) MethodPolicy {
			if req.Requests[0].Method == "trace_block" {
				return MethodPolicy{Lane: "trace", MaxSize: 4, MaxWait: 20 * time.Millisecond}
			}
			return MethodPolicy{}
		})}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newSlowRecorder()
			transport := newObserved(t, &s.recorder, &flushRecorder{}, append(tt.opts, WithMaxSize(2), WithMaxWait(time.Hour))...)
			node := testNode(t, "n")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			slow := newRequest(node, 1, "trace_block", "[]")
			fast := []*jsonrpc.NodeRequest{newRequest(node, 2, "eth_call", `[1]`), newRequest(node, 3, "eth_blockNumber", "[]")}

			// 慢请求先发，一直挂在底层；两条快请求随后到来，凑成自己的一批。
			joinSlow := startSends(ctx, transport, slow)
			s.waitEntered(t)
			joinFast := startSends(ctx, transport, fast...)

			// 慢请求还没返回，快请求已经拿到各自的结果。
			results, settled := settledWithin(joinFast, time.Second)
			if !settled {
				t.Fatal("the fast requests were held up behind the slow one")
			}
			assertEchoed(t, tt.name, fast, mustSucceed(t, tt.name, results))
			if _, done := settledWithin(joinSlow, 50*time.Millisecond); done {
				t.Fatal("the slow request returned before it was released")
			}
			// 慢请求始终没有和快请求同批。
			calls := s.snapshot()
			if len(calls) != 2 || !slices.Equal(methods(calls[0]), []string{"trace_block"}) || !slices.Equal(methods(calls[1]), []string{"eth_blockNumber", "eth_call"}) {
				t.Fatalf("sends = %v %v, want the slow request alone and the fast ones together", methods(calls[0]), methods(calls[1]))
			}
			close(s.release)
			mustSucceed(t, tt.name, joinSlow())
		})
	}
}

func TestWithoutAPolicyFastRequestsWaitBehindASlowOne(t *testing.T) {
	s := newSlowRecorder()
	// 对照：没有任何方法策略时，慢请求和快请求落在同一个通道、同一个批次里。
	transport := newObserved(t, &s.recorder, &flushRecorder{}, WithMaxSize(2), WithMaxWait(time.Hour))
	node := testNode(t, "n")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	slow := newRequest(node, 1, "trace_block", "[]")
	fast := newRequest(node, 2, "eth_call", `[1]`)

	joinSlow := startSends(ctx, transport, slow)
	waitUntil(t, 5*time.Second, func() bool { return pendingCount(transport) == 1 })
	joinFast := startSends(ctx, transport, fast)
	s.waitEntered(t)

	// 两条凑成一批，快请求只能陪慢请求一起等：这就是重方法拖住轻方法的 HOL 阻塞，
	// 也是 WithBypassMethods / WithMethodPolicy 这条护栏要防的事。
	if _, settled := settledWithin(joinFast, 300*time.Millisecond); settled {
		t.Fatal("the fast request was not held up; the control no longer demonstrates head-of-line blocking")
	}
	if calls := s.snapshot(); len(calls) != 1 || !slices.Equal(methods(calls[0]), []string{"eth_call", "trace_block"}) {
		t.Fatalf("sends = %d, want one batch holding both the slow and the fast request", len(calls))
	}
	close(s.release)
	assertEchoed(t, "head-of-line control", []*jsonrpc.NodeRequest{slow, fast},
		mustSucceed(t, "head-of-line control", append(joinSlow(), joinFast()...)))
}
