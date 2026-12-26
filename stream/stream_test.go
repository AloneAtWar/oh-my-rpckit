package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

func startPump(t *testing.T, cfg PumpConfig[int]) Stream[int] {
	t.Helper()
	s, err := New(t.Context(), nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestPumpValidationAndRecv 验证单消费者守卫、单次超时与缓冲排空。
func TestPumpValidationAndRecv(t *testing.T) {
	if _, err := New(nil, nil, PumpConfig[int]{}); !errors.Is(err, ErrNilContext) {
		t.Fatal(err)
	}
	if _, err := New(t.Context(), nil, PumpConfig[int]{}); err == nil {
		t.Fatal("missing pump accepted")
	}
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		s := startPump(t, PumpConfig[int]{Pump: func(ctx context.Context, p Pump[int]) error {
			if p.Context() != ctx {
				t.Error("wrong stream context")
			}
			p.Health().MarkHealthy()
			p.Health().ReportHeight(1)
			<-gate
			p.Deliver(1)
			p.Deliver(2)
			return nil
		}})
		if _, err := s.Recv(nil); !errors.Is(err, ErrNilContext) {
			t.Fatal(err)
		}
		recv, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		result := make(chan error, 1)
		go func() { _, err := s.Recv(recv); result <- err }()
		synctest.Wait()
		if _, err := s.Recv(t.Context()); !errors.Is(err, ErrConcurrentRecv) {
			t.Fatal(err)
		}
		if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		close(gate)
		synctest.Wait()
		if v, err := s.Recv(t.Context()); v != 1 || err != nil {
			t.Fatal(v, err)
		}
		synctest.Wait()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if v, err := s.Recv(t.Context()); v != 2 || err != nil {
			t.Fatal(v, err)
		}
		if _, err := s.Recv(t.Context()); err != io.EOF {
			t.Fatal(err)
		}
	})
}

// TestIdleBackpressureAndActivity 验证下游背压豁免以及投递后恢复空闲计时。
func TestIdleBackpressureAndActivity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idle = 10 * time.Second
		s := startPump(t, PumpConfig[int]{IdleTimeout: idle, Clock: time.Now, Pump: func(ctx context.Context, p Pump[int]) error {
			p.Deliver(20)
			if !p.Deliver(21) {
				t.Error("backpressure killed the stream")
			}
			time.Sleep(idle / 2)
			p.SignalActivity()
			<-ctx.Done()
			return context.Canceled
		}})
		synctest.Wait()
		time.Sleep(4 * idle)
		for _, want := range []int{20, 21} {
			if got, err := s.Recv(t.Context()); got != want || err != nil {
				t.Fatal(got, err)
			}
		}
		start := time.Now()
		if _, err := s.Recv(t.Context()); err != ErrIdleTimeout || time.Since(start) != idle+idle/2 {
			t.Fatal(err, time.Since(start))
		}
		_ = s.Close()
	})
}

type closingHealth struct {
	noopHealth
	closed func(error)
}

func (h closingHealth) ReportClosed(err error) { h.closed(err) }

// TestPingTerminationAndCleanupOrder 验证心跳错误优先级和收尾顺序。
func TestPingTerminationAndCleanupOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pingErr := errors.New("send ping failed")
		var order []string
		s := startPump(t, PumpConfig[int]{
			PingInterval: time.Second, IdleTimeout: time.Minute,
			Pump:         func(ctx context.Context, _ Pump[int]) error { <-ctx.Done(); return context.Canceled },
			OnPing:       func(context.Context) error { order = append(order, "ping"); return pingErr },
			CloseConn:    func() error { order = append(order, "conn"); return nil },
			WrapTerminal: func(err error) error { order = append(order, "wrap"); return fmt.Errorf("trades: %w", err) },
			Health: closingHealth{closed: func(err error) {
				if err != pingErr {
					t.Errorf("raw terminal %v", err)
				}
				order = append(order, "health")
			}},
		})
		if _, err := s.Recv(t.Context()); !errors.Is(err, pingErr) || err == pingErr {
			t.Fatal(err)
		}
		_ = s.Close()
		if !slices.Equal(order, []string{"ping", "conn", "wrap", "health"}) {
			t.Fatal(order)
		}
	})
}

// TestCloseWaitsForPingAndSerializesWrites 验证并发关闭等待发送锁与心跳退出。
func TestCloseWaitsForPingAndSerializesWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var inSend, halfClose, connClose atomic.Int32
		release := make(chan struct{})
		entered := make(chan struct{})
		canceled := make(chan struct{})
		s := startPump(t, PumpConfig[int]{
			IdleTimeout: time.Minute, PingInterval: time.Second,
			OnPing: func(ctx context.Context) error {
				inSend.Add(1)
				defer inSend.Add(-1)
				close(entered)
				<-ctx.Done()
				close(canceled)
				<-release
				return context.Canceled
			},
			Pump: func(ctx context.Context, p Pump[int]) error {
				<-entered
				_ = p.Send(func() error { t.Error("send after close"); return nil })
				return ctx.Err()
			},
			CloseSend: func() error {
				if inSend.Load() != 0 {
					t.Error("concurrent CloseSend")
				}
				halfClose.Add(1)
				return nil
			},
			CloseConn: func() error {
				if inSend.Load() != 0 {
					t.Error("concurrent CloseConn")
				}
				connClose.Add(1)
				return nil
			},
		})
		<-entered
		var wg sync.WaitGroup
		var returned atomic.Int32
		for range 8 {
			wg.Go(func() { _ = s.Close(); returned.Add(1) })
		}
		<-canceled
		if returned.Load() != 0 || connClose.Load() != 0 || halfClose.Load() != 0 {
			t.Fatal("premature close")
		}
		close(release)
		wg.Wait()
		if halfClose.Load() != 1 || connClose.Load() != 1 {
			t.Fatal("duplicate or missing cleanup")
		}
		if _, err := s.Recv(t.Context()); err != ErrClosed {
			t.Fatal(err)
		}
	})
}

// TestCloseJoinsAllGoroutines 核对多次创建和关闭后无残留协程。
func TestCloseJoinsAllGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	for range 64 {
		blocked := make(chan struct{})
		s := startPump(t, PumpConfig[int]{IdleTimeout: time.Hour, PingInterval: time.Hour,
			OnPing: func(context.Context) error { return nil },
			Pump: func(_ context.Context, p Pump[int]) error {
				p.Deliver(1)
				close(blocked)
				if p.Deliver(2) {
					t.Error("delivery succeeded after close")
				}
				return context.Canceled
			}})
		<-blocked
		_ = s.Close()
		if v, err := s.Recv(t.Context()); v != 1 || err != nil {
			t.Fatal(v, err)
		}
		if _, err := s.Recv(t.Context()); err != ErrClosed {
			t.Fatal(err)
		}
	}
	// 最后一条流的 goroutine 在关闭 done 后还需从函数返回。
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("goroutines before %d after %d", before, after)
	}
}

// TestHeartbeatAloneCannotMaskIdle 验证只有心跳而无业务数据时仍会超时。
func TestHeartbeatAloneCannotMaskIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pings atomic.Int32
		start := time.Now()
		s := startPump(t, PumpConfig[int]{
			IdleTimeout: 5 * time.Second, PingInterval: time.Second,
			OnPing: func(context.Context) error { pings.Add(1); return nil },
			Pump: func(ctx context.Context, p Pump[int]) error {
				p.Health().MarkHealthy()
				<-ctx.Done()
				return context.Canceled
			},
		})
		_, err := s.Recv(t.Context())
		_ = s.Close()
		if err != ErrIdleTimeout || pings.Load() < 4 || time.Since(start) != 5*time.Second {
			t.Fatal(err, pings.Load(), time.Since(start))
		}
	})
}

// TestRecvWaitsForClosedFeedback 验证无需 Close 就能在收到终态时读取完整断流结论。
func TestRecvWaitsForClosedFeedback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var settled error
		s := startPump(t, PumpConfig[int]{
			Pump: func(context.Context, Pump[int]) error { return io.ErrUnexpectedEOF },
			Health: closingHealth{closed: func(err error) {
				// 让等待 Recv 的协程有机会在回灌完成前运行。
				time.Sleep(time.Second)
				settled = err
			}},
		})
		if _, err := s.Recv(t.Context()); err != io.ErrUnexpectedEOF || settled != err {
			t.Fatalf("terminal %v, reported %v", err, settled)
		}
	})
}

// TestParentCancellationPreservesCause 验证调用方取消不会因传输层错误而误罚节点。
func TestParentCancellationPreservesCause(t *testing.T) {
	for _, cause := range []error{context.Canceled, errors.New("stop feeds")} {
		t.Run(cause.Error(), func(t *testing.T) {
			outer, cancel := context.WithCancel(t.Context())
			defer cancel()
			parent, stop := context.WithCancelCause(outer)
			defer stop(nil)
			var reports []selector.DoneInfo
			h := NewHealth(parent, HealthConfig{Reporter: reportFunc(func(_ context.Context, _, _ string, info selector.DoneInfo) {
				reports = append(reports, info)
			})}, HandshakeInfo{NodeID: "test", Operation: "Subscribe"})
			s, err := New(parent, nil, PumpConfig[int]{
				Health: h,
				Pump: func(ctx context.Context, p Pump[int]) error {
					p.Deliver(1)
					<-ctx.Done()
					return context.Canceled
				},
				WrapTerminal: func(err error) error { return fmt.Errorf("feed: %w", err) },
			})
			if err != nil {
				t.Fatal(err)
			}
			if v, err := s.Recv(t.Context()); err != nil || v != 1 {
				t.Fatal(v, err)
			}
			if cause == context.Canceled {
				cancel()
			} else {
				stop(cause)
			}
			if _, err := s.Recv(t.Context()); err == cause || !errors.Is(err, cause) {
				t.Fatal(err)
			}
			if len(reports) != 1 || reports[0].Outcome != selector.OutcomeObserved || reports[0].Err != nil {
				t.Fatal(reports)
			}
			if short, ok := selector.GetAttr(reports[0].Attrs, selector.KeyStreamShortLived); !ok || short {
				t.Fatal(reports)
			}
		})
	}
}

// TestCanceledRecvTakesPriority 验证已取消的接收不会取走缓冲数据或覆盖后续终态。
func TestCanceledRecvTakesPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := startPump(t, PumpConfig[int]{Pump: func(_ context.Context, p Pump[int]) error { p.Deliver(1); return io.EOF }})
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for i := range 2 {
			if _, err := s.Recv(ctx); err != context.Canceled {
				t.Fatal(err)
			}
			v, err := s.Recv(t.Context())
			if (i == 0 && (err != nil || v != 1)) || (i == 1 && err != io.EOF) {
				t.Fatal(v, err)
			}
		}
	})
}
