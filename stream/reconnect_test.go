package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

type feed struct {
	id         string
	closed     bool
	closeDelay time.Duration
}

func (f *feed) Close() error {
	time.Sleep(f.closeDelay)
	f.closed = true
	return nil
}

type picks []selector.PickRequest

func (p *picks) Pick(_ context.Context, req selector.PickRequest, nodes []selector.Node) (selector.Node, selector.DoneFunc, error) {
	*p = append(*p, req)
	return nodes[0], func(context.Context, selector.DoneInfo) {}, nil
}

func feedPool(t *testing.T, p *picks, ids ...string) (*selector.DefaultSelector, *selector.DrainNotifier, []selector.Node) {
	t.Helper()
	sel := selector.NewDefaultSelector(p)
	drain := selector.NewDrainNotifier(sel)
	var nodes []selector.Node
	for _, id := range ids {
		n, err := selector.NewNode(id, "grpc", "grpc://"+id)
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
	}
	drain.Apply(nodes)
	return sel, drain, nodes
}

func subscribe(sel selector.Selector) func(context.Context) (*feed, error) {
	return func(ctx context.Context) (*feed, error) {
		node, done, err := sel.Select(ctx, selector.WithOperation("Subscribe"))
		if err != nil {
			return nil, fmt.Errorf("select: %w", err)
		}
		done(ctx, selector.DoneInfo{Outcome: selector.OutcomeObserved})
		return &feed{id: node.ID()}, nil
	}
}

func retry(t *testing.T, cfg ReconnectConfig) Reconnector[*feed] {
	t.Helper()
	r, err := NewReconnector[*feed](cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// TestRetryValidation 验证重连配置、回调和退避抖动边界。
func TestRetryValidation(t *testing.T) {
	for _, cfg := range []ReconnectConfig{{StableAfter: -1}, {DrainGrace: -1}, {Jitter: -.1}, {Jitter: 1.1}, {Jitter: math.NaN()}} {
		if _, err := NewReconnector[*feed](cfg); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
	r := retry(t, ReconnectConfig{})
	if err := r.Run(nil, ReconnectHandler[*feed]{}); err != ErrNilContext {
		t.Fatal(err)
	}
	for _, h := range []ReconnectHandler[*feed]{{Open: subscribe(nil)}, {Consume: func(context.Context, *feed) (int, error) { return 0, io.EOF }}} {
		if err := r.Run(t.Context(), h); err == nil {
			t.Fatal("missing callback accepted")
		}
	}
	for range 100 {
		d := jittered(time.Second, .2)
		if d < 800*time.Millisecond || d > 1200*time.Millisecond || jittered(math.MaxInt64, 1) < 0 {
			t.Fatal(d)
		}
	}
}

// TestRejectedAndMixedPool 验证拒绝、混合故障与致命错误的不同终止条件。
func TestRejectedAndMixedPool(t *testing.T) {
	rejected := errors.New("bad token")
	fatal := errors.New("bad start height")
	for _, tc := range []struct {
		name     string
		failures []error
		nodes    []string
		want     error
		hooks    int
	}{
		{"all rejected", []error{rejected, rejected}, []string{"a", "b"}, ErrAllNodesRejected, 3},
		{"mixed", []error{rejected, io.ErrUnexpectedEOF, fatal}, []string{"a", "b", "a"}, fatal, 4},
		{"fatal", []error{fatal}, []string{"a"}, fatal, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []string
			var ps picks
			sel, _, _ := feedPool(t, &ps, "a", "b")
			var hooks, before int
			var delays []time.Duration
			peers := map[*selector.Peer]bool{}
			cfg := ReconnectConfig{Classifier: FailureClassifierFunc(func(err error) FailureClass {
				switch err {
				case rejected:
					return FailureRejected
				case fatal:
					return FailureFatal
				default:
					return FailureRetryable
				}
			}), Sleep: func(_ context.Context, d time.Duration) bool { delays = append(delays, d); return len(delays) < 5 }}
			err := retry(t, cfg).Run(t.Context(), ReconnectHandler[*feed]{
				BeforeOpen: func(context.Context) error { before++; return nil },
				Open: func(ctx context.Context) (*feed, error) {
					peer, ok := selector.FromPeerContext(ctx)
					if !ok || peers[peer] || peer.Node() != nil {
						t.Fatal("missing fresh peer")
					}
					peers[peer] = true
					f, err := subscribe(sel)(ctx)
					if err != nil {
						return nil, err
					}
					seen = append(seen, f.id)
					return nil, tc.failures[len(seen)-1]
				},
				Consume: func(context.Context, *feed) (int, error) { t.Fatal("unexpected success"); return 0, nil },
				Hooks:   ReconnectHooks{OnError: func(context.Context, error) { hooks++ }},
			})
			if err != tc.want || !slices.Equal(seen, tc.nodes) || hooks != tc.hooks || before != hooks || len(delays) != hooks-1 {
				t.Fatal(err, seen, hooks, before, delays)
			}
			for _, d := range delays {
				if d != DefaultMinBackoff {
					t.Fatal(delays)
				}
			}
		})
	}
}

// TestRetryAfterOverflowAndFilteredErrors 验证退避上限、限流时长和故障过滤。
func TestRetryAfterOverflowAndFilteredErrors(t *testing.T) {
	rate := fmt.Errorf("retry: %w", &selector.UnavailableError{Reason: selector.ReasonRateLimited, RetryAfter: 10 * time.Second})
	failures := []error{rate, ErrClosed, context.Canceled, io.EOF}
	var got []time.Duration
	var reported []error
	cfg := ReconnectConfig{MinBackoff: time.Second, MaxBackoff: 7 * time.Second, Sleep: func(_ context.Context, d time.Duration) bool { got = append(got, d); return len(got) < 4 }}
	h := ReconnectHandler[*feed]{
		Open:    func(context.Context) (*feed, error) { return nil, failures[len(got)] },
		Consume: func(context.Context, *feed) (int, error) { return 0, nil },
		Hooks:   ReconnectHooks{OnError: func(_ context.Context, err error) { reported = append(reported, err) }},
	}
	if err := retry(t, cfg).Run(t.Context(), h); err != nil ||
		!slices.Equal(got, []time.Duration{10 * time.Second, 2 * time.Second, 4 * time.Second, 7 * time.Second}) ||
		!slices.Equal(reported, []error{rate, io.EOF}) {
		t.Fatal(err, got, reported)
	}
	got = nil
	cfg.MinBackoff, cfg.MaxBackoff = math.MaxInt64-1, math.MaxInt64
	if err := retry(t, cfg).Run(t.Context(), h); err != nil || got[1] != math.MaxInt64 {
		t.Fatal(err, got)
	}
	cfg.Classifier = FailureClassifierFunc(func(error) FailureClass { return FailureRejected })
	got = nil
	if err := retry(t, cfg).Run(t.Context(), h); err != rate || len(got) != 0 {
		t.Fatal(err, got)
	}
}

// TestStableFeedResetsPoolAndBackoff 验证稳定后仅保留本次的拒绝节点。
func TestStableFeedResetsPoolAndBackoff(t *testing.T) {
	for _, class := range []FailureClass{FailureRetryable, FailureRejected} {
		t.Run(class.String(), func(t *testing.T) {
			var ps picks
			sel, _, _ := feedPool(t, &ps, "a", "b", "c")
			var delays []time.Duration
			now := time.Time{}
			cfg := ReconnectConfig{Clock: func() time.Time { return now }, StableAfter: time.Minute, MinBackoff: 1, MaxBackoff: 10,
				Sleep: func(_ context.Context, d time.Duration) bool { delays = append(delays, d); return len(delays) < 3 },
				Classifier: FailureClassifierFunc(func(err error) FailureClass {
					if err == io.EOF {
						return class
					}
					return FailureRetryable
				})}
			err := retry(t, cfg).Run(t.Context(), ReconnectHandler[*feed]{
				Open: subscribe(sel),
				Consume: func(_ context.Context, f *feed) (int, error) {
					if f.id == "b" {
						now = now.Add(time.Minute)
						return 1, io.EOF
					}
					return 1, io.ErrUnexpectedEOF
				},
			})
			var want []string
			if class == FailureRejected {
				want = []string{"b"}
			}
			if err != nil || !slices.Equal(delays, []time.Duration{1, 1, 2}) ||
				!slices.Equal(ps[1].Exclude, []string{"a"}) || !slices.Equal(ps[2].Exclude, want) {
				t.Fatal(err, delays, ps)
			}
		})
	}
}

// TestDrainGraceFlapAndStableSwitch 验证抖动恢复、二次监听和稳定后立即换点。
func TestDrainGraceFlapAndStableSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ps picks
		sel, drain, nodes := feedPool(t, &ps, "a", "b", "c")
		var delays []time.Duration
		cfg := ReconnectConfig{MinBackoff: 1, MaxBackoff: 10, DrainWatcher: drain, DrainGrace: time.Second, StableAfter: time.Second,
			Sleep: func(ctx context.Context, d time.Duration) bool {
				if d == time.Second {
					return waitBackoff(ctx, d)
				}
				delays = append(delays, d)
				return len(delays) < 2
			}}
		var drained []string
		var errs []error
		var live *feed
		err := retry(t, cfg).Run(t.Context(), ReconnectHandler[*feed]{
			Open: subscribe(sel),
			Consume: func(ctx context.Context, f *feed) (int, error) {
				if f.id != "b" {
					return 0, io.EOF
				}
				live = f
				synctest.Wait()
				drain.Apply(nodes[2:])
				synctest.Wait()
				drain.Apply(nodes)
				time.Sleep(2 * time.Second)
				synctest.Wait()
				if ctx.Err() != nil {
					t.Error("switched on temporary flap")
				}
				drain.Apply(nodes[2:])
				start := time.Now()
				<-ctx.Done()
				if time.Since(start) != time.Second {
					t.Error("wrong grace period")
				}
				return 1, ctx.Err()
			},
			Hooks: ReconnectHooks{
				OnError: func(_ context.Context, err error) { errs = append(errs, err) },
				OnDrained: func(_ context.Context, id string) {
					if !live.closed {
						t.Error("not closed")
					}
					drained = append(drained, id)
				},
			},
		})
		if err != nil || !slices.Equal(delays, []time.Duration{1, 1}) ||
			!slices.Equal(errs, []error{io.EOF, io.EOF}) || !slices.Equal(drained, []string{"b"}) || len(ps) != 3 ||
			len(ps[2].Exclude) != 0 {
			t.Fatal(err, delays, errs, drained, ps)
		}
	})
}

// TestFailureDuringGraceJoinsWatcher 验证宽限期内真实故障发生后等待监听退出。
func TestFailureDuringGraceJoinsWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ps picks
		sel, drain, nodes := feedPool(t, &ps, "a", "b")
		grace := make(chan struct{})
		exited := make(chan struct{})
		cfg := ReconnectConfig{DrainWatcher: drain, DrainGrace: time.Hour, Sleep: func(ctx context.Context, d time.Duration) bool {
			if d != time.Hour {
				return true
			}
			close(grace)
			<-ctx.Done()
			time.Sleep(time.Second)
			close(exited)
			return false
		}}
		stop := errors.New("capacity exhausted")
		var reported error
		err := retry(t, cfg).Run(t.Context(), ReconnectHandler[*feed]{
			BeforeOpen: func(context.Context) error {
				if len(ps) == 2 {
					return stop
				}
				return nil
			},
			Open: subscribe(sel),
			Consume: func(_ context.Context, f *feed) (int, error) {
				if f.id == "a" {
					drain.Apply(nodes[1:])
					<-grace
					return 0, io.ErrUnexpectedEOF
				}
				return 0, ErrClosed
			},
			Hooks: ReconnectHooks{OnDrained: func(context.Context, string) { t.Error("failure counted as drain") }, OnError: func(_ context.Context, err error) {
				select {
				case <-exited:
				default:
					t.Error("watcher still running")
				}
				reported = err
			}},
		})
		if err != stop || reported != io.ErrUnexpectedEOF || !slices.Equal(ps[1].Exclude, []string{"a"}) {
			t.Fatal(err, reported, ps)
		}
	})
}

// TestFailureWinsWhenCloseOutlastsGrace 验证慢关闭期间的摘除不覆盖真实断流。
func TestFailureWinsWhenCloseOutlastsGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ps picks
		sel, drain, _ := feedPool(t, &ps, "a")
		start := time.Now()
		canceledAt := time.Duration(-1)
		cfg := ReconnectConfig{DrainWatcher: drain, DrainGrace: time.Second,
			Classifier: FailureClassifierFunc(func(error) FailureClass { return FailureFatal }),
			Sleep: func(ctx context.Context, d time.Duration) bool {
				ok := waitBackoff(ctx, d)
				canceledAt = time.Since(start)
				return ok
			},
		}
		err := retry(t, cfg).Run(t.Context(), ReconnectHandler[*feed]{
			Open: subscribe(sel),
			Consume: func(_ context.Context, f *feed) (int, error) {
				drain.Apply(nil)
				synctest.Wait()
				f.closeDelay = 2 * time.Second
				return 0, io.ErrUnexpectedEOF
			},
			Hooks: ReconnectHooks{OnDrained: func(context.Context, string) { t.Fatal("late drain hid stream failure") }},
		})
		if err != io.ErrUnexpectedEOF || canceledAt != 0 || time.Since(start) != 2*time.Second {
			t.Fatal(err, canceledAt, time.Since(start))
		}
	})
}

// TestRejectedCannotBeDowngraded 验证同轮临时故障不能覆盖既有拒绝记录。
func TestRejectedCannotBeDowngraded(t *testing.T) {
	cfg := ReconnectConfig{Classifier: FailureClassifierFunc(func(err error) FailureClass {
		if err == io.EOF {
			return FailureRejected
		}
		return FailureRetryable
	})}
	state := retryState{excluded: make(exclusion)}
	for _, err := range []error{io.EOF, io.ErrUnexpectedEOF} {
		if stop := state.failure(t.Context(), cfg, ReconnectHooks{}, "a", false, err); stop != nil {
			t.Fatal(stop)
		}
	}
	if !state.excluded.allRejected() {
		t.Fatal(state.excluded)
	}
}

type drainFunc func(string) <-chan struct{}

func (f drainFunc) Drained(id string) <-chan struct{} { return f(id) }
func (drainFunc) IsActive(string) bool                { return false }

// TestDirectFeedIgnoresDrainAndStopsOnRejection 验证直连拒绝立刻停机且不订阅拓扑。
func TestDirectFeedIgnoresDrainAndStopsOnRejection(t *testing.T) {
	var ps picks
	sel, _, _ := feedPool(t, &ps, DirectNodeID)
	rejected := errors.New("unauthenticated")
	notified := make(chan struct{})
	close(notified)
	cfg := ReconnectConfig{
		DrainWatcher: drainFunc(func(string) <-chan struct{} { t.Error("direct stream watched drain"); return notified }),
		Classifier:   FailureClassifierFunc(func(error) FailureClass { return FailureRejected }),
		Sleep:        func(context.Context, time.Duration) bool { t.Fatal("retried rejection"); return false },
	}
	err := retry(t, cfg).Run(t.Context(), ReconnectHandler[*feed]{
		Open: subscribe(sel),
		Consume: func(ctx context.Context, f *feed) (int, error) {
			if f.id != DirectNodeID || ctx.Err() != nil {
				t.Fatal(f, ctx.Err())
			}
			return 0, rejected
		},
	})
	if err != rejected || len(ps) != 1 {
		t.Fatal(err, ps)
	}
}

// TestBeforeOpenCancellationAndNilStream 验证前置钩子取消后不尝试建流，且拒绝空流。
func TestBeforeOpenCancellationAndNilStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	h := ReconnectHandler[*feed]{
		BeforeOpen: func(context.Context) error { cancel(); return nil },
		Open:       func(context.Context) (*feed, error) { calls++; return nil, nil }, //nolint:nilnil // 刻意模拟建流回调违约。
		Consume:    func(context.Context, *feed) (int, error) { t.Fatal("consumed nil"); return 0, nil },
	}
	r := retry(t, ReconnectConfig{})
	if err := r.Run(ctx, h); err != nil || calls != 0 {
		t.Fatal(err, calls)
	}
	h.BeforeOpen = nil
	if err := r.Run(t.Context(), h); err == nil || calls != 1 {
		t.Fatal(err, calls)
	}
}

// TestDrainBetweenPickAndWatch 验证选点后、监听前摘除节点时能读到已关闭的通知。
func TestDrainBetweenPickAndWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ps picks
		sel, drain, nodes := feedPool(t, &ps, "a", "b")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var switched string
		err := retry(t, ReconnectConfig{DrainWatcher: drain}).Run(ctx, ReconnectHandler[*feed]{
			Open: func(ctx context.Context) (*feed, error) {
				f, err := subscribe(sel)(ctx)
				drain.Apply(nodes[1:])
				return f, err
			},
			Consume: func(ctx context.Context, f *feed) (int, error) {
				if f.id == "b" {
					cancel()
				}
				<-ctx.Done()
				return 0, ctx.Err()
			},
			Hooks: ReconnectHooks{OnDrained: func(_ context.Context, id string) { switched = id }},
		})
		if err != nil || switched != "a" || len(ps) != 2 || len(ps[1].Exclude) != 0 {
			t.Fatal(err, switched, ps)
		}
	})
}

// TestRunJoinsBlockedDrainSubscription 验证父上下文取消后仍等待阻塞的监听注册退出。
func TestRunJoinsBlockedDrainSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ps picks
		sel, _, _ := feedPool(t, &ps, "a")
		entered, release := make(chan struct{}), make(chan struct{})
		watcher := drainFunc(func(string) <-chan struct{} { close(entered); <-release; return nil })
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		r := retry(t, ReconnectConfig{DrainWatcher: watcher})
		go func() {
			result <- r.Run(ctx, ReconnectHandler[*feed]{
				Open:    subscribe(sel),
				Consume: func(ctx context.Context, _ *feed) (int, error) { <-ctx.Done(); return 0, ctx.Err() },
			})
		}()
		<-entered
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("returned before watcher: %v", err)
		default:
		}
		close(release)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})
}
