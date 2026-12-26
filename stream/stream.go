package stream

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultBuffer 是缓冲流在 Buffer 小于 1 时采用的默认缓冲区容量。
const DefaultBuffer = 1

// Stream 是单消费者长连接流的消费契约。
//
// 并发与生命周期约定：
//   - Recv 不支持多协程并发调用，并发进入时立即返回 ErrConcurrentRecv；
//   - 传给 Recv 的 ctx 仅限定本次等待，等待超时或取消不关闭流本身；
//   - Close 幂等，关闭流并等待内部读取与辅助协程（空闲看门狗、周期心跳）全部退出后返回，无残留协程；
//   - 流终止后仍排空缓冲区内已就绪的数据，缓冲排空后的 Recv 返回终止错误。
type Stream[T any] interface {
	// Recv 阻塞等待下一条数据项，直到收到数据、ctx 结束或流终止。
	// 调用时已结束的 ctx 优先于缓冲数据与终态错误，立即返回 ctx.Err()。
	Recv(ctx context.Context) (T, error)
	// Close 主动优雅关闭流并等待后台协程全部退出。多次调用幂等。
	Close() error
}

// Pump 暴露给协议读取循环（PumpFunc）的运行期句柄，封装背压豁免投递、活跃度刷新、发送串行化与
// 二阶段健康回灌。
type Pump[T any] interface {
	// Context 返回流自身的生命周期 ctx（在 Close、空闲超时、心跳失败或父 ctx 结束时被取消，
	// 可经 context.Cause 读取取消原因）。
	Context() context.Context
	// Deliver 把解码后的数据项投递给 Recv 调用方。在下游慢消费导致通道阻塞期间，空闲看门狗自动
	// 豁免（不把背压误判成上游静默）；投递成功后刷新活跃时间并返回 true，流已结束时返回 false。
	Deliver(item T) bool
	// SignalActivity 通知空闲看门狗上游刚到达有效帧（通常在收到数据帧、开始解码前调用）。
	SignalActivity()
	// Send 在流级发送锁下串行执行 fn（如回应服务端 Ping），与 Close 触发的 CloseSend 及周期 OnPing
	// 互斥，防止底层非并发安全的流写接口发生数据竞争。
	Send(fn func() error) error
	// Health 返回本条流的二阶段健康回灌器；未配置时返回空操作实现，调用方无需判 nil。
	Health() Health
}

// PumpFunc 驱动底层协议流的读取、解码与消息分发，直到流结束或发生错误。
// 返回 nil 表示正常 EOF；返回非 nil 错误时由流运行时结合 context.Cause 确定最终终止错误。
type PumpFunc[T any] func(ctx context.Context, p Pump[T]) error

// PumpConfig 配置通用缓冲流运行时的行为与协议回调。
type PumpConfig[T any] struct {
	// Pump 必填：驱动底层读取循环，在独立协程中运行。
	Pump PumpFunc[T]
	// Buffer 是生产与消费之间的缓冲条数；小于 1 时取 DefaultBuffer（1）。
	Buffer int
	// IdleTimeout 是允许上游无有效数据到达的最长静默时长；小于等于 0 时不启动空闲看门狗。
	// 下游慢消费导致 Deliver 阻塞期间自动豁免，不计入静默。
	IdleTimeout time.Duration
	// PingInterval 是客户端主动发送应用层心跳的周期；小于等于 0 或 OnPing 为 nil 时不启动心跳协程。
	PingInterval time.Duration
	// OnPing 在每个 PingInterval 到期时于流级发送锁内调用；返回非 nil 错误将终止整条流。
	OnPing func(ctx context.Context) error
	// Health 是本条流的二阶段健康回灌器；流退出时自动调用一次 ReportClosed(rawTerminal)。
	// 为 nil 时跳过健康回灌。
	Health Health
	// CloseSend 可选的半关闭回调（如 gRPC 双向流的 raw.CloseSend），在 Close 时取消流 ctx 之后于
	// 流级发送锁内调用，从结构上保证与 Pump.Send / OnPing 互斥且不会遗漏。
	CloseSend func() error
	// CloseConn 可选的底层连接关闭回调（如 conn.Close），在读取循环退出收尾阶段调用。
	CloseConn func() error
	// WrapTerminal 可选的终止错误包装回调（如包装为链专属的 *StreamError）；仅影响 Recv 看到的错误，
	// Health.ReportClosed 始终收到未包装的原始终止原因。
	WrapTerminal func(terminal error) error
	// Clock 可选时钟源，便于确定性测试；为 nil 时使用 time.Now。
	Clock func() time.Time
}

type bufferedStream[T any] struct {
	ctx        context.Context
	cancel     context.CancelCauseFunc
	cfg        PumpConfig[T]
	results    chan T
	done       chan struct{}
	terminal   error // 由 readLoop 写入，关闭 results 后才可读。
	receiving  atomic.Bool
	closeOnce  sync.Once
	sendMu     sync.Mutex
	helpers    sync.WaitGroup
	idleMu     sync.Mutex
	delivering bool
	lastActive time.Time
}

// New 启动单消费者缓冲流。传入的 cancel 应当取消 ctx，本包也可在其为空时自行派生。
func New[T any](ctx context.Context, cancel context.CancelCauseFunc, cfg PumpConfig[T]) (Stream[T], error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if cfg.Pump == nil {
		return nil, errors.New("stream: missing pump")
	}
	if cancel == nil {
		ctx, cancel = context.WithCancelCause(ctx)
	}
	if cfg.Buffer < 1 {
		cfg.Buffer = DefaultBuffer
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Health == nil {
		cfg.Health = noopHealth{}
	}
	s := &bufferedStream[T]{ctx: ctx, cancel: cancel, cfg: cfg, results: make(chan T, cfg.Buffer), done: make(chan struct{})}
	if cfg.IdleTimeout > 0 {
		s.lastActive = cfg.Clock()
		s.helpers.Go(s.watchIdle)
	}
	if cfg.PingInterval > 0 && cfg.OnPing != nil {
		s.helpers.Go(s.pingLoop)
	}
	go s.readLoop()
	return s, nil
}

func (s *bufferedStream[T]) Recv(ctx context.Context) (T, error) {
	var zero T
	if ctx == nil {
		return zero, ErrNilContext
	}
	if !s.receiving.CompareAndSwap(false, true) {
		return zero, ErrConcurrentRecv
	}
	defer s.receiving.Store(false)
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	// 只读 results，避免流 ctx 的取消先于终态发布而吞掉缓冲数据或包装错误。
	select {
	case item, ok := <-s.results:
		if !ok {
			return zero, s.terminal
		}
		return item, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (s *bufferedStream[T]) Close() error {
	s.closeOnce.Do(func() {
		s.cancel(ErrClosed)
		if s.cfg.CloseSend != nil {
			s.sendMu.Lock()
			defer s.sendMu.Unlock()
			_ = s.cfg.CloseSend()
		}
	})
	<-s.done
	return nil
}

func (s *bufferedStream[T]) Context() context.Context { return s.ctx }

func (s *bufferedStream[T]) Health() Health { return s.cfg.Health }

func (s *bufferedStream[T]) Deliver(item T) bool {
	if s.ctx.Err() != nil {
		return false
	}
	if s.cfg.IdleTimeout > 0 {
		s.idleMu.Lock()
		s.delivering = true
		s.idleMu.Unlock()
		defer func() {
			s.idleMu.Lock()
			s.delivering = false
			s.idleMu.Unlock()
		}()
	}
	select {
	case s.results <- item:
		s.SignalActivity()
		return true
	case <-s.ctx.Done():
		return false
	}
}

func (s *bufferedStream[T]) SignalActivity() {
	if s.cfg.IdleTimeout > 0 {
		s.idleMu.Lock()
		s.lastActive = s.cfg.Clock()
		s.idleMu.Unlock()
	}
}

func (s *bufferedStream[T]) Send(fn func() error) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if err := context.Cause(s.ctx); err != nil {
		return err
	}
	return fn()
}

func (s *bufferedStream[T]) readLoop() {
	raw := s.cfg.Pump(s.ctx, s)
	if cause := context.Cause(s.ctx); cause != nil {
		raw = cause
	} else if raw == nil {
		raw = io.EOF
	}
	s.cancel(raw)
	// 在上述检查和 cancel 之间发生的第一次取消仍然优先。
	if cause := context.Cause(s.ctx); cause != nil {
		raw = cause
	}
	s.helpers.Wait()
	if s.cfg.CloseConn != nil {
		s.sendMu.Lock()
		_ = s.cfg.CloseConn()
		s.sendMu.Unlock()
	}
	s.terminal = raw
	if s.cfg.WrapTerminal != nil {
		s.terminal = s.cfg.WrapTerminal(raw)
	}
	s.cfg.Health.ReportClosed(raw)
	// 收到终态错误的消费者可以立即重新选点，故必须先完成断流回灌。
	close(s.results)
	close(s.done)
}

func (s *bufferedStream[T]) watchIdle() {
	timer := time.NewTimer(s.cfg.IdleTimeout)
	defer timer.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-timer.C:
			// 只在到期时复查最后活跃时间，不需要每帧唤醒看门狗。
			s.idleMu.Lock()
			remaining := s.cfg.IdleTimeout
			if !s.delivering {
				remaining -= s.cfg.Clock().Sub(s.lastActive)
			}
			if remaining <= 0 {
				s.cancel(ErrIdleTimeout)
				s.idleMu.Unlock()
				return
			}
			s.idleMu.Unlock()
			timer.Reset(remaining)
		}
	}
}

func (s *bufferedStream[T]) pingLoop() {
	ticker := time.NewTicker(s.cfg.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if err := s.Send(func() error { return s.cfg.OnPing(s.ctx) }); err != nil {
				s.cancel(err)
				return
			}
		}
	}
}
