package stream

import (
	"context"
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
