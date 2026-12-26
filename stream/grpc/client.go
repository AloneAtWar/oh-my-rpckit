package grpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	kratosTransport "github.com/go-kratos/kratos/v3/transport"
	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

const (
	// DefaultConnectTimeout 是等待 gRPC 连接进入 Ready 状态的默认超时时间。
	DefaultConnectTimeout = 5 * time.Second
	// DefaultIdleTimeout 是默认流空闲超时时间。
	DefaultIdleTimeout = 30 * time.Second
	// DefaultMaxRecvMessageSize 是默认单条 gRPC 接收消息上限（32 MiB）。
	DefaultMaxRecvMessageSize = 32 * 1024 * 1024
	// DefaultStreamBuffer 是默认流缓冲区条数。
	DefaultStreamBuffer = stream.DefaultBuffer
)

// Opener 是 gRPC 流式建流器的公共契约：自身零后台协程、没有 Close，可安全并发调用 Open。
// 每次 Open 依次经过 Peer 补齐、Transporter 注入、Kratos 中间件链、选点、拨号就绪等待与两阶段握手，
// 返回由 stream.Stream[T] 管理的单消费者流。
type Opener[Req, T any] interface {
	// Open 发起一次订阅建流，返回受控的 stream.Stream[T]。ctx 拥有所建流及其底层连接的完整生命周期；
	// ctx 为 nil 时返回包装 stream.ErrNilContext 的错误。
	Open(ctx context.Context, req Req) (stream.Stream[T], error)
}

// NodeHeadersFunc 按本次命中的节点动态返回出站 gRPC metadata（如从调用方配置里按 node.ID() 查找
// 节点专属的 x-token / authorization）。敏感凭据必须经此回调或静态头提供，严禁放进 Node.Metadata。
type NodeHeadersFunc func(node selector.Node) map[string]string

// HandshakeFunc 在已进入 Ready 状态的底层 gRPC 连接上开启原始流并发送首帧订阅请求。
//
// 参数约定：
//   - streamCtx 绑定本条流的完整生命周期，且已附加静态头与 NodeHeadersFunc 产出的出站 metadata；
//   - conn 是本次订阅专用的 *grpc.ClientConn，握手失败或流退出时由 Opener / stream 统一关闭；
//   - node 是本次命中的节点（直连模式 ID 为 stream.DirectNodeID），地址写入日志或 StreamError 前应调用 RedactEndpoint；
//   - req 是经过 Kratos 中间件链之后的订阅请求参数。
//
// HandshakeFunc 返回 nil error 即表示握手完成：Opener 随即以 OutcomeObserved + StreamEventOpened
// 结清 Select 返回的 DoneFunc，并依据返回的 StreamSpec 启动受控流。
type HandshakeFunc[Req, T any] func(streamCtx context.Context, conn *stdgrpc.ClientConn, node selector.Node, req Req) (StreamSpec[T], error)

// StreamSpec 描述一条握手完成的 gRPC 流移交给通用流运行时所需的协议回调。
type StreamSpec[T any] struct {
	// Pump 必填：驱动底层 gRPC 流的读取、解码与消息分发循环，经 stream.Pump[T] 投递数据、响应心跳
	// 并回灌健康与水位。
	Pump stream.PumpFunc[T]
	// CloseSend 可选：流主动关闭时在流级发送锁下调用的半关闭回调（通常直接传 raw.CloseSend），
	// 从结构上避免与 Pump.Send / OnPing 竞态或遗漏 CloseSend。
	CloseSend func() error
	// OnPing 可选：客户端主动周期心跳回调；在配置了正数 PingInterval 且 OnPing 非 nil 时生效，
	// 自动在流级发送锁内执行。
	OnPing func(ctx context.Context) error
	// WrapTerminal 可选：把最终终止错误包装成链或业务专属错误（如 *StreamError）；
	// 两阶段健康回灌（ReportClosed）始终收到未包装的原始终止原因。
	WrapTerminal func(terminal error) error
}

// OpenSpec 描述一种具体 gRPC 流式协议接入 Opener 所需的静态元信息与握手回调。
type OpenSpec[Req, T any] struct {
	// Kind 是注入 Kratos Transporter 的 Kind；为空时回退到 KindGRPCStream。
	Kind kratosTransport.Kind
	// Operation 是逻辑操作名（写入 Transporter.Operation），如 "solanageyser.SubscribeBlocks"；
	// 为空时回退到 Method。
	Operation string
	// Method 必填：线协议 gRPC 方法名（如 "Subscribe"、"StreamData"），同时写入 Transporter.Method、
	// RequestHeader 的 x-method 键，并作为 selector.WithOperation 的操作名。为空时构造期返回 ErrEmptyMethod。
	Method string
	// RequestHeaders 可选：进入中间件链前按 req 生成附加到 Transporter.RequestHeader 的只读元数据
	// （如 x-commitment、x-from-slot、x-stream、x-from-block）；仅用于观测，不得包含敏感凭据。
	RequestHeaders func(req Req) map[string]string
	// Handshake 必填：完成具体 protobuf 协议的开流与首帧订阅握手；为 nil 时构造期返回 ErrNilHandshake。
	Handshake HandshakeFunc[Req, T]
}

// DefaultKeepalive 返回 gRPC 长连接客户端推荐的默认 keepalive 参数（10s 探测、5s 超时、允许无流保活）。
func DefaultKeepalive() keepalive.ClientParameters {
	return keepalive.ClientParameters{
		Time:                10 * time.Second,
		Timeout:             5 * time.Second,
		PermitWithoutStream: true,
	}
}

type opener[Req, T any] struct {
	endpoint string
	direct   selector.Node
	spec     OpenSpec[Req, T]
	cfg      options
}

// NewOpener 创建可并发复用的建流器。仅在 Open 时选点和建立独立连接。
func NewOpener[Req, T any](endpoint string, spec OpenSpec[Req, T], opts ...Option) (Opener[Req, T], error) {
	if spec.Method == "" {
		return nil, ErrEmptyMethod
	}
	if spec.Handshake == nil {
		return nil, ErrNilHandshake
	}
	if spec.Kind == "" {
		spec.Kind = KindGRPCStream
	}
	if spec.Operation == "" {
		spec.Operation = spec.Method
	}
	cfg, err := resolveOptions(opts)
	if err != nil {
		return nil, err
	}
	o := &opener[Req, T]{endpoint: redactURL(endpoint), cfg: cfg, spec: spec}
	if cfg.sel == nil && strings.TrimSpace(endpoint) != "" {
		o.direct, err = selector.NewNode(stream.DirectNodeID, directScheme(endpoint), endpoint)
		if err != nil {
			return nil, err
		}
	}
	return o, nil
}

func (o *opener[Req, T]) Open(ctx context.Context, req Req) (stream.Stream[T], error) {
	if ctx == nil {
		return nil, fmt.Errorf("stream/grpc: open: %w", stream.ErrNilContext)
	}
	if _, ok := selector.FromPeerContext(ctx); !ok {
		ctx = selector.NewPeerContext(ctx, &selector.Peer{})
	}
	ctx = o.withTransport(ctx, req)
	handler := middleware.Chain(o.cfg.middlewares...)(func(ctx context.Context, v any) (any, error) {
		request, ok := v.(Req)
		if !ok && v != nil {
			return nil, fmt.Errorf("stream/grpc: unexpected request type %T", v)
		}
		return o.open(ctx, request)
	})
	reply, err := handler(ctx, req)
	s, _ := reply.(stream.Stream[T])
	if err != nil {
		if s != nil {
			_ = s.Close()
		}
		return nil, err
	}
	if s == nil {
		return nil, errors.New("stream/grpc: middleware returned no stream")
	}
	return s, nil
}

func (o *opener[Req, T]) pick(ctx context.Context) (selector.Node, selector.DoneFunc, error) {
	if o.cfg.sel != nil {
		return o.cfg.sel.Select(ctx, selector.WithOperation(o.spec.Method))
	}
	if o.direct == nil {
		return nil, nil, ErrEmptyEndpoint
	}
	peer, _ := selector.FromPeerContext(ctx)
	peer.SetNode(o.direct)
	return o.direct, nil, nil
}

func (o *opener[Req, T]) open(ctx context.Context, req Req) (stream.Stream[T], error) {
	start := o.cfg.health.Clock()
	node, done, err := o.pick(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := o.cfg.dial(ctx, node.Address())
	if err != nil {
		o.failed(ctx, done, start, err)
		return nil, err
	}
	streamCtx, cancel := context.WithCancelCause(ctx)
	// 在中间件恢复 panic 之前释放本次建流持有的资源。不把 panic 内容写入节点反馈。
	settled, transferred := false, false
	defer func() {
		if transferred {
			return
		}
		cause := err
		if cause == nil {
			cause = errors.New("stream/grpc: stream setup aborted")
		}
		cancel(cause)
		_ = conn.Close()
		if !settled && done != nil {
			if err == nil {
				done(ctx, selector.DoneInfo{Err: cause, Outcome: selector.OutcomeNodeError})
			} else {
				o.failed(ctx, done, start, err)
			}
		}
	}()
	streamCtx = o.withMetadata(streamCtx, node)
	spec, err := o.spec.Handshake(streamCtx, conn, node, req)
	if err == nil && spec.Pump == nil {
		err = errors.New("stream/grpc: handshake returned no pump")
	}
	if err != nil {
		return nil, err
	}
	info := stream.HandshakeInfo{
		NodeID:    node.ID(),
		Operation: o.spec.Method,
		StreamID:  selector.NextStreamID(),
		Handshake: o.cfg.health.Clock().Sub(start),
	}
	settled = true
	if done != nil {
		done(ctx, selector.DoneInfo{
			Outcome:  selector.OutcomeObserved,
			Duration: info.Handshake,
			Attrs:    stream.Attrs(selector.StreamEventOpened, info.StreamID),
		})
	}
	health := stream.NewHealth(ctx, o.cfg.health, info)
	s, err := stream.New(streamCtx, cancel, stream.PumpConfig[T]{
		Pump:         spec.Pump,
		Buffer:       o.cfg.buffer,
		IdleTimeout:  o.cfg.idleTimeout,
		PingInterval: o.cfg.pingInterval,
		OnPing:       spec.OnPing,
		Health:       health,
		CloseSend:    spec.CloseSend,
		CloseConn:    conn.Close,
		WrapTerminal: spec.WrapTerminal,
		Clock:        o.cfg.health.Clock,
	})
	if err != nil {
		health.ReportClosed(err)
		return nil, err
	}
	transferred = true
	return s, nil
}

func (o *opener[Req, T]) failed(ctx context.Context, done selector.DoneFunc, start time.Time, err error) {
	if done != nil {
		done(ctx, selector.DoneInfo{Err: err, Duration: o.cfg.health.Clock().Sub(start), Outcome: o.cfg.health.Classifier.ClassifyOpen(ctx, err)})
	}
}

func (o *opener[Req, T]) withMetadata(ctx context.Context, node selector.Node) context.Context {
	if len(o.cfg.headers) == 0 && o.cfg.nodeHeaders == nil {
		return ctx
	}
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.MD{}
	}
	for k, v := range o.cfg.headers {
		md.Set(k, v)
	}
	if o.cfg.nodeHeaders != nil {
		for k, v := range o.cfg.nodeHeaders(node) {
			md.Set(k, v)
		}
	}
	return metadata.NewOutgoingContext(ctx, md)
}
