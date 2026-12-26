package grpc

import (
	"strings"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// Option 配置 gRPC 建流器。
type Option func(*options)

type options struct {
	sel                                       selector.Selector
	selectorSet, reporterSet                  bool
	health                                    stream.HealthConfig
	middlewares                               []middleware.Middleware
	headers                                   map[string]string
	nodeHeaders                               NodeHeadersFunc
	dialOptions                               []stdgrpc.DialOption
	creds                                     credentials.TransportCredentials
	connectTimeout, idleTimeout, pingInterval time.Duration
	keepalive                                 keepalive.ClientParameters
	maxRecvMessageSize, buffer                int
}

func resolveOptions(opts []Option) (options, error) {
	cfg := options{
		health:         stream.DefaultHealthConfig(),
		keepalive:      DefaultKeepalive(),
		connectTimeout: DefaultConnectTimeout,
		idleTimeout:    DefaultIdleTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.selectorSet && cfg.sel == nil {
		return cfg, ErrNilSelector
	}
	if !cfg.reporterSet {
		cfg.health.Reporter, _ = cfg.sel.(selector.Reporter)
	}
	if cfg.health.Classifier == nil {
		cfg.health.Classifier = DefaultClassifier()
	}
	if cfg.health.Clock == nil {
		cfg.health.Clock = time.Now
	}
	if cfg.maxRecvMessageSize <= 0 {
		cfg.maxRecvMessageSize = DefaultMaxRecvMessageSize
	}
	if cfg.buffer < 1 {
		cfg.buffer = DefaultStreamBuffer
	}
	return cfg, nil
}

// WithSelector 指定选点器，显式传入 nil 是构造错误。多次设置以最后一次为准。
func WithSelector(sel selector.Selector) Option {
	return func(o *options) { o.sel, o.selectorSet = sel, true }
}

// WithReporter 覆盖选点器提供的回灌通道，显式传入 nil 关闭带外回灌。
func WithReporter(r selector.Reporter) Option {
	return func(o *options) { o.health.Reporter, o.reporterSet = r, true }
}

// WithClassifier 覆盖建流和断流的结论分类器，nil 使用默认分类器。
func WithClassifier(c stream.OutcomeClassifier) Option {
	return func(o *options) { o.health.Classifier = c }
}

// WithMiddlewares 按传入顺序追加包裹建流过程的中间件。
func WithMiddlewares(m ...middleware.Middleware) Option {
	return func(o *options) {
		for _, mw := range m {
			if mw != nil {
				o.middlewares = append(o.middlewares, mw)
			}
		}
	}
}

// WithHeaders 复制静态出站头，不把凭据暴露给 Transporter。
func WithHeaders(headers map[string]string) Option {
	snapshot := make(map[string]string, len(headers))
	for k, v := range headers {
		snapshot[strings.ToLower(k)] = v
	}
	return func(o *options) { o.headers = snapshot }
}

// WithNodeHeaders 为命中节点生成专属出站头，同名键覆盖静态头。
func WithNodeHeaders(fn NodeHeadersFunc) Option { return func(o *options) { o.nodeHeaders = fn } }

// WithDialOptions 在默认拨号选项后追加底层 gRPC 选项。
func WithDialOptions(opts ...stdgrpc.DialOption) Option {
	return func(o *options) {
		for _, opt := range opts {
			if opt != nil {
				o.dialOptions = append(o.dialOptions, opt)
			}
		}
	}
}

// WithTransportCredentials 覆盖协议默认传输凭据。
func WithTransportCredentials(creds credentials.TransportCredentials) Option {
	return func(o *options) { o.creds = creds }
}

// WithConnectTimeout 限制初次连接就绪等待，非正值跳过等待。
func WithConnectTimeout(d time.Duration) Option { return func(o *options) { o.connectTimeout = d } }

// WithIdleTimeout 设置业务数据空闲超时，非正值关闭看门狗。
func WithIdleTimeout(d time.Duration) Option { return func(o *options) { o.idleTimeout = d } }

// WithPingInterval 设置应用心跳周期，非正值关闭心跳。
func WithPingInterval(d time.Duration) Option { return func(o *options) { o.pingInterval = d } }

// WithKeepalive 设置底层 gRPC 连接保活参数。
func WithKeepalive(params keepalive.ClientParameters) Option {
	return func(o *options) { o.keepalive = params }
}

// WithMaxRecvMessageSize 设置接收消息字节上限，非正值采用默认值。
func WithMaxRecvMessageSize(size int) Option { return func(o *options) { o.maxRecvMessageSize = size } }

// WithStreamBuffer 设置解码缓冲条数，非正值采用默认值。
func WithStreamBuffer(size int) Option { return func(o *options) { o.buffer = size } }

// WithStableThreshold 设置确认健康后判定流稳定所需的最短总存活时间。
func WithStableThreshold(d time.Duration) Option {
	return func(o *options) { o.health.StableThreshold = d }
}

// WithHeightReportInterval 设置水位节流间隔，非正值不节流。
func WithHeightReportInterval(d time.Duration) Option {
	return func(o *options) { o.health.HeightReportInterval = d }
}

// WithClock 为握手、健康回灌和空闲计时指定时钟，nil 使用 time.Now。
func WithClock(clock func() time.Time) Option { return func(o *options) { o.health.Clock = clock } }
