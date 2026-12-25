package jsonrpc

import (
	"net/http"

	kratos "github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// Option 配置 NewClient 构造的 HTTPClient。调用方传入的 Header 等可变数据在构造时拷贝，
// 之后修改入参不影响客户端；nil 选项被忽略，重复传入以最后一次为准（中间件与传输包裹类选项是追加）。
type Option func(*clientConfig)

// clientConfig 是 Option 的落点，NewClient 一次性应用后只读。
type clientConfig struct {
	selector          selector.Selector
	selectorSet       bool
	httpClient        *http.Client
	version           Version
	maxResponseBytes  int64
	headers           http.Header
	middlewares       []kratos.Middleware
	nodeMiddlewares   []NodeMiddleware
	transport         NodeTransport
	transportWrappers []func(NodeTransport) NodeTransport
	classifier        ErrorClassifier
	inspector         ResultInspector
}

// WithSelector 切换到外部 selector 模式：每次调用经 sel 选点（以 JSON-RPC method 作为 Operation），
// endpoint 只作为逻辑标识，可以为空。WithSelector(nil) 是构造期配置错误，NewClient 返回
// ErrNilSelector；省略该选项则直连 endpoint。
func WithSelector(sel selector.Selector) Option {
	return func(cfg *clientConfig) {
		cfg.selector, cfg.selectorSet = sel, true
	}
}

// WithHTTPClient 替换默认的包级 *http.Client，多个客户端可以共用同一个连接池。client 为 nil 时
// 保持默认值。
func WithHTTPClient(client *http.Client) Option {
	return func(cfg *clientConfig) {
		if client != nil {
			cfg.httpClient = client
		}
	}
}

// WithVersion 设置 JSON-RPC 版本：Version20（默认）或 Version10（Bitcoin Core 等）。其他版本让
// NewClient 返回包装 ErrInvalidVersion 的错误。
func WithVersion(version Version) Option {
	return func(cfg *clientConfig) {
		cfg.version = version
	}
}

// WithMaxResponseBytes 设置 2xx 应答体的大小上限，超过时返回包装 ErrResponseTooLarge 的错误
// 而不是把整个应答体读进内存。默认 64 MiB；n 不为正数时保持默认值。
func WithMaxResponseBytes(n int64) Option {
	return func(cfg *clientConfig) {
		if n > 0 {
			cfg.maxResponseBytes = n
		}
	}
}

// WithHeaders 设置每个请求都携带的静态头。入参在构造时拷贝，之后修改入参不影响客户端；
// 单次调用可经 WithCallHeaders 覆盖同名头。
func WithHeaders(header http.Header) Option {
	return func(cfg *clientConfig) {
		cfg.headers = cloneHeader(header)
	}
}

// WithMiddlewares 追加包裹每次逻辑调用（CallRaw / BatchRaw）的 Kratos 中间件，按传入顺序由外到内
// 嵌套，适合放 Failover、Hedge、日志、熔断；nil 中间件被忽略。
func WithMiddlewares(middlewares ...kratos.Middleware) Option {
	return func(cfg *clientConfig) {
		for _, mw := range middlewares {
			if mw != nil {
				cfg.middlewares = append(cfg.middlewares, mw)
			}
		}
	}
}

// WithNodeMiddlewares 追加节点级中间件：在 Select 之后、NodeTransport.Send 之前作用于每一次节点尝试，
// 适合放 AttemptTimeout、NodeHeadersFunc、PathRewrite。nil 中间件被忽略。
func WithNodeMiddlewares(middlewares ...NodeMiddleware) Option {
	return func(cfg *clientConfig) {
		for _, mw := range middlewares {
			if mw != nil {
				cfg.nodeMiddlewares = append(cfg.nodeMiddlewares, mw)
			}
		}
	}
}

// WithNodeTransport 替换默认的直接 HTTP POST 传输；t 为 nil 时保持默认值。只想把插件包在现有传输
// 外层（保留默认传输的 HTTP 行为）时用 WithTransportWrapper。
func WithNodeTransport(t NodeTransport) Option {
	return func(cfg *clientConfig) {
		if t != nil {
			cfg.transport = t
		}
	}
}

// WithTransportWrapper 追加一个包裹 NodeTransport 的函数：NewClient 确定底层传输（WithNodeTransport
// 注入的，或默认的直接 HTTP 传输）之后，按传入顺序依次用它包裹，前一个的返回值是后一个的入参。
// 因此第一个 wrap 直接包住底层传输，后传入的 wrap 在外层，请求先经过它们。wrap 为 nil 或返回 nil
// 时忽略，保持已有的传输。
//
// 它与选项传入顺序无关：无论 WithNodeTransport / WithHTTPClient 写在前后，wrap 拿到的都是客户端
// 最终使用的底层传输。微批攒包器经 batcher.WithMicroBatcher 从这里接入，一行选项就能包在各链 SDK
// 配置好的传输外层，保留它们的超时、版本与应答上限。wrap 返回的传输必须并发安全。
func WithTransportWrapper(wrap func(NodeTransport) NodeTransport) Option {
	return func(cfg *clientConfig) {
		if wrap != nil {
			cfg.transportWrappers = append(cfg.transportWrappers, wrap)
		}
	}
}

// WithClassifier 设置链专属的错误分类器，它排在 DefaultClassifier 之前：它识别的错误以它的结论
// 为准，其余交给默认规则。c 为 nil 时保持只有默认规则；多个链专属分类器请先用 ChainClassifiers 串起来。
func WithClassifier(c ErrorClassifier) Option {
	return func(cfg *clientConfig) {
		if c != nil {
			cfg.classifier = c
		}
	}
}

// WithResultInspector 设置成功应答的检视钩子，在应答回灌 done 之前执行；inspector 为 nil 时保持不检视。
func WithResultInspector(inspector ResultInspector) Option {
	return func(cfg *clientConfig) {
		if inspector != nil {
			cfg.inspector = inspector
		}
	}
}

// CallOption 配置单次调用（CallRaw / BatchRaw / Call / Batch），只对本次调用生效；nil 选项被忽略。
type CallOption func(*callOptions)

// callOptions 是 CallOption 的落点。
type callOptions struct {
	headers http.Header
	selects []selector.SelectOption
	noBatch bool
}

// WithCallHeaders 设置本次调用追加的请求头，同名头覆盖 WithHeaders 的静态头。入参在调用时拷贝，
// 之后修改入参不影响本次调用。
func WithCallHeaders(header http.Header) CallOption {
	return func(opts *callOptions) {
		if len(opts.headers) == 0 {
			opts.headers = cloneHeader(header)
			return
		}
		mergeHeader(opts.headers, header)
	}
}

// WithSelectOptions 追加本次调用选点时显式传入的 selector.SelectOption。它们最后应用，优先级高于
// context 透传的选项，也高于 PinSession 固定的节点。
func WithSelectOptions(opts ...selector.SelectOption) CallOption {
	return func(call *callOptions) {
		for _, opt := range opts {
			if opt != nil {
				call.selects = append(call.selects, opt)
			}
		}
	}
}

// WithNoBatch 标记本次调用不参与批次聚合。它只是一个提示，保存在 NodeRequest.NoBatch 上，
// 由微批攒包器（jsonrpc/batcher）识别并零等待直接透传；默认的直接 HTTP 传输不使用它。
func WithNoBatch() CallOption {
	return func(opts *callOptions) {
		opts.noBatch = true
	}
}

// defaultClientConfig 返回默认配置：JSON-RPC 2.0、64 MiB 应答上限，其余留空由 NewClient 兜底。
func defaultClientConfig() clientConfig {
	return clientConfig{version: Version20, maxResponseBytes: defaultMaxResponseBytes}
}

// newCallOptions 依次应用 opts。
func newCallOptions(opts []CallOption) *callOptions {
	call := &callOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(call)
		}
	}
	return call
}
