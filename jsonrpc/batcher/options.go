package batcher

import (
	"errors"
	"strings"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// ErrNilTransport 表示 New 传入了 nil 的底层传输。
var ErrNilTransport = errors.New("batcher: New requires a non-nil next transport")

// Option 配置 New 构造的 Transport。nil 选项被忽略，重复传入以最后一次为准（绕过名单是追加）。
type Option func(*config)

// config 是 Option 的落点，New 一次性应用后只读。
type config struct {
	defaults       NodePolicy
	nodePolicy     NodePolicyFunc
	methodPolicy   MethodPolicyFunc
	bypassMethods  []string
	bypassPrefixes []string
	hooks          Hooks
}

// WithDefaults 整体替换默认节点策略 defaults：未传 WithNodePolicy 时，它既是每个节点策略的基准，也是
// Metadata 标签覆盖之前的取值。defaults 里不为正数的数值字段取推荐默认值（DefaultMaxSize /
// DefaultMaxBytes / DefaultMaxWait），SupportsBatch 按原值生效；只想改个别字段时用 WithMaxSize /
// WithMaxBytes / WithMaxWait。
func WithDefaults(defaults NodePolicy) Option {
	return func(cfg *config) {
		if defaults.MaxSize <= 0 {
			defaults.MaxSize = DefaultMaxSize
		}
		if defaults.MaxBytes <= 0 {
			defaults.MaxBytes = DefaultMaxBytes
		}
		if defaults.MaxWait <= 0 {
			defaults.MaxWait = DefaultMaxWait
		}
		cfg.defaults = defaults
	}
}

// WithMaxSize 设置默认节点策略的单批条数上限；n 不为正数时保持原值，传 1 等效关闭攒包。
func WithMaxSize(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.defaults.MaxSize = n
		}
	}
}

// WithMaxBytes 设置默认节点策略的单批请求体上限（字节）；n 不为正数时保持原值。
func WithMaxBytes(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.defaults.MaxBytes = n
		}
	}
}

// WithMaxWait 设置默认节点策略的凑批等待时长：首条请求入队后最多等这么久；d 不为正数时保持原值。
func WithMaxWait(d time.Duration) Option {
	return func(cfg *config) {
		if d > 0 {
			cfg.defaults.MaxWait = d
		}
	}
}

// WithNodePolicy 用 fn 按节点给出攒包策略，完全由调用方决定，不再读取默认策略。fn 可以在自己的实现里
// 组合 ResolveNodePolicyFromMetadata。fn 为 nil 时保持默认行为：对每个节点执行
// ResolveNodePolicyFromMetadata(node, defaults)。
func WithNodePolicy(fn NodePolicyFunc) Option {
	return func(cfg *config) {
		if fn != nil {
			cfg.nodePolicy = fn
		}
	}
}

// WithBypassMethods 让这些 method 的请求绕过攒包、零等待直接透传；按 method 全名精确匹配，空串被忽略。
func WithBypassMethods(methods ...string) Option {
	return func(cfg *config) {
		for _, method := range methods {
			if method != "" {
				cfg.bypassMethods = append(cfg.bypassMethods, method)
			}
		}
	}
}

// WithBypassMethodPrefixes 让 method 以这些前缀开头的请求绕过攒包、零等待直接透传；空前缀被忽略。
func WithBypassMethodPrefixes(prefixes ...string) Option {
	return func(cfg *config) {
		for _, prefix := range prefixes {
			if prefix != "" {
				cfg.bypassPrefixes = append(cfg.bypassPrefixes, prefix)
			}
		}
	}
}

// WithMethodPolicy 用 fn 按请求给出方法策略：绕过、独立 Lane 或比节点策略更紧的上限。fn 为 nil 时保持
// 不设方法策略，重复传入以最后一次为准。
func WithMethodPolicy(fn MethodPolicyFunc) Option {
	return func(cfg *config) {
		if fn != nil {
			cfg.methodPolicy = fn
		}
	}
}

// WithHooks 设置可选的观测钩子，整体替换；hooks 为零值时不再回调。
func WithHooks(hooks Hooks) Option {
	return func(cfg *config) {
		cfg.hooks = hooks
	}
}

// WithMicroBatcher 是接入 jsonrpc.NewClient 与各链 SDK 的便捷入口：它返回一个 jsonrpc.Option，把
// 微批攒包器包在客户端最终使用的 NodeTransport 外层。底层传输是客户端按自己的选项配置好的那个
// （默认的直接 HTTP 传输，或 WithNodeTransport 注入的），因此超时、协议版本、应答上限与测试桩都保留；
// 与其他选项的传入顺序无关。opts 配置攒包器，见 New。
func WithMicroBatcher(opts ...Option) jsonrpc.Option {
	return jsonrpc.WithTransportWrapper(func(next jsonrpc.NodeTransport) jsonrpc.NodeTransport {
		transport, err := New(next, opts...)
		if err != nil {
			return nil
		}
		return transport
	})
}

// defaultConfig 返回默认配置：默认节点策略上叠加 Metadata 标签，其余留空。
func defaultConfig() config {
	return config{defaults: DefaultNodePolicy()}
}

// normalize 把 opts 依次应用到 cfg，nil 选项被忽略。
func (cfg *config) normalize(opts []Option) {
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
}

// bypassSet 返回绕过名单的集合形式，空串被忽略。
func (cfg *config) bypassSet() map[string]struct{} {
	methods := make(map[string]struct{}, len(cfg.bypassMethods))
	for _, method := range cfg.bypassMethods {
		if strings.TrimSpace(method) != "" {
			methods[method] = struct{}{}
		}
	}
	return methods
}
