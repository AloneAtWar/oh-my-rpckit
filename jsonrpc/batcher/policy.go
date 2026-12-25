package batcher

import (
	"strconv"
	"strings"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

const (
	// DefaultMaxSize 是推荐的单个物理批次最多合并的请求数。
	DefaultMaxSize = 25
	// DefaultMaxBytes 是推荐的单个物理批次的请求体上限：512 KiB。
	DefaultMaxBytes = 512 << 10
	// DefaultMaxWait 是推荐的凑批等待时长：首条请求入队后最多等这么久，到时立即刷出。
	DefaultMaxWait = 3 * time.Millisecond
)

// 节点 Metadata 里描述攒包能力的非敏感静态标签（见 ResolveNodePolicyFromMetadata）。
const (
	// MetaSupportsBatch 是节点是否支持 JSON-RPC 批次的开关，取值经 strconv.ParseBool 解析
	// （如 "false"、"0" 关闭攒包）。
	MetaSupportsBatch = "supports_batch"
	// MetaMaxSize 是单个批次的条数上限，取值为非负整数；"0" 与 "1" 等效关闭攒包。
	MetaMaxSize = "batch_max_size"
	// MetaMaxBatch 是 MetaMaxSize 的别名，与 docs/selector.md 的示例对齐；只在 batch_max_size 未设置时读取。
	MetaMaxBatch = "max_batch"
	// MetaMaxBytes 是单个批次的请求体上限，取值为正整数，单位是字节。
	MetaMaxBytes = "batch_max_bytes"
	// MetaMaxWait 是凑批等待时长，取值为 time.ParseDuration 格式（如 "2ms"、"5ms"）。
	MetaMaxWait = "batch_max_wait"
)

// NodePolicy 是一个节点上攒包的静态策略，字段按原值生效；推荐值见 DefaultNodePolicy。
type NodePolicy struct {
	// SupportsBatch 为 false 时该节点的请求一律零等待直接透传。
	SupportsBatch bool
	// MaxSize 是单个物理批次最多合并的请求数；不大于 1 等效关闭攒包。
	MaxSize int
	// MaxBytes 是单个物理批次的请求体上限（字节），按批内载荷的估算上界计；不为正数时等效关闭攒包。
	MaxBytes int
	// MaxWait 是凑批等待时长：首条请求入队后最多等这么久，到时立即刷出；不为正数时不等待、入队即刷。
	MaxWait time.Duration
}

// NodePolicyFunc 按节点给出攒包策略。返回值按原值生效：数值字段留空（为 0）等效关闭攒包，需要默认值时
// 请从 DefaultNodePolicy() 或 ResolveNodePolicyFromMetadata 起步再改字段。
type NodePolicyFunc func(node selector.Node) NodePolicy

// DefaultNodePolicy 返回推荐的默认节点策略：支持攒包，单批至多 25 条、512 KiB，等待 3ms。
func DefaultNodePolicy() NodePolicy {
	return NodePolicy{SupportsBatch: true, MaxSize: DefaultMaxSize, MaxBytes: DefaultMaxBytes, MaxWait: DefaultMaxWait}
}

// ResolveNodePolicyFromMetadata 以 defaults 为基准，读取 node.Metadata() 里的非敏感静态标签覆盖对应字段
// （键名见 MetaSupportsBatch 等）。缺失或非法的值静默忽略、保持 defaults 里的取值，绝不 panic；
// node 为 nil 时原样返回 defaults。Metadata 只能放静态标签，鉴权凭据不要放进去。
func ResolveNodePolicyFromMetadata(node selector.Node, defaults NodePolicy) NodePolicy {
	if node == nil {
		return defaults
	}
	metadata := node.Metadata()
	policy := defaults
	if supports, ok := metadataBool(metadata, MetaSupportsBatch); ok {
		policy.SupportsBatch = supports
	}
	if size, ok := metadataInt(metadata, MetaMaxSize, MetaMaxBatch, 0); ok {
		policy.MaxSize = size
	}
	if bytes, ok := metadataInt(metadata, MetaMaxBytes, "", 1); ok {
		policy.MaxBytes = bytes
	}
	if wait, ok := metadataDuration(metadata, MetaMaxWait); ok {
		policy.MaxWait = wait
	}
	return policy
}

// MethodPolicy 是单个请求的攒包策略，由 MethodPolicyFunc 按 method 或参数给出。
type MethodPolicy struct {
	// Bypass 为 true 时该请求绕过攒包，零等待直接透传。
	Bypass bool
	// Lane 是可选的隔离通道名（如 "full_block"）：不同 Lane 的请求绝不混入同一物理批次；空串是默认通道。
	Lane string
	// MaxSize 大于 0 时与节点策略的 MaxSize 取较小值，是这条请求所在批次的条数硬上限；结果不大于 1
	// 等效 Bypass。
	MaxSize int
	// MaxBytes 大于 0 时与节点策略的 MaxBytes 取较小值，是这条请求所在批次的字节硬上限。
	MaxBytes int
	// MaxWait 大于 0 时与节点策略的 MaxWait 取较小值。
	MaxWait time.Duration
}

// MethodPolicyFunc 按请求给出方法策略。req 是选点与节点级中间件之后的那一次尝试：URL 与 Header 已经
// 改写完毕，Requests 恒有一个元素，可以按 method 或 Params 做判定。它不得修改 req。
type MethodPolicyFunc func(req *jsonrpc.NodeRequest) MethodPolicy

// FlushReason 是一个批次被刷出的原因。
type FlushReason uint8

const (
	// FlushBySize 表示批次达到了条数上限。
	FlushBySize FlushReason = iota
	// FlushByBytes 表示批次的载荷达到了字节数上限。
	FlushByBytes
	// FlushByTimer 表示凑批等待到了时限。
	FlushByTimer
)

// String 返回刷出原因的简短英文标识，用于日志与指标标签；未取值返回 "unknown"。
func (r FlushReason) String() string {
	switch r {
	case FlushBySize:
		return "size"
	case FlushByBytes:
		return "bytes"
	case FlushByTimer:
		return "timer"
	default:
		return "unknown"
	}
}

// FlushEvent 描述一个批次离开队列、即将发送。
type FlushEvent struct {
	// NodeID 是批次发往的节点标识。
	NodeID string
	// Lane 是批次所在的隔离通道，默认通道为空串。
	Lane string
	// Size 是批次合并的请求数。
	Size int
	// Bytes 是批次载荷的估算字节数上界。
	Bytes int
	// Wait 是批内首条请求在队列里等待的时长。
	Wait time.Duration
	// Reason 是刷出原因。
	Reason FlushReason
}

// Hooks 是可选的观测钩子。回调始终在 Transport 与分桶的锁之外、发送批次的协程上同步执行：
// 不要在其中阻塞，也不要长时间持有 Transport 的其他回调。回调里的 panic 被隔离在回调内：批次照常
// 发送，调用方不会感知，出错的只是这一次观测数据。
type Hooks struct {
	// OnFlush 在每个批次离开队列时调用；为 nil 时零开销。
	OnFlush func(FlushEvent)
}

// limits 是一次请求最终生效的攒包上限。
type limits struct {
	maxSize  int
	maxBytes int
	maxWait  time.Duration
}

// resolveLimits 把节点策略与方法策略合成一次请求的生效上限：方法策略里为正的字段与节点策略取较小值。
func resolveLimits(node NodePolicy, method MethodPolicy) limits {
	lim := limits{maxSize: node.MaxSize, maxBytes: node.MaxBytes, maxWait: node.MaxWait}
	if method.MaxSize > 0 {
		lim.maxSize = min(lim.maxSize, method.MaxSize)
	}
	if method.MaxBytes > 0 {
		lim.maxBytes = min(lim.maxBytes, method.MaxBytes)
	}
	if method.MaxWait > 0 {
		lim.maxWait = min(lim.maxWait, method.MaxWait)
	}
	return lim
}

// metadataBool 读取键为 key 的布尔标签；键缺失或无法经 strconv.ParseBool 解析时返回 false。
func metadataBool(metadata map[string]string, key string) (bool, bool) {
	raw, ok := metadata[key]
	if !ok {
		return false, false
	}
	value, err := strconv.ParseBool(strings.TrimSpace(raw))
	return value, err == nil
}

// metadataInt 读取键为 key 的整数标签，不小于 minimum 才算合法；alias 非空且 key 缺失时改读 alias。
// 键缺失或值非法时返回 false。
func metadataInt(metadata map[string]string, key, alias string, minimum int) (int, bool) {
	raw, ok := metadata[key]
	if !ok && alias != "" {
		raw, ok = metadata[alias]
	}
	if !ok {
		return 0, false
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value < minimum {
		return 0, false
	}
	return value, true
}

// metadataDuration 读取键为 key 的时长标签，正数才算合法；键缺失或无法解析时返回 false。
func metadataDuration(metadata map[string]string, key string) (time.Duration, bool) {
	raw, ok := metadata[key]
	if !ok {
		return 0, false
	}
	value, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || value <= 0 {
		return 0, false
	}
	return value, true
}
