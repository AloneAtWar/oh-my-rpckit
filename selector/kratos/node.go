package kratos

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/url"
	"strconv"
	"strings"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	"github.com/go-kratos/kratos/v3/registry"
)

// shortHashBytes 是短哈希取用的 sha256 字节数：6 字节展开为 12 位小写 hex。
const shortHashBytes = 6

// NewNodeFromInstance 把服务实例 ins 的一个 endpoint（address）转换为 selector.Node，用于把
// registry.ServiceInstance 接入 selector。address 被视为该实例唯一入选的 endpoint，所以 ins.ID
// 非空时直接作为 Node.ID()。
//
// Node.ID() 的派生规则：ins.ID 去除首尾空白后非空时原样透传；为空（含 ins 为 nil，即注册中心漏填）
// 时记一条 Warn 日志，并以「URL 的 Host + "#" + 短哈希」兜底，拿不到有效 Host 时退回纯短哈希。
// 日志只带 service 与派生后的 node_id，绝不打印原始 address，以免 URL 中的 API Key 等凭据泄露。
//
// 其余字段：scheme 为空时用 address 解析出的 Scheme 回填；ServiceName、Version 与 Metadata 取自
// ins，其中 Metadata 会被克隆，之后修改 ins 不影响已构造的节点，节点对返回的 map 也只读不写；
// ins.Metadata["weight"] 是合法整数时设置为 InitialWeight。address 去除首尾空白后为空时返回错误。
func NewNodeFromInstance(scheme, address string, ins *registry.ServiceInstance) (selector.Node, error) {
	return buildNodeFromInstance(context.Background(), scheme, address, ins, false, nil)
}

// shortHash 返回 endpoint 的确定性短哈希：sha256 前 6 字节的 12 位小写 hex。它只用于派生
// Node.ID()，既保证同一 endpoint 得到同一 ID，又不暴露明文 URL。
func shortHash(endpoint string) string {
	sum := sha256.Sum256([]byte(endpoint))
	return hex.EncodeToString(sum[:shortHashBytes])
}

// buildNodeFromInstance 是 NewNodeFromInstance 与 WatchDiscovery 共用的节点构造：确定 Node.ID()
// 后委托 selector.NewNode。multiEndpoint 表示同一实例有多个 endpoint 同时入选，此时即使是合法的
// ins.ID 也要追加短哈希后缀才能保持唯一。logger 为 nil 时回退到 slog.Default()，ctx 只用于日志。
func buildNodeFromInstance(ctx context.Context, scheme, address string, ins *registry.ServiceInstance, multiEndpoint bool, logger *slog.Logger) (selector.Node, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return nil, errors.New("selector/kratos: node address is empty")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	parsed, parseErr := url.Parse(address)
	if scheme == "" && parseErr == nil {
		scheme = parsed.Scheme
	}
	id := instanceID(ins)
	switch {
	case id == "":
		id = endpointID(parsed, address)
		logger.WarnContext(ctx, "service instance has no id, node id derived from endpoint",
			"service", instanceName(ins), "node_id", id)
	case multiEndpoint:
		id += "#" + shortHash(address)
	}
	return selector.NewNode(id, scheme, address, instanceOptions(ins)...)
}

// instanceID 返回去除首尾空白后的实例 ID；ins 为 nil 或 ID 为空时返回空串。
func instanceID(ins *registry.ServiceInstance) string {
	if ins == nil {
		return ""
	}
	return strings.TrimSpace(ins.ID)
}

// instanceName 返回实例的服务名，供日志使用；ins 为 nil 时返回空串。
func instanceName(ins *registry.ServiceInstance) string {
	if ins == nil {
		return ""
	}
	return ins.Name
}

// endpointID 为缺少实例 ID 的 endpoint 派生节点 ID：u 有 Host 时用「Host + "#" + 短哈希」，
// Host 只含主机名与端口，天然剥离 userinfo、路径与 query；否则退回纯短哈希。u 可为 nil。
func endpointID(u *url.URL, endpoint string) string {
	if u != nil && u.Host != "" {
		return u.Host + "#" + shortHash(endpoint)
	}
	return shortHash(endpoint)
}

// instanceOptions 把 ServiceInstance 的静态字段映射为 selector.NodeOption。Metadata 由
// selector.NewNode 克隆；ins 为 nil 时返回 nil。
func instanceOptions(ins *registry.ServiceInstance) []selector.NodeOption {
	if ins == nil {
		return nil
	}
	opts := []selector.NodeOption{
		selector.WithServiceName(ins.Name),
		selector.WithVersion(ins.Version),
		selector.WithMetadata(ins.Metadata),
	}
	if weight, ok := parseWeight(ins.Metadata["weight"]); ok {
		opts = append(opts, selector.WithInitialWeight(weight))
	}
	return opts
}

// parseWeight 解析 Metadata["weight"]：是合法的十进制整数时返回它，未设置或格式非法时返回 false。
func parseWeight(str string) (int64, bool) {
	weight, err := strconv.ParseInt(str, 10, 64)
	return weight, err == nil
}
