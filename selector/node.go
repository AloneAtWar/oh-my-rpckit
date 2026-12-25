package selector

import (
	"errors"
	"maps"
	"strings"
)

// Node 是选择器眼中的一个候选节点。它的方法集合是 kratos/v3 selector.Node 的超集：
// 实现 Node 的类型可以直接当作 kratos 节点使用，适配代码放在 selector/kratos。
//
// 所有方法必须并发安全，并在节点生命周期内返回稳定结果：DefaultSelector 用 ID() 建立索引，
// Apply 之后节点对象会被多个 Select 无锁共享。
type Node interface {
	// ID 返回稳定的唯一节点标识，用于 Pin、Exclude、监控与日志。
	ID() string
	// Scheme 返回节点协议，如 http、https、grpc、grpcs、ws、wss。
	Scheme() string
	// Address 返回完整拨号地址。
	Address() string
	// ServiceName 返回服务名，静态节点可为空。
	ServiceName() string
	// InitialWeight 返回静态初始权重，未设置时返回 nil。
	InitialWeight() *int64
	// Version 返回节点版本号。
	Version() string
	// Metadata 返回节点的静态标签。调用方对返回的 map 只读不写。
	// 其中只能存放非敏感静态标签（如 archive / debug / max_batch / vendor），
	// 严禁存放 API Key、Token、鉴权 Header 等敏感凭据，以免随日志与监控泄露。
	Metadata() map[string]string
}

// staticNode 是 NewNode 构造出的不可变静态节点。
type staticNode struct {
	id       string
	scheme   string
	address  string
	name     string
	weight   *int64
	version  string
	metadata map[string]string
}

// NodeOption 配置 NewNode 构造的静态节点。
type NodeOption func(*staticNode)

// WithServiceName 设置节点所属的服务名。
func WithServiceName(name string) NodeOption {
	return func(n *staticNode) {
		n.name = name
	}
}

// WithInitialWeight 设置节点的静态初始权重。
func WithInitialWeight(weight int64) NodeOption {
	return func(n *staticNode) {
		n.weight = &weight
	}
}

// WithVersion 设置节点版本号。
func WithVersion(version string) NodeOption {
	return func(n *staticNode) {
		n.version = version
	}
}

// WithMetadata 设置节点的静态标签。入参会被克隆，调用方之后修改入参不影响节点；
// 按约定其中不得存放 API Key、Token、鉴权 Header 等敏感凭据。
func WithMetadata(md map[string]string) NodeOption {
	return func(n *staticNode) {
		n.metadata = maps.Clone(md)
	}
}

// NewNode 构造一个静态节点，用于单节点直连、静态配置池与单元测试。id 与 address 去除首尾
// 空白后保存，且不得为空，否则返回错误；scheme 可为空。nil 的 opts 被忽略。
func NewNode(id, scheme, address string, opts ...NodeOption) (Node, error) {
	id = strings.TrimSpace(id)
	address = strings.TrimSpace(address)
	if id == "" {
		return nil, errors.New("selector: node id is empty")
	}
	if address == "" {
		return nil, errors.New("selector: node address is empty")
	}
	node := &staticNode{id: id, scheme: scheme, address: address}
	for _, opt := range opts {
		if opt != nil {
			opt(node)
		}
	}
	return node, nil
}

// ID 返回节点标识。
func (n *staticNode) ID() string {
	return n.id
}

// Scheme 返回节点协议。
func (n *staticNode) Scheme() string {
	return n.scheme
}

// Address 返回拨号地址。
func (n *staticNode) Address() string {
	return n.address
}

// ServiceName 返回服务名。
func (n *staticNode) ServiceName() string {
	return n.name
}

// InitialWeight 返回静态初始权重，未设置时为 nil。
func (n *staticNode) InitialWeight() *int64 {
	return n.weight
}

// Version 返回节点版本号。
func (n *staticNode) Version() string {
	return n.version
}

// Metadata 返回节点的静态标签，调用方只读不写。
func (n *staticNode) Metadata() map[string]string {
	return n.metadata
}
