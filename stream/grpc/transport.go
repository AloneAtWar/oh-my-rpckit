package grpc

import kratosTransport "github.com/go-kratos/kratos/v3/transport"

const (
	// KindGRPCStream 是 OpenSpec.Kind 未指定时采用的默认 Kratos Transporter Kind。
	KindGRPCStream kratosTransport.Kind = "grpcstream"
	// HeaderMethod 是写入 RequestHeader 的标准键名，承载本次订阅的线协议 gRPC 方法名。
	HeaderMethod = "x-method"
)

// Transporter 是 gRPC 流式订阅的 Kratos Transporter 契约，经 transport.NewServerContext 注入 ctx，
// 供外层 Kratos middleware 读取订阅元数据（不暴露认证头）。
//
// Endpoint 始终返回构造时传入的逻辑标识或脱敏直连地址，绝不改写为实际命中的节点地址；
// 实际命中的节点统一经 selector.FromPeerContext 读取。
type Transporter interface {
	kratosTransport.Transporter
	// Method 返回线协议上的 gRPC 方法名（如 "Subscribe"、"StreamData"）。
	Method() string
	// Parent 返回调用 Open 时处于活动状态的父传输（优先 server context，其次 client context），没有时为 nil。
	Parent() kratosTransport.Transporter
}
