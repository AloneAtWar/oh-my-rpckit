package grpc

import (
	"context"
	"maps"
	"slices"

	kratosTransport "github.com/go-kratos/kratos/v3/transport"
)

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

type transporter struct {
	kind                        kratosTransport.Kind
	endpoint, operation, method string
	request, reply              headerCarrier
	parent                      kratosTransport.Transporter
}

var _ Transporter = (*transporter)(nil)

func (t *transporter) Kind() kratosTransport.Kind            { return t.kind }
func (t *transporter) Endpoint() string                      { return t.endpoint }
func (t *transporter) Operation() string                     { return t.operation }
func (t *transporter) Method() string                        { return t.method }
func (t *transporter) RequestHeader() kratosTransport.Header { return t.request }
func (t *transporter) ReplyHeader() kratosTransport.Header   { return t.reply }
func (t *transporter) Parent() kratosTransport.Transporter   { return t.parent }

func (o *opener[Req, T]) withTransport(ctx context.Context, req Req) context.Context {
	parent, _ := kratosTransport.FromServerContext(ctx)
	if parent == nil {
		parent, _ = kratosTransport.FromClientContext(ctx)
	}
	tr := &transporter{
		kind:      o.spec.Kind,
		endpoint:  o.endpoint,
		operation: o.spec.Operation,
		method:    o.spec.Method,
		parent:    parent,
		request:   headerCarrier{},
		reply:     headerCarrier{},
	}
	if o.spec.RequestHeaders != nil {
		for k, v := range o.spec.RequestHeaders(req) {
			tr.request.Set(k, v)
		}
	}
	tr.request.Set(HeaderMethod, tr.method)
	return kratosTransport.NewServerContext(ctx, tr)
}

type headerCarrier map[string][]string

func (h headerCarrier) Get(key string) string {
	if values := h[key]; len(values) > 0 {
		return values[0]
	}
	return ""
}
func (h headerCarrier) Set(key, value string)      { h[key] = []string{value} }
func (h headerCarrier) Add(key, value string)      { h[key] = append(h[key], value) }
func (h headerCarrier) Values(key string) []string { return h[key] }
func (h headerCarrier) Keys() []string             { return slices.Collect(maps.Keys(h)) }
