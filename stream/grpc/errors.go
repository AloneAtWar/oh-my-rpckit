package grpc

import "errors"

var (
	// ErrNilSelector 表示显式传入了 WithSelector(nil)：要么省略该选项直连 endpoint，要么给出非 nil 的 selector。
	ErrNilSelector = errors.New("stream/grpc: WithSelector requires a non-nil selector; omit the option to dial endpoint directly")
	// ErrEmptyEndpoint 表示直连模式下未配置可拨号的 endpoint（在调用 Open 时返回）。
	ErrEmptyEndpoint = errors.New("stream/grpc: endpoint is empty")
	// ErrEmptyMethod 表示 OpenSpec.Method 为空（构造期配置错误）。
	ErrEmptyMethod = errors.New("stream/grpc: OpenSpec requires a non-empty Method")
	// ErrNilHandshake 表示 OpenSpec.Handshake 为 nil（构造期配置错误）。
	ErrNilHandshake = errors.New("stream/grpc: OpenSpec requires a non-nil Handshake")
)
