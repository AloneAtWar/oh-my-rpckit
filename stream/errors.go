package stream

import "errors"

// DirectNodeID 是直连模式写入 selector.Peer 的静态节点 ID。
// 重连循环据此区分「单节点直连」与「selector 节点池选出的节点」，避免把直连节点的拒绝按节点池排除。
const DirectNodeID = "direct"

var (
	// ErrClosed 表示流已被调用方主动 Close，或流终止之后再次调用 Recv。
	ErrClosed = errors.New("stream: closed")
	// ErrIdleTimeout 表示流在配置的空闲超时窗口内未收到任何有效数据（下游背压阻塞期间豁免）。
	ErrIdleTimeout = errors.New("stream: idle timeout")
	// ErrConcurrentRecv 表示同一时刻有多个协程调用同一条流的 Recv。
	ErrConcurrentRecv = errors.New("stream: concurrent Recv is not supported")
	// ErrNilContext 表示建流、运行重连或调用 Recv 时传入了 nil context。
	ErrNilContext = errors.New("stream: nil context")
	// ErrAllNodesRejected 表示本轮排除集已排空节点池且其中全部节点均因节点拒绝（如鉴权、权限或
	// 不支持）被排除：继续重试只会原地空转，重连循环据此停止。
	ErrAllNodesRejected = errors.New("stream: every node rejected the subscription")
)
