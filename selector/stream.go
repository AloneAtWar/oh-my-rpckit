package selector

import (
	"sync/atomic"
	"time"
)

// StreamEvent 是一条长连接流的生命周期事件。它经 KeyStreamEvent 属性随 DoneFunc 或 Reporter.Report
// 回灌，供流式均衡 Profile（如 selector/balancer 的 NewStreamStateUpdater）维护节点的流画像。
// 本包不解析任何协议：事件的判定（握手完成、首帧健康、短命断流）全部由 Streaming SDK 完成。
type StreamEvent uint8

const (
	// StreamEventNone 是零值：反馈不携带流事件，或事件尚未赋值。
	StreamEventNone StreamEvent = iota
	// StreamEventOpened 表示流已建连并完成握手。握手一完成就回灌，DoneInfo.Duration 是握手耗时，
	// 不等流结束。
	StreamEventOpened
	// StreamEventHealthy 表示流已确认健康：收到首帧业务数据或有效心跳，每条流至多回灌一次。
	StreamEventHealthy
	// StreamEventClosed 表示流已终止，每条流恰好回灌一次：KeyStreamAliveDuration 是存活时长，
	// KeyStreamShortLived 说明它是否属于短命异常断流。
	StreamEventClosed
)

// String 返回事件的简短英文标识，用于日志与指标标签；未取值返回 "unknown"。
func (e StreamEvent) String() string {
	switch e {
	case StreamEventNone:
		return "none"
	case StreamEventOpened:
		return "opened"
	case StreamEventHealthy:
		return "healthy"
	case StreamEventClosed:
		return "closed"
	default:
		return "unknown"
	}
}

var (
	// KeyStreamEvent 是流事件属性键，值类型 StreamEvent。
	KeyStreamEvent = NewAttrKey[StreamEvent]("selector.stream.event")
	// KeyStreamID 是流 ID 属性键，值类型 uint64，取值来自 NextStreamID。
	KeyStreamID = NewAttrKey[uint64]("selector.stream.id")
	// KeyStreamAliveDuration 是流终止时的存活时长属性键，值类型 time.Duration。
	KeyStreamAliveDuration = NewAttrKey[time.Duration]("selector.stream.alive_duration")
	// KeyStreamObservedHeight 是流式节点观测到的链上高度属性键，值类型 uint64，只应单调递增。
	KeyStreamObservedHeight = NewAttrKey[uint64]("selector.stream.observed_height")
	// KeyStreamShortLived 说明流终止是否属于短命异常断流，值类型 bool。
	KeyStreamShortLived = NewAttrKey[bool]("selector.stream.short_lived")

	// streamSeq 是 NextStreamID 的全局计数器，零值表示尚未发出任何 ID。
	streamSeq atomic.Uint64
)

// NextStreamID 返回全局唯一、单调递增的流 ID，从 1 开始。它只做一次原子加法，不分配内存，
// 可以在任意协程里并发调用。
func NextStreamID() uint64 {
	return streamSeq.Add(1)
}
