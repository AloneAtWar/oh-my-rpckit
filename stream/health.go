package stream

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

const (
	// DefaultStableThreshold 是流被视为「稳定」的默认最短存活时长。流已确认健康且存活不短于它时，
	// 之后的异常断流才按长命稳定流的偶发断流回灌（不误熔断节点）。
	DefaultStableThreshold = 10 * time.Second
	// DefaultHeightReportInterval 是运行期水位回灌的默认最小节流间隔。
	DefaultHeightReportInterval = time.Second
)

// Health 是一条长连接流在握手完成后的二阶段健康回灌契约。
//
// 生命周期约定：
//   - 握手完成（StreamEventOpened）已由建流方经 DoneFunc 带内结清，不属于 Health；
//   - MarkHealthy 在首次收到有效业务数据或有效心跳时调用，幂等，至多回灌一次 StreamEventHealthy；
//   - ReportHeight 在观测到更高链上高度时调用，单调递增并按配置节流，回灌节点级 OutcomeObserved；
//   - ReportClosed 在流读取循环退出时调用恰好一次，携带存活时长与是否短命；短命异常断流除回灌
//     操作级结论外，当结论为 OutcomeNodeError 时还会补灌一次节点级 OutcomeNodeError 以迅速降权。
//
// 所有带外回灌都应脱离调用方 ctx 的取消信号（context.WithoutCancel），避免在流关闭时丢失终态回灌。
type Health interface {
	// MarkHealthy 在流首次确认健康时回灌一次 StreamEventHealthy（OutcomeSuccess，Duration 为握手耗时）。
	// 多次调用幂等，仅首次生效。
	MarkHealthy()
	// ReportHeight 在 height 严格大于已上报高度且不在节流窗口内时，以节点级 OutcomeObserved 回灌
	// KeyStreamObservedHeight。
	ReportHeight(height uint64)
	// ReportClosed 在流终止时回灌恰好一次 StreamEventClosed，携带 KeyStreamAliveDuration 与
	// KeyStreamShortLived；terminal 应为未经过业务包装的原始终止原因，以便准确识别 ErrClosed、
	// parentCtx 取消与协议状态码。
	ReportClosed(terminal error)
}

// HealthConfig 配置二阶段健康回灌的行为。各时长字段按原值生效：StableThreshold <= 0 表示只要确认过
// 健康即视为稳定；HeightReportInterval <= 0 表示每次高度前进都上报、不做节流。需要推荐默认值时请从
// DefaultHealthConfig() 起步。
type HealthConfig struct {
	// Reporter 是带外回灌通道（通常就是注入的 selector 本身，或显式替换的 Reporter）；为 nil 时静默
	// 跳过所有带外回灌。
	Reporter selector.Reporter
	// StableThreshold 是一条流被视为「稳定」所需的最短存活时长；小于等于 0 时只要确认健康即视为稳定。
	StableThreshold time.Duration
	// HeightReportInterval 是水位回灌的最小间隔；小于等于 0 时每次高度前进都上报。
	HeightReportInterval time.Duration
	// Classifier 翻译非调用方发起的断流错误；为 nil 时使用保守默认规则。
	Classifier OutcomeClassifier
	// Clock 可选时钟源，便于确定性测试；为 nil 时使用 time.Now。
	Clock func() time.Time
}

// HandshakeInfo 描述一条刚完成握手的流的元信息，用于构造对应的 Health 回灌器。
type HandshakeInfo struct {
	// NodeID 是本次命中的节点标识（Node.ID()），为空串时不做带外回灌。
	NodeID string
	// Operation 是本次订阅的操作名（如 gRPC 方法名），用于操作级健康与断流回灌。
	Operation string
	// StreamID 是握手完成时分配的全局单调流 ID（来自 selector.NextStreamID）。
	StreamID uint64
	// Handshake 是从发起建流到握手完成所经历的耗时，在 MarkHealthy 时作为 Duration 回灌。
	Handshake time.Duration
}

// DefaultHealthConfig 返回推荐的默认健康回灌配置：稳定阈值 10s，水位节流间隔 1s。
func DefaultHealthConfig() HealthConfig {
	return HealthConfig{
		StableThreshold:      DefaultStableThreshold,
		HeightReportInterval: DefaultHeightReportInterval,
	}
}

// Attrs 构造携带流事件与流 ID 的属性集合，extra 追加在后面。
// 建流方在握手完成回灌 StreamEventOpened 时，以及 Health 回灌 Healthy / Closed 时共用此协议格式。
func Attrs(event selector.StreamEvent, streamID uint64, extra ...selector.Attr) selector.Attrs {
	pairs := make([]selector.Attr, 0, 2+len(extra))
	pairs = append(pairs, selector.KeyStreamEvent.Value(event), selector.KeyStreamID.Value(streamID))
	return selector.NewAttrs(append(pairs, extra...)...)
}

type health struct {
	parent     context.Context
	cfg        HealthConfig
	info       HandshakeInfo
	opened     time.Time
	confirm    sync.Once
	healthy    bool // 仅由 confirm.Do 写入，在它完成后读取。
	closed     sync.Once
	heightMu   sync.Mutex
	lastHeight uint64
	lastReport time.Time
}

// NewHealth 创建一条已完成握手的流的健康回灌器。
func NewHealth(parentCtx context.Context, cfg HealthConfig, info HandshakeInfo) Health {
	if cfg.Reporter == nil || info.NodeID == "" {
		return noopHealth{}
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return &health{parent: parentCtx, cfg: cfg, info: info, opened: cfg.Clock()}
}

func (h *health) MarkHealthy() {
	h.confirm.Do(func() {
		h.healthy = true
		h.report(h.info.Operation, selector.DoneInfo{
			Outcome:  selector.OutcomeSuccess,
			Duration: h.info.Handshake,
			Attrs:    Attrs(selector.StreamEventHealthy, h.info.StreamID),
		})
	})
}

func (h *health) ReportHeight(height uint64) {
	if !h.advanceHeight(height) {
		return
	}
	h.report("", selector.DoneInfo{
		Outcome: selector.OutcomeObserved,
		Attrs:   selector.NewAttrs(selector.KeyStreamObservedHeight.Value(height)),
	})
}

func (h *health) ReportClosed(terminal error) {
	h.closed.Do(func() {
		// 占用尚未开始的健康确认，或等待在途 Healthy 送达后再发送 Closed。
		h.confirm.Do(func() {})
		alive := h.cfg.Clock().Sub(h.opened)
		short := false
		info := selector.DoneInfo{Outcome: selector.OutcomeObserved}
		if !h.ended(terminal) {
			short = !h.healthy || (h.cfg.StableThreshold > 0 && alive < h.cfg.StableThreshold)
			info.Err = terminal
			if h.cfg.Classifier != nil {
				info.Outcome = h.cfg.Classifier.ClassifyClosed(terminal, short)
			} else if short {
				info.Outcome = selector.OutcomeNodeError
			}
		}
		info.Attrs = Attrs(selector.StreamEventClosed, h.info.StreamID,
			selector.KeyStreamAliveDuration.Value(alive),
			selector.KeyStreamShortLived.Value(short),
		)
		h.report(h.info.Operation, info)
		if info.Outcome == selector.OutcomeNodeError {
			h.report("", selector.DoneInfo{Err: terminal, Outcome: info.Outcome})
		}
	})
}

func (h *health) advanceHeight(height uint64) bool {
	h.heightMu.Lock()
	defer h.heightMu.Unlock()
	if height <= h.lastHeight {
		return false
	}
	now := h.cfg.Clock()
	if interval := h.cfg.HeightReportInterval; interval > 0 && h.lastHeight != 0 && now.Sub(h.lastReport) < interval {
		return false
	}
	h.lastHeight, h.lastReport = height, now
	return true
}

func (h *health) report(op string, info selector.DoneInfo) {
	h.cfg.Reporter.Report(context.WithoutCancel(h.parent), h.info.NodeID, op, info)
}

func (h *health) ended(terminal error) bool {
	if errors.Is(terminal, ErrClosed) {
		return true
	}
	err := h.parent.Err()
	return err != nil && (errors.Is(terminal, err) || errors.Is(terminal, context.Cause(h.parent)))
}

type noopHealth struct{}

func (noopHealth) MarkHealthy()        {}
func (noopHealth) ReportHeight(uint64) {}
func (noopHealth) ReportClosed(error)  {}
