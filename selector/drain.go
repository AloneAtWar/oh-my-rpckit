package selector

import (
	"slices"
	"sync"
)

var (
	_ Rebalancer   = (*DrainNotifier)(nil)
	_ DrainWatcher = (*DrainNotifier)(nil)
)

// DrainWatcher 是拓扑下线通知的窄只读契约，*DrainNotifier 天然满足它。长连接重连循环只需依赖这个接口，
// 无需感知拓扑维护方（Rebalancer）。
//
// 通知 channel 必须等 selector 的拓扑切换完成后才关闭：被唤醒的重连随即重新选点，提前关闭会重新命中
// 刚摘除的节点。
type DrainWatcher interface {
	// Drained 返回 nodeID 的下线通知 channel：节点在线时是未关闭的 channel，已下线时是已关闭的
	// channel，尚未收到过任何 Apply 或 nodeID 为空串时返回 nil（永不触发）。
	Drained(nodeID string) <-chan struct{}
	// IsActive 报告 nodeID 是否处于最新拓扑中。尚未收到过 Apply 或 nodeID 为空串时返回 false。
	IsActive(nodeID string) bool
}

// DrainNotifier 是非阻塞的拓扑下线通知器。它包在任意 Rebalancer 之外，按 Node.ID() 跟踪最新拓扑：
// 节点从拓扑中消失时关闭它的通知 channel，长连接的持有者据此优雅收尾并换点。它自身零协程，
// Apply 不阻塞，也不修改传入的切片。
//
// 用法：drain := NewDrainNotifier(sel)，把原本推给 sel 的拓扑改为推给 drain（WatchDiscovery、静态
// 节点池都可以）；需要感知下线的一方在建流成功后经 drain.Drained(nodeID) 取通知 channel：
//
//   - 节点在线：返回它当前代际的未关闭 channel，节点下线（之后的 Apply 里不再有它）时被关闭；
//   - 节点已下线：返回已关闭的 channel，「Select 之后、Apply 之前」的竞态窗口因此被消除；
//   - 尚未收到过任何 Apply，或 nodeID 为空串：返回 nil，永不触发，调用方的 select 不会被打扰。
//
// 节点重新上线时得到一个全新的 channel，旧代际的 channel 保持关闭、不会复活。需要过滤瞬时的
// 拓扑抖动时，等待一个可选的 grace 窗口后再用 IsActive 二次确认。
//
// 下线通知一定晚于下游的拓扑切换：Apply 先登记新节点，再把拓扑转发给 downstream，最后才关闭下线
// 节点的 channel。被通知唤醒的调用方随即重新选点时，下游的快照里已经没有这个节点。
type DrainNotifier struct {
	// applyMu 串行化并发 Apply：每一次 Apply 的登记、转发与关闭全部完成后，下一次才开始，
	// 通知表与下游看到的拓扑因此保持同一顺序。
	applyMu sync.Mutex
	// mu 保护 signals 与 applied。转发下游期间不持有它，Drained / IsActive 从不等待下游。
	mu sync.Mutex
	// downstream 在构造后只读。
	downstream Rebalancer
	// closed 是「节点不在拓扑中」时返回的已关闭 channel，所有调用方共享，只读。
	closed chan struct{}
	// signals 保存各节点当前代际的通知 channel。Apply 转发下游期间，待下线节点的 channel 还留在
	// 表里，转发完成后才关闭并摘除；applied 为 false 时还没有收到过 Apply。
	signals map[string]chan struct{}
	applied bool
}

// NewDrainNotifier 创建通知器。每次 Apply 把节点切片的一份拷贝转发给 downstream；downstream 为 nil
// 时只维护通知，不转发。
func NewDrainNotifier(downstream Rebalancer) *DrainNotifier {
	closed := make(chan struct{})
	close(closed)
	return &DrainNotifier{downstream: downstream, closed: closed}
}

// Apply 用 nodes 全量替换拓扑：只按节点 ID 做内存集合 diff，nil 节点与 ID 为空串的节点被忽略，
// 同一次 Apply 内 ID 重复的节点按首个为准。它分三个阶段：新上线或重新上线的节点先得到新的未关闭
// channel；随后在锁外把 nodes 的一份拷贝转发给 downstream；下游不再有消失的节点之后，才关闭它们的
// channel 并摘除。转发期间不持锁，downstream 反向查询 Drained / IsActive 不会死锁；并发的 Apply
// 被串行化。Apply 表达成员拓扑变更，运行期的健康变化请走 Reporter.Report。
func (d *DrainNotifier) Apply(nodes []Node) {
	d.applyMu.Lock()
	defer d.applyMu.Unlock()

	// 阶段 1：只登记新节点。待下线节点的 channel 此时既不摘除也不关闭，下游刚发布新拓扑时，
	// 对新节点查询 Drained 拿到的一定是未关闭的 channel。
	d.mu.Lock()
	keep := d.admitLocked(nodes)
	downstream := d.downstream
	d.mu.Unlock()

	// 阶段 2：锁外转发，下线节点自此从下游的拓扑中消失。
	if downstream != nil {
		downstream.Apply(slices.Clone(nodes))
	}

	// 阶段 3：下游已经切换完毕，现在关闭下线节点的 channel，被唤醒的调用方随即换点。
	d.mu.Lock()
	d.retireLocked(keep)
	d.mu.Unlock()
}

// Drained 返回 nodeID 的下线通知 channel：节点下线时它被关闭，等待方据此收尾。
//
// 尚未收到过 Apply 或 nodeID 为空串时返回 nil（永不触发）；nodeID 在最新拓扑中时返回它当前代际的
// 未关闭 channel；已收到过 Apply 但 nodeID 不在拓扑中时返回已关闭的 channel。
func (d *DrainNotifier) Drained(nodeID string) <-chan struct{} {
	if nodeID == "" {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.applied {
		return nil
	}
	if ch, ok := d.signals[nodeID]; ok {
		return ch
	}
	return d.closed
}

// IsActive 报告 nodeID 是否处于最新拓扑中。尚未收到过 Apply 或 nodeID 为空串时返回 false。
func (d *DrainNotifier) IsActive(nodeID string) bool {
	if nodeID == "" {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	_, active := d.signals[nodeID]
	return d.applied && active
}

// admitLocked 在持锁状态下登记新拓扑：返回它的 ID 集合，把新上线或重新上线的节点加进 signals
// 并分配新 channel；已经在 signals 里的节点（含尚未摘除的待下线节点）沿用当前代际。
func (d *DrainNotifier) admitLocked(nodes []Node) map[string]struct{} {
	keep := make(map[string]struct{}, len(nodes))
	if d.signals == nil {
		d.signals = make(map[string]chan struct{}, len(nodes))
	}
	for _, node := range nodes {
		if node == nil {
			continue
		}
		id := node.ID()
		if id == "" {
			continue
		}
		if _, seen := keep[id]; seen {
			continue
		}
		keep[id] = struct{}{}
		if _, ok := d.signals[id]; !ok {
			d.signals[id] = make(chan struct{})
		}
	}
	d.applied = true
	return keep
}

// retireLocked 在持锁状态下摘除下线节点：signals 里不在 keep 中的节点，其 channel 被关闭并移除。
// 关闭与移除在同一把锁内完成，先取到通知 channel、再看到节点不活跃的调用方拿到的 channel 一定已关闭。
func (d *DrainNotifier) retireLocked(keep map[string]struct{}) {
	for id, ch := range d.signals {
		if _, staying := keep[id]; staying {
			continue
		}
		close(ch)
		delete(d.signals, id)
	}
}
