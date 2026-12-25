package jsonrpc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// defaultPinAttempts 是 DoPinned 在 MaxAttempts 不为正数时采用的尝试次数（含首次）。
const defaultPinAttempts = 3

// pinSessionKey 是 context 中存放 *PinSession 的键类型。
type pinSessionKey struct{}

// PinSession 把一段多次 RPC 的调用绑定到同一个节点上：状态读取之类的逻辑调用由多次子 RPC 组成，
// 只有落在同一节点上才能得到一致的视图。会话是懒绑定的——第一次选点之前没有节点，首次选点成功后
// 记下 Node.ID()，之后的子调用都经 selector.WithPin 固定到它。
//
// 用法是把它经 WithPinSession 挂到 ctx 上，再由 HTTPClient 在选点时读取；零值可直接使用，
// 必须以指针使用，不得复制。并发子调用可以同时读 NodeID 与触发首次选点。
type PinSession struct {
	// mu 只包裹首次选点的内存级 Select，绝不跨网络 I/O：并发子调用同时进入首次选点时，
	// 只有一个真正选点，其余等锁后读到已 Pin 的节点。
	mu sync.Mutex
	// nodeID 保存已 Pin 的 Node.ID()；nil 表示尚未选点。
	nodeID atomic.Pointer[string]
}

// NewPinSession 构造尚未选出节点的 PinSession。
func NewPinSession() *PinSession { return &PinSession{} }

// NodeID 返回会话已 Pin 的 Node.ID()，尚未选点时返回空串。它无锁读取，可以在并发子调用中随意使用。
func (s *PinSession) NodeID() string {
	if s == nil {
		return ""
	}
	if id := s.nodeID.Load(); id != nil {
		return *id
	}
	return ""
}

// setNodeID 记录会话首次选中的 Node.ID()；已经 Pin 过时保持首次的节点不变。
func (s *PinSession) setNodeID(id string) {
	if s == nil || id == "" {
		return
	}
	s.nodeID.CompareAndSwap(nil, &id)
}

// WithPinSession 返回携带 s 的 context，并打上 selector.WithPinGuard：这段调用绑定到单个节点，
// 即使尚未选出具体节点，Failover 与 Hedge 也会跳过跨节点重试。s 为 nil 时只打守卫。
func WithPinSession(ctx context.Context, s *PinSession) context.Context {
	return context.WithValue(selector.WithPinGuard(ctx), pinSessionKey{}, s)
}

// PinSessionFromContext 返回 ctx 携带的 PinSession；ctx 为 nil、未携带或携带的是 nil 时返回 nil 与 false。
func PinSessionFromContext(ctx context.Context) (*PinSession, bool) {
	if ctx == nil {
		return nil, false
	}
	session, ok := ctx.Value(pinSessionKey{}).(*PinSession)
	return session, ok && session != nil
}

// PinRetryOptions 配置 DoPinned 的整轮重试。零值可用：最多尝试三轮，轮间不等待，重试判定用 IsRetryable。
type PinRetryOptions struct {
	// MaxAttempts 是包含首次的最大尝试次数；不为正数时取 3。
	MaxAttempts int
	// Backoff 返回第 n 次失败后（n 从 0 起）下一轮开始前的等待时长；为 nil 或返回非正数时不等待。
	// 等待期间 ctx 结束会立即返回 ctx.Err()。
	Backoff func(attempt int) time.Duration
	// ShouldRetry 判定一轮失败后是否重开一轮；为 nil 时用 IsRetryable。
	ShouldRetry func(error) bool
}

// DoPinned 以「固定到一个节点的会话」为单位执行 fn，失败后换节点重开一轮：
//
//   - 每一轮都新建一个 PinSession，经 WithPinSession 传给 fn，并把上一轮失败的节点加入本轮的
//     本地 Exclude，让新会话尽量落到别的节点上。这个排除集只作用于传给 fn 的 ctx，调用方原 ctx
//     上的选项不受影响；
//
//   - 一轮失败时，只有 fn 实际用过的节点（会话已 Pin 的那个）才被排除；选点就失败的轮次不排除任何节点；
//
//   - 被排除的节点加上调用方 ctx 上已有的 Exclude 把节点池排空时（ReasonAllExcluded）：本地已经
//     排除过节点的，说明是本地排除集排空的，这一轮没有发出任何请求，不算一次尝试——清空本地排除集，
//     立刻按同一次尝试补跑一轮（每次尝试至多补跑一次），让上一轮失败的节点还有机会被重试；本地没有
//     排除任何节点的，说明单靠调用方的 Exclude 就已排空，立即返回；
//
//   - 节点池为空或全部被过滤时立即返回；被 Pin 的节点下线、冷却、熔断，或错误可重试时换节点重开；
//
//   - 每轮开始前与轮间等待时都尊重 ctx 的结束；最后一轮失败后不再等待。
//
// 返回成功一轮的结果，或最后一轮的错误。fn 为 nil 时返回错误。
func DoPinned[T any](ctx context.Context, opts PinRetryOptions, fn func(context.Context, *PinSession) (T, error)) (T, error) {
	var zero T
	if fn == nil {
		return zero, errors.New("jsonrpc: DoPinned requires a non-nil function")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	shouldRetry := opts.ShouldRetry
	if shouldRetry == nil {
		shouldRetry = IsRetryable
	}
	attempts := opts.MaxAttempts
	if attempts <= 0 {
		attempts = defaultPinAttempts
	}
	var failed []string
	// resets 数当前这次尝试已经因为排空补跑过几轮，保证每次尝试至多补跑一次。
	for attempt, resets := 0, 0; ; {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		value, session, err := pinAttempt(ctx, fn, failed)
		if err == nil {
			return value, nil
		}
		hadFailed := len(failed) > 0
		if nodeID := session.NodeID(); nodeID != "" && !slices.Contains(failed, nodeID) {
			failed = append(failed, nodeID)
		}
		reset, retry := pinRetryDecision(err, hadFailed, shouldRetry)
		if reset && resets == 0 {
			failed, resets = nil, resets+1
			continue
		}
		if !retry || attempt == attempts-1 {
			return zero, err
		}
		if err := waitPinBackoff(ctx, opts.Backoff, attempt); err != nil {
			return zero, err
		}
		attempt, resets = attempt+1, 0
	}
}

// pinAttempt 执行一轮：新建 PinSession，经 WithPinSession 传给 fn，并在传给 fn 的 ctx 上追加本地
// 排除集 failed（调用方 ctx 上已有的选项原样保留）。
func pinAttempt[T any](ctx context.Context, fn func(context.Context, *PinSession) (T, error), failed []string) (T, *PinSession, error) {
	session := NewPinSession()
	value, err := fn(WithPinSession(selector.WithContextOptions(ctx, selector.WithExclude(failed...)), session), session)
	return value, session, err
}

// pinRetryDecision 判断一轮失败后是否重开一轮（retry），以及是否清空本地排除集（reset）。
// 选点失败带着 selector 的结构化原因，按原因裁决；其余错误交给 shouldRetry。
func pinRetryDecision(err error, hadFailed bool, shouldRetry func(error) bool) (reset, retry bool) {
	var unavailable *selector.UnavailableError
	if errors.As(err, &unavailable) {
		switch unavailable.Reason {
		case selector.ReasonAllExcluded:
			// 本地排除集与调用方的 Exclude 一起排空了节点池：清掉本地排除才有节点可选；
			// 本地没排除过节点时，补跑一轮也还是排空，直接返回。
			return hadFailed, hadFailed
		case selector.ReasonEmptyPool, selector.ReasonAllFiltered:
			// 换节点也选不出来：节点池为空，或没有节点满足过滤条件。
			return false, false
		default:
			// 全部冷却或熔断：换节点或稍后重试有意义。
			return false, true
		}
	}
	if errors.Is(err, selector.ErrPinnedNodeUnavailable) {
		// 被 Pin 的节点已不在池中：新会话重新选点。
		return false, true
	}
	return false, shouldRetry(err)
}

// waitPinBackoff 在第 attempt 次失败后等待 Backoff 给出的时长，ctx 结束时立即返回 ctx.Err()。
func waitPinBackoff(ctx context.Context, backoff func(int) time.Duration, attempt int) error {
	if backoff == nil {
		return nil
	}
	wait := backoff(attempt)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
