package kratos

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/selector/node/direct"
	"github.com/go-kratos/kratos/v3/selector/p2c"
	"github.com/go-kratos/kratos/v3/selector/wrr"
)

// wantNoKratosError 断言转译后 Kratos 看到的是成功。
func wantNoKratosError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("Kratos DoneInfo.Err = %v, want nil", err)
	}
}

// wantSameError 断言 info.Err 原样透传给 Kratos。
func wantSameError(info selector.DoneInfo) func(*testing.T, error) {
	return func(t *testing.T, err error) {
		t.Helper()
		if err != info.Err {
			t.Fatalf("Kratos DoneInfo.Err = %v, want the original error %v", err, info.Err)
		}
	}
}

// wantPenalty 断言转译结果是由 Outcome 合成的 Kratos ServiceUnavailable。
func wantPenalty(outcome selector.Outcome, cause error) func(*testing.T, error) {
	return func(t *testing.T, err error) {
		t.Helper()
		if !kerrors.IsServiceUnavailable(err) {
			t.Fatalf("Kratos DoneInfo.Err = %v, want a ServiceUnavailable error", err)
		}
		if got := kerrors.Reason(err); got != penaltyReason {
			t.Errorf("reason = %q, want %q", got, penaltyReason)
		}
		if got := kerrors.FromError(err).Message; got != outcome.String() {
			t.Errorf("message = %q, want the outcome %q", got, outcome)
		}
		if cause != nil && !errors.Is(err, cause) {
			t.Errorf("error %v does not keep the cause %v", err, cause)
		}
	}
}

// TestTranslateDoneInfo 验证 8 态 Outcome 与 OutcomeAuto 的转译规则。
func TestTranslateDoneInfo(t *testing.T) {
	cause := &rpcError{code: -32005, msg: "resource limit exceeded"}
	cases := []struct {
		name  string
		info  selector.DoneInfo
		check func(*testing.T, error)
	}{
		{"success", selector.DoneInfo{Outcome: selector.OutcomeSuccess}, wantNoKratosError},
		{"success with business error", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Err: errors.New("execution reverted")}, wantNoKratosError},
		{"canceled", selector.DoneInfo{Outcome: selector.OutcomeCanceled, Err: context.Canceled}, wantNoKratosError},
		{"data unavailable", selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable, Err: errors.New("header not found")}, wantNoKratosError},
		{"unsupported", selector.DoneInfo{Outcome: selector.OutcomeUnsupported, Err: &rpcError{code: -32601, msg: "method not found"}}, wantNoKratosError},
		{"observed", selector.DoneInfo{Outcome: selector.OutcomeObserved}, wantNoKratosError},
		{"node error", selector.DoneInfo{Outcome: selector.OutcomeNodeError}, wantPenalty(selector.OutcomeNodeError, nil)},
		{"node error with custom rpc error", selector.DoneInfo{Outcome: selector.OutcomeNodeError, Err: cause}, wantPenalty(selector.OutcomeNodeError, cause)},
		{"rate limited with custom rpc error", selector.DoneInfo{Outcome: selector.OutcomeRateLimited, Err: cause}, wantPenalty(selector.OutcomeRateLimited, cause)},
		{"auto without error", selector.DoneInfo{Outcome: selector.OutcomeAuto}, wantNoKratosError},
		{"auto with canceled", selector.DoneInfo{Outcome: selector.OutcomeAuto, Err: fmt.Errorf("hedge branch canceled: %w", context.Canceled)}, wantNoKratosError},
		{"auto with service unavailable", selector.DoneInfo{Err: kerrors.ServiceUnavailable("upstream", "down")}, nil},
		{"auto with network error", selector.DoneInfo{Err: &net.OpError{Op: "dial", Err: errors.New("connection refused")}}, nil},
		{"auto with custom rpc error", selector.DoneInfo{Err: cause}, nil},
		{"unknown outcome", selector.DoneInfo{Outcome: selector.Outcome(99), Err: errors.New("whatever")}, wantNoKratosError},
	}
	for i := range cases {
		if cases[i].check == nil {
			cases[i].check = wantSameError(cases[i].info)
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := translateDoneInfo(tc.info, defaultOutcomePenalty)
			tc.check(t, got.Err)
		})
	}
}

// TestTranslateDoneInfoPassesReplyMD 验证 ReplyMD 原样透传。
func TestTranslateDoneInfoPassesReplyMD(t *testing.T) {
	md := replyMD{"x-trace-id": "abc", "x-rate-remaining": "42"}
	got := translateDoneInfo(selector.DoneInfo{Outcome: selector.OutcomeNodeError, ReplyMD: md}, defaultOutcomePenalty)
	if got.ReplyMD == nil {
		t.Fatal("Kratos DoneInfo.ReplyMD = nil, want the original reply metadata")
	}
	if key, want := "x-trace-id", "abc"; got.ReplyMD.Get(key) != want {
		t.Errorf("Kratos DoneInfo.ReplyMD.Get(%q) = %q, want %q", key, got.ReplyMD.Get(key), want)
	}
	if key, want := "x-rate-remaining", "42"; got.ReplyMD.Get(key) != want {
		t.Errorf("Kratos DoneInfo.ReplyMD.Get(%q) = %q, want %q", key, got.ReplyMD.Get(key), want)
	}
}

// TestTranslateDoneInfoWithoutPenaltyFunction 验证罚分判定为 nil 时退回默认规则。
func TestTranslateDoneInfoWithoutPenaltyFunction(t *testing.T) {
	if got := translateDoneInfo(selector.DoneInfo{Outcome: selector.OutcomeNodeError}, nil); !kerrors.IsServiceUnavailable(got.Err) {
		t.Fatalf("Kratos DoneInfo.Err = %v, want the default penalty for OutcomeNodeError", got.Err)
	}
}

// TestTranslateDoneInfoCustomPenalty 验证 WithOutcomePenalty 的判定完全替代默认规则，
// 且不作用于 OutcomeAuto。
func TestTranslateDoneInfoCustomPenalty(t *testing.T) {
	calls := 0
	onlyDataUnavailable := func(outcome selector.Outcome) bool {
		calls++
		return outcome == selector.OutcomeDataUnavailable
	}
	penalized := translateDoneInfo(selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable}, onlyDataUnavailable)
	if !kerrors.IsServiceUnavailable(penalized.Err) {
		t.Errorf("Err = %v, want the custom rule to penalize OutcomeDataUnavailable", penalized.Err)
	}
	exempt := translateDoneInfo(selector.DoneInfo{Outcome: selector.OutcomeNodeError}, onlyDataUnavailable)
	if exempt.Err != nil {
		t.Errorf("Err = %v, want the custom rule to exempt OutcomeNodeError", exempt.Err)
	}
	before := calls
	auto := translateDoneInfo(selector.DoneInfo{Outcome: selector.OutcomeAuto, Err: context.Canceled}, onlyDataUnavailable)
	if auto.Err != nil || calls != before {
		t.Errorf("OutcomeAuto must pass through without consulting the penalty function: err=%v calls=%d", auto.Err, calls-before)
	}
}

// TestKratosBalancerEWMAFollowsOutcome 用真实的 p2c + ewma 验证 8 态 Outcome 的实际效果：
// 罚分的结论把节点权重压到 0，不罚分的结论让权重保持为正。
func TestKratosBalancerEWMAFollowsOutcome(t *testing.T) {
	exemptNodeError := func(outcome selector.Outcome) bool { return outcome != selector.OutcomeNodeError }
	custom := []KratosAdapterOption{WithOutcomePenalty(exemptNodeError)}
	cases := []struct {
		name      string
		info      selector.DoneInfo
		opts      []KratosAdapterOption
		penalized bool
	}{
		{"success", selector.DoneInfo{}, nil, false},
		{"success with business error", selector.DoneInfo{Outcome: selector.OutcomeSuccess, Err: errors.New("execution reverted")}, nil, false},
		{"canceled", selector.DoneInfo{Outcome: selector.OutcomeCanceled, Err: context.Canceled}, nil, false},
		{"data unavailable", selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable, Err: errors.New("header not found")}, nil, false},
		{"unsupported", selector.DoneInfo{Outcome: selector.OutcomeUnsupported, Err: &rpcError{code: -32601, msg: "method not found"}}, nil, false},
		{"observed", selector.DoneInfo{Outcome: selector.OutcomeObserved}, nil, false},
		{"node error", selector.DoneInfo{Outcome: selector.OutcomeNodeError}, nil, true},
		{"node error with custom rpc error", selector.DoneInfo{Outcome: selector.OutcomeNodeError, Err: &rpcError{code: -32005, msg: "resource limit exceeded"}}, nil, true},
		{"rate limited with custom rpc error", selector.DoneInfo{Outcome: selector.OutcomeRateLimited, Err: &rpcError{code: 429, msg: "too many requests"}}, nil, true},
		{"auto with canceled", selector.DoneInfo{Err: fmt.Errorf("hedge branch canceled: %w", context.Canceled)}, nil, false},
		{"auto with service unavailable", selector.DoneInfo{Err: kerrors.ServiceUnavailable("upstream", "down")}, nil, true},
		{"auto with network error", selector.DoneInfo{Err: &net.OpError{Op: "dial", Err: errors.New("connection refused")}}, nil, true},
		{"custom rule penalizes everything but node error", selector.DoneInfo{Outcome: selector.OutcomeDataUnavailable}, custom, true},
		{"custom rule exempts node error", selector.DoneInfo{Outcome: selector.OutcomeNodeError}, custom, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := mustNode(t, "n")
			bal := asStateful(t, FromKratosBuilder(p2c.NewBuilder(), tc.opts...).Build())
			bal.Apply([]selector.Node{node})
			for range 3 {
				_, done, err := bal.Pick(context.Background(), selector.PickRequest{PinNodeID: "n"}, []selector.Node{node})
				if err != nil {
					t.Fatalf("Pick: %v", err)
				}
				done(context.Background(), tc.info)
				time.Sleep(2 * time.Millisecond)
			}
			weight := cachedWeighted(t, bal, "n").Weight()
			switch {
			case tc.penalized && weight != 0:
				t.Fatalf("a penalized outcome must drive the ewma weight to 0, got %v", weight)
			case !tc.penalized && weight <= 0:
				t.Fatalf("an exempt outcome must keep the ewma weight positive, got %v", weight)
			}
		})
	}
}

// TestKratosBalancerP2CAvoidsPenalizedNode 验证罚分真的改变了多候选下的选点：
// 权重被压到 0 的节点在 p2c 里一次也不会被选中。
func TestKratosBalancerP2CAvoidsPenalizedNode(t *testing.T) {
	bal := asStateful(t, FromKratosBuilder(p2c.NewBuilder()).Build())
	x, y := mustNode(t, "x"), mustNode(t, "y")
	bal.Apply([]selector.Node{x, y})
	penalize(t, bal, x, 3)

	picked := map[string]int{}
	for range 30 {
		node, done, err := bal.Pick(context.Background(), selector.PickRequest{}, []selector.Node{x, y})
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		picked[node.ID()]++
		done(context.Background(), selector.DoneInfo{})
	}
	if picked["x"] != 0 {
		t.Fatalf("p2c picked the penalized node %d time(s), want 0", picked["x"])
	}
	if picked["y"] != 30 {
		t.Fatalf("p2c picked the healthy node %d time(s), want 30", picked["y"])
	}
}

// TestKratosBalancerPassesReplyMDToKratos 验证 ReplyMD 经适配器原样到达 Kratos 的结束回调。
func TestKratosBalancerPassesReplyMDToKratos(t *testing.T) {
	recorder := &recordingBuilder{inner: &direct.Builder{}}
	bal := asStateful(t, FromKratosBalancer((&wrr.Builder{}).Build(), recorder))
	nodes := mustNodes(t, "a", "b")
	bal.Apply(nodes)
	for _, outcome := range []selector.Outcome{selector.OutcomeSuccess, selector.OutcomeRateLimited} {
		node, done, err := bal.Pick(context.Background(), selector.PickRequest{}, nodes)
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		done(context.Background(), selector.DoneInfo{Outcome: outcome, ReplyMD: replyMD{"x-trace-id": node.ID()}})
	}
	infos := recorder.recorded()
	if len(infos) != 2 {
		t.Fatalf("Kratos received %d callbacks, want 2", len(infos))
	}
	if got := infos[0].ReplyMD.Get("x-trace-id"); got != "a" {
		t.Errorf("first callback ReplyMD = %q, want %q", got, "a")
	}
	if got := infos[1].ReplyMD.Get("x-trace-id"); got != "b" {
		t.Errorf("second callback ReplyMD = %q, want %q", got, "b")
	}
	if !kerrors.IsServiceUnavailable(infos[1].Err) {
		t.Errorf("second callback Err = %v, want the penalty for OutcomeRateLimited", infos[1].Err)
	}
}

// TestKratosBalancerNilPenaltyOptionKeepsDefault 验证 WithOutcomePenalty(nil) 保持默认罚分规则。
func TestKratosBalancerNilPenaltyOptionKeepsDefault(t *testing.T) {
	node := mustNode(t, "n")
	bal := asStateful(t, FromKratosBuilder(p2c.NewBuilder(), nil, WithOutcomePenalty(nil)).Build())
	bal.Apply([]selector.Node{node})
	penalize(t, bal, node, 2)
	if got := cachedWeighted(t, bal, "n").Weight(); got != 0 {
		t.Fatalf("weight = %v, want 0: the default rule must penalize OutcomeNodeError", got)
	}
}
