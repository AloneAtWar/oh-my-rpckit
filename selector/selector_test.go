package selector

import "testing"

func TestOutcomeValuesAreDistinctAndAutoIsZero(t *testing.T) {
	all := []Outcome{
		OutcomeAuto, OutcomeSuccess, OutcomeCanceled, OutcomeNodeError,
		OutcomeRateLimited, OutcomeDataUnavailable, OutcomeUnsupported, OutcomeObserved,
	}
	seen := make(map[Outcome]bool, len(all))
	for i, outcome := range all {
		if outcome != Outcome(i) {
			t.Fatalf("Outcome at index %d has value %d, want %d", i, outcome, i)
		}
		if seen[outcome] {
			t.Fatalf("Outcome %d is declared twice", outcome)
		}
		seen[outcome] = true
	}
	if got := (DoneInfo{}).Outcome; got != OutcomeAuto {
		t.Fatalf("zero DoneInfo.Outcome = %d, want OutcomeAuto", got)
	}
}

func TestOutcomeString(t *testing.T) {
	tests := []struct {
		outcome Outcome
		want    string
	}{
		{OutcomeAuto, "auto"},
		{OutcomeSuccess, "success"},
		{OutcomeCanceled, "canceled"},
		{OutcomeNodeError, "node error"},
		{OutcomeRateLimited, "rate limited"},
		{OutcomeDataUnavailable, "data unavailable"},
		{OutcomeUnsupported, "unsupported"},
		{OutcomeObserved, "observed"},
		{Outcome(99), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.outcome.String(); got != tt.want {
			t.Errorf("Outcome(%d).String() = %q, want %q", tt.outcome, got, tt.want)
		}
	}
}

func TestRebalancerFunc(t *testing.T) {
	// nil 函数是可用的空操作。
	var target Rebalancer = RebalancerFunc(nil)
	target.Apply([]Node{mustNode(t, "n1")})

	nodes := nodesByIDs(t, "n1", "n2")
	calls := 0
	var applied []Node
	spy := RebalancerFunc(func(got []Node) {
		calls++
		applied = got
	})
	spy.Apply(nodes)
	if calls != 1 {
		t.Fatalf("Apply called f %d times, want 1", calls)
	}
	if !sharesFirstElement(applied, nodes) || len(applied) != len(nodes) {
		t.Fatalf("Apply passed %v, want the original slice %v", nodeIDs(applied), nodeIDs(nodes))
	}
}
