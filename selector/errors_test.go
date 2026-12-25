package selector

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestUnavailableReasonsAreDistinctAndNonZero(t *testing.T) {
	all := []UnavailableReason{ReasonEmptyPool, ReasonAllExcluded, ReasonAllFiltered, ReasonRateLimited, ReasonCircuitOpen}
	seen := make(map[UnavailableReason]bool, len(all))
	for i, reason := range all {
		if reason == 0 {
			t.Fatalf("reason at index %d is the zero value", i)
		}
		if seen[reason] {
			t.Fatalf("reason %d is declared twice", reason)
		}
		if int(reason) != i+1 {
			t.Fatalf("reason at index %d has value %d, want %d", i, reason, i+1)
		}
		seen[reason] = true
	}
}

func TestUnavailableReasonString(t *testing.T) {
	tests := []struct {
		reason UnavailableReason
		want   string
	}{
		{ReasonEmptyPool, "empty pool"},
		{ReasonAllExcluded, "all excluded"},
		{ReasonAllFiltered, "all filtered"},
		{ReasonRateLimited, "rate limited"},
		{ReasonCircuitOpen, "circuit open"},
		{0, "unknown"},
		{UnavailableReason(99), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.reason.String(); got != tt.want {
			t.Errorf("UnavailableReason(%d).String() = %q, want %q", tt.reason, got, tt.want)
		}
	}
}

func TestUnavailableErrorMessages(t *testing.T) {
	tests := []struct {
		name string
		err  *UnavailableError
		want string
	}{
		{
			name: "nil receiver falls back to the sentinel",
			err:  nil,
			want: "selector: no available node",
		},
		{
			name: "reason only",
			err:  &UnavailableError{Reason: ReasonEmptyPool},
			want: "selector: no available node (reason=empty pool)",
		},
		{
			name: "zero reason is reported as unknown",
			err:  &UnavailableError{},
			want: "selector: no available node (reason=unknown)",
		},
		{
			name: "reason with detail",
			err:  &UnavailableError{Reason: ReasonAllFiltered, Detail: "min block height 100"},
			want: "selector: no available node (reason=all filtered; detail=min block height 100)",
		},
		{
			name: "reason with retry after",
			err:  &UnavailableError{Reason: ReasonRateLimited, RetryAfter: 3 * time.Second},
			want: "selector: no available node (reason=rate limited; retry_after=3s)",
		},
		{
			name: "everything in a fixed order",
			err:  &UnavailableError{Reason: ReasonCircuitOpen, RetryAfter: 1500 * time.Millisecond, Detail: "health 0"},
			want: "selector: no available node (reason=circuit open; detail=health 0; retry_after=1.5s)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestUnavailableErrorAlwaysMatchesErrNoAvailable(t *testing.T) {
	uerr := &UnavailableError{Reason: ReasonRateLimited}
	if !errors.Is(uerr, ErrNoAvailable) {
		t.Fatal("errors.Is(*UnavailableError, ErrNoAvailable) = false, want true")
	}
	if errors.Unwrap(uerr) != ErrNoAvailable {
		t.Fatalf("Unwrap() = %v, want ErrNoAvailable", errors.Unwrap(uerr))
	}
	if !errors.Is(fmt.Errorf("pick: %w", uerr), ErrNoAvailable) {
		t.Fatal("errors.Is lost ErrNoAvailable through one wrapping layer")
	}

	// 两个哨兵互不重叠。
	if errors.Is(ErrNoAvailable, ErrPinnedNodeUnavailable) || errors.Is(ErrPinnedNodeUnavailable, ErrNoAvailable) {
		t.Fatal("ErrNoAvailable and ErrPinnedNodeUnavailable match each other; they must stay distinct")
	}
}
