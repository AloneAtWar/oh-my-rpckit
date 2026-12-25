package selector

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestFilterFuncKeepsMatchingNodesInANewSlice(t *testing.T) {
	nodes := nodesByIDs(t, "archive-1", "full-1", "archive-2")
	before := slices.Clone(nodes)

	got := FilterFunc(func(n Node) bool { return strings.HasPrefix(n.ID(), "archive-") })(context.Background(), PickRequest{}, nodes)

	if ids := nodeIDs(got); !slices.Equal(ids, []string{"archive-1", "archive-2"}) {
		t.Fatalf("FilterFunc kept %v, want [archive-1 archive-2]", ids)
	}
	if sharesFirstElement(got, nodes) {
		t.Fatal("FilterFunc reused the input slice; it must return a new one")
	}
	if !slices.Equal(nodes, before) {
		t.Fatalf("FilterFunc mutated its input: %v", nodeIDs(nodes))
	}
}

func TestFilterFuncDropsEverythingWhenNothingMatches(t *testing.T) {
	nodes := nodesByIDs(t, "n1", "n2")
	got := FilterFunc(func(Node) bool { return false })(context.Background(), PickRequest{}, nodes)
	if len(got) != 0 {
		t.Fatalf("FilterFunc kept %v, want nothing", nodeIDs(got))
	}
}

func TestFiltersPassThroughWhenMatchIsNil(t *testing.T) {
	nodes := nodesByIDs(t, "n1", "n2")
	filters := map[string]NodeFilter{"FilterFunc": FilterFunc(nil), "PreferFilter": PreferFilter(nil)}
	for name, filter := range filters {
		got := filter(context.Background(), PickRequest{}, nodes)
		if !sharesFirstElement(got, nodes) {
			t.Errorf("%s(nil) returned a different slice %v, want the original one", name, nodeIDs(got))
		}
	}
}

func TestPreferFilterReturnsOnlyMatchesWhenAny(t *testing.T) {
	nodes := nodesByIDs(t, "free-1", "paid-1", "free-2")
	before := slices.Clone(nodes)

	got := PreferFilter(func(n Node) bool { return strings.HasPrefix(n.ID(), "free-") })(context.Background(), PickRequest{}, nodes)

	if ids := nodeIDs(got); !slices.Equal(ids, []string{"free-1", "free-2"}) {
		t.Fatalf("PreferFilter kept %v, want [free-1 free-2]", ids)
	}
	if sharesFirstElement(got, nodes) {
		t.Fatal("PreferFilter reused the input slice for a non-empty match; it must return a new one")
	}
	if !slices.Equal(nodes, before) {
		t.Fatalf("PreferFilter mutated its input: %v", nodeIDs(nodes))
	}
}

func TestPreferFilterFallsBackToAllNodesWhenNothingMatches(t *testing.T) {
	nodes := nodesByIDs(t, "n1", "n2")

	got := PreferFilter(func(n Node) bool { return n.ID() == "other" })(context.Background(), PickRequest{}, nodes)

	if !sharesFirstElement(got, nodes) {
		t.Fatalf("PreferFilter returned %v without a match, want the original slice", nodeIDs(got))
	}
	if !slices.Equal(got, nodes) {
		t.Fatalf("PreferFilter fallback = %v, want the untouched %v", nodeIDs(got), nodeIDs(nodes))
	}
}

func TestFiltersIgnoreContextAndRequest(t *testing.T) {
	// FilterFunc / PreferFilter 只看节点谓词；传入的 ctx 与 req 不影响结果。
	nodes := nodesByIDs(t, "n1", "n2")
	req := PickRequest{Operation: "eth_getLogs", PinNodeID: "n2", Exclude: []string{"n1"}}
	want := []string{"n1", "n2"}
	keepAll := func(Node) bool { return true }

	got := FilterFunc(keepAll)(context.Background(), req, nodes)
	if ids := nodeIDs(got); !slices.Equal(ids, want) {
		t.Fatalf("FilterFunc returned %v, want %v", ids, want)
	}
	got = PreferFilter(keepAll)(context.Background(), req, nodes)
	if ids := nodeIDs(got); !slices.Equal(ids, want) {
		t.Fatalf("PreferFilter returned %v, want %v", ids, want)
	}
}
