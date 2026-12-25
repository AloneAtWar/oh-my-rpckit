package selector

import (
	"strings"
	"testing"
)

func TestNewNodeRejectsBlankIDOrAddress(t *testing.T) {
	tests := []struct {
		name       string
		id         string
		address    string
		wantDetail string
	}{
		{name: "empty id", id: "", address: "http://node-1", wantDetail: "id"},
		{name: "blank id", id: " \t", address: "http://node-1", wantDetail: "id"},
		{name: "empty address", id: "node-1", address: "", wantDetail: "address"},
		{name: "blank address", id: "node-1", address: "\n ", wantDetail: "address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, err := NewNode(tt.id, "http", tt.address)
			if err == nil {
				t.Fatalf("NewNode(%q, %q) error = nil, want an error", tt.id, tt.address)
			}
			if !strings.Contains(err.Error(), tt.wantDetail) {
				t.Errorf("NewNode(%q, %q) error = %q, want it to mention %q", tt.id, tt.address, err, tt.wantDetail)
			}
			if node != nil {
				t.Errorf("NewNode(%q, %q) = %v with an error, want nil", tt.id, tt.address, node)
			}
		})
	}
}

func TestNewNodeAppliesOptionsAndClonesMetadata(t *testing.T) {
	md := map[string]string{"archive": "true", "vendor": "self-hosted"}
	node, err := NewNode(" node-1 ", "https", " https://node-1:8545 ",
		WithServiceName("evm"), WithInitialWeight(10), WithVersion("v1.2.3"), WithMetadata(md))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}

	// id 与 address 去除首尾空白后保存，其余字段来自选项。
	if got := node.ID(); got != "node-1" {
		t.Errorf("ID() = %q, want %q", got, "node-1")
	}
	if got := node.Address(); got != "https://node-1:8545" {
		t.Errorf("Address() = %q, want %q", got, "https://node-1:8545")
	}
	if got := node.Scheme(); got != "https" {
		t.Errorf("Scheme() = %q, want %q", got, "https")
	}
	if got := node.ServiceName(); got != "evm" {
		t.Errorf("ServiceName() = %q, want %q", got, "evm")
	}
	weight := node.InitialWeight()
	if weight == nil || *weight != 10 {
		t.Errorf("InitialWeight() = %v, want 10", weight)
	}
	if got := node.Version(); got != "v1.2.3" {
		t.Errorf("Version() = %q, want %q", got, "v1.2.3")
	}

	// 入参 map 被克隆：构造之后外部修改它不影响节点。
	md["archive"] = "false"
	md["injected"] = "1"
	if got := node.Metadata(); got["archive"] != "true" || len(got) != 2 {
		t.Errorf("Metadata() = %v after mutating the input map, want the original two labels", got)
	}
}

func TestNewNodeWithoutOptionsHasZeroValues(t *testing.T) {
	// nil 选项被忽略。
	node, err := NewNode("direct", "", "http://127.0.0.1:8545", nil)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	if node.Scheme() != "" || node.ServiceName() != "" || node.Version() != "" {
		t.Errorf("strings = (%q, %q, %q), want all empty", node.Scheme(), node.ServiceName(), node.Version())
	}
	if node.InitialWeight() != nil {
		t.Errorf("InitialWeight() = %v, want nil", node.InitialWeight())
	}
	if node.Metadata() != nil {
		t.Errorf("Metadata() = %v, want nil", node.Metadata())
	}

	cloned, err := NewNode("clone", "http", "http://clone", WithMetadata(nil))
	if err != nil {
		t.Fatalf("NewNode with nil metadata: %v", err)
	}
	if cloned.Metadata() != nil {
		t.Errorf("WithMetadata(nil) produced %v, want a nil map", cloned.Metadata())
	}
}

func TestNewNodeWeightsAreIndependentPerNode(t *testing.T) {
	first := mustNode(t, "first", WithInitialWeight(1))
	second := mustNode(t, "second", WithInitialWeight(2))
	firstWeight, secondWeight := first.InitialWeight(), second.InitialWeight()
	if firstWeight == nil || secondWeight == nil || firstWeight == secondWeight {
		t.Fatalf("InitialWeight() = %p / %p, want two distinct non-nil pointers", firstWeight, secondWeight)
	}
	*firstWeight = 99
	if *secondWeight != 2 {
		t.Fatalf("changing the first node's weight also changed the second one to %d", *secondWeight)
	}
}
