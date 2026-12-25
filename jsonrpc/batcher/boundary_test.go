package batcher

import (
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// TestProductionImportsStayWithinBoundary 验证生产代码仅依赖标准库、顶层 selector 与顶层 jsonrpc，
// 与 .golangci.yml 的 depguard 规则 foundation-jsonrpc-batcher 一致：连 kratos/v3 也不依赖。
func TestProductionImportsStayWithinBoundary(t *testing.T) {
	allowed := map[string]bool{
		"github.com/AloneAtWar/oh-my-rpckit/selector": true,
		"github.com/AloneAtWar/oh-my-rpckit/jsonrpc":  true,
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	imported := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range file.Imports {
			imported++
			path := strings.Trim(spec.Path.Value, `"`)
			// 标准库的导入路径第一段不含点。
			if allowed[path] || !strings.Contains(strings.Split(path, "/")[0], ".") {
				continue
			}
			t.Errorf("%s imports %q; the batcher package may only import the standard library, selector and jsonrpc", name, path)
		}
	}
	if imported == 0 {
		t.Fatal("no production imports found; the scan did not see the package sources")
	}
}

// TestTransportExposesNoClose 守护生命周期边界：微批攒包器没有常驻协程、没有需要关闭的资源，*Transport
// 的方法集合里只有 NodeTransport 的 Send，不能出现 Close、Stop、Flush 之类的生命周期入口。
func TestTransportExposesNoClose(t *testing.T) {
	transport, err := New(&recorder{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var _ jsonrpc.NodeTransport = transport
	typ := reflect.TypeOf(transport)
	if _, ok := typ.MethodByName("Close"); ok {
		t.Error("*Transport must not expose Close(): the batcher owns no goroutine or resource to release")
	}
	exported := make([]string, 0, typ.NumMethod())
	for i := range typ.NumMethod() {
		exported = append(exported, typ.Method(i).Name)
	}
	if !slices.Equal(exported, []string{"Send"}) {
		t.Errorf("*Transport exports %v, want only Send()", exported)
	}
}
