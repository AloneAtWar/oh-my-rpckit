package jsonrpc

import (
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strings"
	"testing"
)

// TestProductionImportsStayWithinBoundary 验证生产代码仅依赖标准库、顶层 selector 与 Kratos，
// 与 .golangci.yml 的 depguard 规则 foundation-jsonrpc 一致。
func TestProductionImportsStayWithinBoundary(t *testing.T) {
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
			if path == "github.com/AloneAtWar/oh-my-rpckit/selector" ||
				strings.HasPrefix(path, "github.com/go-kratos/kratos/v3") ||
				!strings.Contains(strings.Split(path, "/")[0], ".") {
				continue
			}
			t.Errorf("%s imports %q; the jsonrpc package may only import the standard library, selector and kratos/v3", name, path)
		}
	}
	if imported == 0 {
		t.Fatal("no production imports found; the scan did not see the package sources")
	}
}

// TestHTTPClientExposesNoClose 守护生命周期边界：客户端零协程，没有需要关闭的资源，
// 连接池属于可共享的 *http.Client；同时确认公共契约的四个方法都在。
func TestHTTPClientExposesNoClose(t *testing.T) {
	typ := reflect.TypeOf(&HTTPClient{})
	if _, ok := typ.MethodByName("Close"); ok {
		t.Error("*HTTPClient must not expose Close(): the client owns no goroutine or resource to release")
	}
	for _, name := range []string{"CallRaw", "BatchRaw", "Call", "Batch"} {
		if _, ok := typ.MethodByName(name); !ok {
			t.Errorf("*HTTPClient is missing %s()", name)
		}
	}
}
