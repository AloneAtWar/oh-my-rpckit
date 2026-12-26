package stream

import (
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// TestProductionImportsStayWithinBoundary 验证 stream 生产代码仅依赖 Go 标准库与顶层 selector，
// 不引入 gRPC、Kratos 或任何业务包，与 .golangci.yml 的 depguard 规则 foundation-stream 一致。
func TestProductionImportsStayWithinBoundary(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package directory: %v", err)
	}
	imported := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, spec := range file.Imports {
			imported++
			path := strings.Trim(spec.Path.Value, `"`)
			if !allowedImport(path) {
				t.Errorf("%s imports %q; the stream package may only import the standard library and selector", name, path)
			}
		}
	}
	if imported == 0 {
		t.Fatal("no production imports found; the scan did not see the package sources")
	}
}

// allowedImport 报告 import 路径是否在允许的依赖范围内：标准库首段不含 "."，其余仅允许顶层 selector。
func allowedImport(path string) bool {
	if path == "github.com/AloneAtWar/oh-my-rpckit/selector" {
		return true
	}
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
