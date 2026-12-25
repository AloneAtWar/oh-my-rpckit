package kratos

import (
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// 本包的非测试代码只允许依赖三方：Go 标准库、本仓库的 selector 与 go-kratos/kratos/v3。
// chain、transport、adapter 等业务包一旦被 import，这条测试就会失败。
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
				t.Errorf("%s imports %q; selector/kratos may only import the standard library, "+
					"the selector package and go-kratos/kratos/v3", name, path)
			}
		}
	}
	if imported == 0 {
		t.Fatal("no production imports found; the scan did not see the package sources")
	}
}

// allowedImport 报告 import 路径是否在允许的依赖范围内：标准库的 import 路径首段不含 "."，
// 仓库内包与第三方包都含。
func allowedImport(path string) bool {
	if path == "github.com/AloneAtWar/oh-my-rpckit/selector" ||
		strings.HasPrefix(path, "github.com/go-kratos/kratos/v3/") {
		return true
	}
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
