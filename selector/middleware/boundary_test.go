package middleware

import (
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// TestProductionImportsStayWithinBoundary 验证生产代码仅依赖标准库、selector 与 Kratos。
func TestProductionImportsStayWithinBoundary(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), entry.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range file.Imports {
			path := strings.Trim(spec.Path.Value, `"`)
			if path == "github.com/AloneAtWar/oh-my-rpckit/selector" || strings.HasPrefix(path, "github.com/go-kratos/kratos/v3") || !strings.Contains(strings.Split(path, "/")[0], ".") {
				continue
			}
			t.Errorf("%s imports %q", entry.Name(), path)
		}
	}
}
