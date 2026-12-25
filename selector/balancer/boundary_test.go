package balancer

import (
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// TestProductionImportsStayWithinBoundary 验证生产代码仅依赖标准库与 selector。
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
			if path != "github.com/AloneAtWar/oh-my-rpckit/selector" && strings.Contains(strings.Split(path, "/")[0], ".") {
				t.Errorf("%s imports %q", entry.Name(), path)
			}
		}
	}
}
