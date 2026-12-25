package selector

import (
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strings"
	"testing"

	kselector "github.com/go-kratos/kratos/v3/selector"
)

// 本包 Node 的方法集合是 kratos selector.Node 的超集：任何 Node 都能直接当作 kratos 节点使用。
// 这条约束只在测试文件里引用 kratos 核对，生产代码仍然零第三方依赖。
var (
	_ kselector.Node = Node(nil)
	_ kselector.Node = (*staticNode)(nil)
)

// TestProductionImportsOnlyStandardLibrary 验证零依赖边界：生产代码只 import Go 标准库，
// 不依赖仓库内其他包，也不依赖任何第三方包。
func TestProductionImportsOnlyStandardLibrary(t *testing.T) {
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
			// 标准库的导入路径首段不含 "."，仓库内包与第三方包都含。
			if first, _, _ := strings.Cut(path, "/"); strings.Contains(first, ".") {
				t.Errorf("%s imports %q; the selector package may only import the standard library", name, path)
			}
		}
	}
	if imported == 0 {
		t.Fatal("no production imports found; the scan did not see the package sources")
	}
}

// TestDefaultSelectorExposesNeitherNodesNorClose 守住封装边界：没有 Nodes() 业务代码就无法绕过
// Select 读取整池节点，没有 Close() 就不会让人误以为选择器持有需要关闭的资源。
func TestDefaultSelectorExposesNeitherNodesNorClose(t *testing.T) {
	typ := reflect.TypeOf(&DefaultSelector{})
	for _, name := range []string{"Nodes", "Close"} {
		if _, ok := typ.MethodByName(name); ok {
			t.Errorf("*DefaultSelector must not expose %s()", name)
		}
	}
	for _, name := range []string{"Apply", "Select", "Report"} {
		if _, ok := typ.MethodByName(name); !ok {
			t.Errorf("*DefaultSelector is missing %s()", name)
		}
	}
}
