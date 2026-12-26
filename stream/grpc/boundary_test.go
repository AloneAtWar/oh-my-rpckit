package grpc

import (
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strings"
	"testing"
)

// TestProductionImportsStayWithinBoundary 验证 stream/grpc 生产代码仅依赖 Go 标准库、顶层 selector、
// 顶层 stream、go-kratos/kratos/v3 与 google.golang.org/grpc，与 .golangci.yml 的 depguard 规则
// foundation-stream-grpc 一致。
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
				t.Errorf("%s imports %q; stream/grpc may only import the standard library, selector, stream, kratos/v3 and google.golang.org/grpc", name, path)
			}
		}
	}
	if imported == 0 {
		t.Fatal("no production imports found; the scan did not see the package sources")
	}
}

// allowedImport 报告 import 路径是否在允许的依赖范围内：标准库首段不含 "."，其余仅允许白名单内的包。
func allowedImport(path string) bool {
	if path == "github.com/AloneAtWar/oh-my-rpckit/selector" ||
		path == "github.com/AloneAtWar/oh-my-rpckit/stream" ||
		path == "google.golang.org/grpc" ||
		strings.HasPrefix(path, "google.golang.org/grpc/") ||
		strings.HasPrefix(path, "github.com/go-kratos/kratos/v3/") {
		return true
	}
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}

// TestOpenerExposesNoClose 确认建流器具体类型本身不持有需要关闭的资源。
func TestOpenerExposesNoClose(t *testing.T) {
	o, err := NewOpener("", protocol("Subscribe", nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reflect.TypeOf(o).MethodByName("Close"); ok {
		t.Errorf("%T must not expose Close", o)
	}
}
