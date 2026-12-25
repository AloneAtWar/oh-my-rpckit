package selector

import (
	"errors"
	"slices"
	"sync"
	"testing"
)

// 只在属性测试里用到的键，覆盖各种可空类型。
var (
	keyAny  = NewAttrKey[any]("test.any")
	keyErr  = NewAttrKey[error]("test.error")
	keyNode = NewAttrKey[Node]("test.node")
	keyPtr  = NewAttrKey[*int]("test.ptr")
)

func TestAttrKeysWithSameNameDoNotCollide(t *testing.T) {
	first := NewAttrKey[int]("same-name")
	second := NewAttrKey[int]("same-name")
	third := NewAttrKey[string]("same-name")
	if first == second {
		t.Fatal("two AttrKeys with the same name compare equal; distinct keys would collide")
	}
	if first.Name() != "same-name" || third.Name() != "same-name" {
		t.Fatalf("Name() = %q / %q, want %q", first.Name(), third.Name(), "same-name")
	}
	var zero AttrKey[int]
	if got := zero.Name(); got != "" {
		t.Fatalf("zero AttrKey.Name() = %q, want an empty name", got)
	}

	// 用另一个同名键取不到值，也覆盖不到它。
	attrs := NewAttrs(first.Value(1), second.Value(7))
	assertAttr(t, attrs, first, 1)
	assertAttr(t, attrs, second, 7)
	if got := attrs.Len(); got != 2 {
		t.Fatalf("Len() = %d, want 2: same-named keys must be stored separately", got)
	}
	assertAttrMissing(t, attrs, third)
}

func TestAttrsLastWriteWinsWithoutDuplicateKeys(t *testing.T) {
	attrs := NewAttrs(keyRank.Value(1), keyArchive.Value(true), keyRank.Value(2), keyRank.Value(3))
	if got := attrs.Len(); got != 2 {
		t.Fatalf("Len() = %d, want 2 (repeated keys collapse)", got)
	}
	assertAttr(t, attrs, keyRank, 3)
	assertAttr(t, attrs, keyArchive, true)
	for i, entry := range attrs.entries {
		for _, other := range attrs.entries[i+1:] {
			if entry.key == other.key {
				t.Fatalf("entries hold a duplicate key %q", entry.key.name)
			}
		}
	}

	// 通过 Merge 追加同键同样是后写覆盖，不增长。
	merged := attrs.Merge(keyRank.Value(4))
	assertAttr(t, merged, keyRank, 4)
	if got := merged.Len(); got != 2 {
		t.Fatalf("Len() after merging an existing key = %d, want 2", got)
	}
}

func TestAttrsMergeIsCopyOnWrite(t *testing.T) {
	parent := NewAttrs(keyRank.Value(1), keyLabel.Value("parent"))
	child := parent.Merge(keyRank.Value(2), keyArchive.Value(true))
	sibling := parent.Merge(keyLabel.Value("sibling"))

	// 父集合不受子集合影响。
	if got := parent.Len(); got != 2 {
		t.Fatalf("parent.Len() = %d, want 2", got)
	}
	assertAttr(t, parent, keyRank, 1)
	assertAttr(t, parent, keyLabel, "parent")
	assertAttrMissing(t, parent, keyArchive)

	// 子集合覆盖同键、追加新键，并保留原有顺序。
	assertAttr(t, child, keyRank, 2)
	assertAttr(t, child, keyLabel, "parent")
	assertAttr(t, child, keyArchive, true)
	wantOrder := []string{"test.rank", "test.label", "test.archive"}
	if got := attrNames(child); !slices.Equal(got, wantOrder) {
		t.Fatalf("child keys = %v, want %v", got, wantOrder)
	}

	// 从同一个父集合派生的兄弟集合互不影响。
	assertAttr(t, sibling, keyRank, 1)
	assertAttr(t, sibling, keyLabel, "sibling")
	assertAttrMissing(t, sibling, keyArchive)

	// 父集合的底层数组没有被任何一次 Merge 改写。
	if len(parent.entries) != 2 || parent.entries[0].val != 1 || parent.entries[1].val != "parent" {
		t.Fatalf("parent entries were mutated: %v", parent.entries)
	}
}

func TestAttrsZeroValuesStayUnallocated(t *testing.T) {
	var empty Attrs
	if got := empty.Len(); got != 0 {
		t.Fatalf("zero Attrs.Len() = %d, want 0", got)
	}
	if got, ok := GetAttr(empty, keyRank); ok || got != 0 {
		t.Fatalf("GetAttr(zero Attrs) = (%v, %t), want (0, false)", got, ok)
	}

	// 零值键取不到任何值。
	var zeroKey AttrKey[int]
	assertAttrMissing(t, empty, zeroKey)
	assertAttrMissing(t, NewAttrs(keyRank.Value(1)), zeroKey)

	// 没有 pairs 或 pairs 全部无效时返回零值，不产生分配。
	invalid := []Attrs{
		empty.Merge(),
		empty.Merge(Attr{}),
		empty.Merge(Attr{}, Attr{val: 1}, Attr{}),
		empty.Merge(zeroKey.Value(1)),
		NewAttrs(),
		NewAttrs(Attr{}),
	}
	for i, attrs := range invalid {
		if attrs.Len() != 0 || attrs.entries != nil {
			t.Fatalf("case %d: entries = %v, want the zero value", i, attrs.entries)
		}
	}
	allocs := testing.AllocsPerRun(200, func() {
		_ = Attrs{}.Merge(Attr{}, Attr{val: 1}, Attr{})
		_ = Attrs{}.Merge()
	})
	if allocs != 0 {
		t.Fatalf("merging only invalid pairs allocated %v objects per run, want 0", allocs)
	}
}

func TestGetAttrDistinguishesNilValueFromMissingKey(t *testing.T) {
	attrs := NewAttrs(keyAny.Value(nil), keyErr.Value(nil), keyNode.Value(nil), keyPtr.Value(nil))

	// 可空类型显式存入 nil：返回 (nil, true)，与「键不存在」的 false 区分开。
	for name, check := range map[string]func() bool{
		"any":   func() bool { got, ok := GetAttr(attrs, keyAny); return ok && got == nil },
		"error": func() bool { got, ok := GetAttr(attrs, keyErr); return ok && got == nil },
		"Node":  func() bool { got, ok := GetAttr(attrs, keyNode); return ok && got == nil },
		"*int":  func() bool { got, ok := GetAttr(attrs, keyPtr); return ok && got == nil },
	} {
		if !check() {
			t.Errorf("GetAttr for a nil %s value did not return (nil, true)", name)
		}
	}

	// 非空值正常取回。
	wantErr := errors.New("boom")
	full := NewAttrs(keyErr.Value(wantErr), keyAny.Value(42), keyPtr.Value(new(int)))
	if got, ok := GetAttr(full, keyErr); !ok || !errors.Is(got, wantErr) {
		t.Errorf("GetAttr(error) = (%v, %t), want the stored error", got, ok)
	}
	assertAttr(t, full, keyAny, 42)
	if got, ok := GetAttr(full, keyPtr); !ok || got == nil {
		t.Errorf("GetAttr(*int) = (%v, %t), want a non-nil pointer", got, ok)
	}
	assertAttrMissing(t, full, AttrKey[error]{})
}

func TestAttrsSharedByConcurrentHedgeBranches(t *testing.T) {
	parent := NewAttrs(keyLabel.Value("shared"), keyRank.Value(0))
	var wg sync.WaitGroup
	for branch := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 500 {
				// 每个分支基于同一个父集合派生自己的属性，并持续回读父集合。
				rank := branch*1000 + i
				own := parent.Merge(keyRank.Value(rank), keyArchive.Value(true))
				if got, ok := GetAttr(own, keyRank); !ok || got != rank {
					t.Errorf("branch %d read rank (%v, %t) from its own attrs, want %d", branch, got, ok, rank)
				}
				if label, ok := GetAttr(parent, keyLabel); !ok || label != "shared" {
					t.Errorf("branch %d read label (%q, %t) from the parent, want (%q, true)", branch, label, ok, "shared")
				}
				if got := parent.Len(); got != 2 {
					t.Errorf("parent grew to %d entries, want 2", got)
				}
			}
		}()
	}
	wg.Wait()
	assertAttr(t, parent, keyLabel, "shared")
	assertAttr(t, parent, keyRank, 0)
	assertAttrMissing(t, parent, keyArchive)
}

// attrNames 按存储顺序返回属性键名。
func attrNames(attrs Attrs) []string {
	names := make([]string, 0, attrs.Len())
	for _, entry := range attrs.entries {
		names = append(names, entry.key.name)
	}
	return names
}
