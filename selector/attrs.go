package selector

// attrKeyID 是 AttrKey 的指针身份。它必须保持非零大小：Go 让所有零大小对象共享 runtime.zerobase
// 这一个地址，若用空结构体作键，不同键的指针会相等而互相碰撞；带上 name 后每次 &attrKeyID{}
// 都得到唯一地址。
type attrKeyID struct {
	name string
}

// AttrKey 是编译期类型安全的属性键。相同 name 的不同 AttrKey 互不相等，跨包不会冲突。
// 零值 AttrKey 无效：Name 返回空串，Value 产生的 Attr 会被 Merge 丢弃。
//
// AttrKey 须定义为包级变量，如 var KeyArchive = selector.NewAttrKey[bool]("evm.archive")，
// 不要在函数内动态创建。
type AttrKey[T any] struct {
	id *attrKeyID
}

// NewAttrKey 创建一个名为 name 的属性键。name 只用于调试可读性，不参与相等判断。
func NewAttrKey[T any](name string) AttrKey[T] {
	return AttrKey[T]{id: &attrKeyID{name: name}}
}

// Name 返回属性键的名字；零值键返回空串。
func (k AttrKey[T]) Name() string {
	if k.id == nil {
		return ""
	}
	return k.id.name
}

// Value 把 v 绑定到键上，形成一个属性对。
func (k AttrKey[T]) Value(v T) Attr {
	return Attr{key: k.id, val: v}
}

// Attr 是一个已绑定键值对的属性，只能由 AttrKey.Value 产生。
type Attr struct {
	key *attrKeyID
	val any
}

// Attrs 是不可变的属性集合，同时用于 PickRequest.Attrs 与 DoneInfo.Attrs。
//
// 零值即空集合，不含任何分配。单次请求通常只有 0 到 5 个属性，因此用小切片线性扫描代替 map。
// 所有修改都返回新集合（写时复制），绝不改动原集合，并发 Hedge 分支共享父 context 时读属性
// 没有数据竞争。
type Attrs struct {
	entries []Attr
}

// NewAttrs 用 pairs 构造属性集合，语义同 Attrs.Merge。
func NewAttrs(pairs ...Attr) Attrs {
	var empty Attrs
	return empty.Merge(pairs...)
}

// Merge 返回追加了 pairs 的新集合，a 本身不变。同键后写覆盖先写，结果不含重复键，原有顺序保留；
// key 为 nil 的无效 Attr 被跳过。pairs 为空或全部无效时直接返回 a，不产生分配。
func (a Attrs) Merge(pairs ...Attr) Attrs {
	if len(pairs) == 0 {
		return a
	}
	// 直到遇见第一个有效属性才拷贝，全是无效属性时保持零值。
	var entries []Attr
	for _, pair := range pairs {
		if pair.key == nil {
			continue
		}
		if entries == nil {
			entries = make([]Attr, len(a.entries), len(a.entries)+len(pairs))
			copy(entries, a.entries)
		}
		if !replaceAttr(entries, pair) {
			entries = append(entries, pair)
		}
	}
	if entries == nil {
		return a
	}
	return Attrs{entries: entries}
}

// Len 返回属性条目数。
func (a Attrs) Len() int {
	return len(a.entries)
}

// GetAttr 取出 attrs 中键为 key 的值。key 为零值或键不存在时返回零值与 false。
// T 为接口等可空类型且存入的正是 nil 时返回 (nil, true)，与「键不存在」区分开。
func GetAttr[T any](attrs Attrs, key AttrKey[T]) (T, bool) {
	var zero T
	if key.id == nil {
		return zero, false
	}
	for _, entry := range attrs.entries {
		if entry.key != key.id {
			continue
		}
		if entry.val == nil {
			return zero, true
		}
		value, ok := entry.val.(T)
		return value, ok
	}
	return zero, false
}

// replaceAttr 用 pair 覆盖 entries 中同键的旧值；没有同键时返回 false。
func replaceAttr(entries []Attr, pair Attr) bool {
	for i := range entries {
		if entries[i].key == pair.key {
			entries[i].val = pair.val
			return true
		}
	}
	return false
}
