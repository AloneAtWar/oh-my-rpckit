package selector

import (
	"context"
	"sync/atomic"
)

// peerHolder 是 Peer 原子持有的节点容器。换成另一种具体 Node 实现时替换整个容器，
// 不会像 atomic.Value 那样因为前后具体类型不同而 panic。
type peerHolder struct {
	node Node
}

// peerKey 是 context 中存放 *Peer 的键类型。
type peerKey struct{}

// Peer 保存当前调用分支命中的节点，供外层中间件经 FromPeerContext 读取。
//
// DefaultSelector 在选点成功后调用 SetNode。读写都通过原子指针完成，零值可直接使用，
// Hedge 的并发分支同时读写同一个 *Peer 也没有数据竞争。Peer 含有原子指针，必须以指针使用，不得复制。
type Peer struct {
	holder atomic.Pointer[peerHolder]
}

// Node 返回当前命中的节点；p 为 nil 或尚未设置时返回 nil。
func (p *Peer) Node() Node {
	if p == nil {
		return nil
	}
	holder := p.holder.Load()
	if holder == nil {
		return nil
	}
	return holder.node
}

// SetNode 原子地把当前节点替换为 n；n 为 nil 时清空。p 为 nil 时不做任何事。
func (p *Peer) SetNode(n Node) {
	if p == nil {
		return
	}
	if n == nil {
		p.holder.Store(nil)
		return
	}
	p.holder.Store(&peerHolder{node: n})
}

// NewPeerContext 返回携带 p 的 context，供 DefaultSelector 写入命中节点。ctx 为 nil 时回退到
// context.Background()；p 为 nil 时仍然存入，FromPeerContext 对它返回 false。
func NewPeerContext(ctx context.Context, p *Peer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, peerKey{}, p)
}

// FromPeerContext 返回 ctx 携带的 Peer；ctx 为 nil、未携带或携带的是 nil 时返回 nil 与 false。
func FromPeerContext(ctx context.Context) (*Peer, bool) {
	if ctx == nil {
		return nil, false
	}
	p, _ := ctx.Value(peerKey{}).(*Peer)
	return p, p != nil
}
