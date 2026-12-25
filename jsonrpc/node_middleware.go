package jsonrpc

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/selector"
)

// NodeHandler 是 NodeMiddleware 包裹的节点级处理器：收到选点之后构造好的 NodeRequest，
// 返回应答或错误。
type NodeHandler func(ctx context.Context, req *NodeRequest) (*NodeResponse, error)

// NodeMiddleware 在 Select 之后、NodeTransport.Send 之前加工每一次节点尝试，例如按节点追加鉴权头、
// 改写路径、给单次尝试加超时。它可以原地修改 req.URL 与 req.Header；next 返回之后 req 可能仍在
// 被传输层使用，不要异步改动它。多次 WithNodeMiddlewares 按传入顺序由外到内嵌套。
type NodeMiddleware func(NodeHandler) NodeHandler

// AttemptTimeout 给每次节点尝试加上超时 d：超过 d 或上层 ctx 结束时请求被取消，返回包装
// context.DeadlineExceeded 或 context.Canceled 的错误。d 不为正数时不做任何事。
func AttemptTimeout(d time.Duration) NodeMiddleware {
	return func(next NodeHandler) NodeHandler {
		return func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
			if d <= 0 {
				return next(ctx, req)
			}
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next(ctx, req)
		}
	}
}

// NodeHeadersFunc 按节点为每次尝试设置请求头：fn 以 Node.ID() 区分节点并返回该节点的头，
// 同键覆盖已有的值。鉴权凭据应由 fn 按节点 ID 从调用方自己的配置里查出来，Node.Metadata 里
// 按约定不能存放 API Key、Token 等敏感信息。fn 为 nil 时不做任何事。
func NodeHeadersFunc(fn func(selector.Node) http.Header) NodeMiddleware {
	return func(next NodeHandler) NodeHandler {
		return func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
			if fn != nil {
				mergeHeader(req.Header, fn(req.Node))
			}
			return next(ctx, req)
		}
	}
}

// PathRewrite 把 path 作为后缀追加到每次尝试的拨号地址上（如 Tron 的 /jsonrpc），查询串与片段
// 保持不变。它是幂等的：地址已经以该后缀结尾时不再追加。path 为空时不做任何事。
func PathRewrite(path string) NodeMiddleware {
	return NodePathFunc(func(selector.Node) string { return path })
}

// NodePathFunc 按节点计算要追加到拨号地址上的路径后缀，规则同 PathRewrite；fn 返回空串的节点
// 不改写地址。fn 为 nil 时不做任何事。
func NodePathFunc(fn func(selector.Node) string) NodeMiddleware {
	return func(next NodeHandler) NodeHandler {
		return func(ctx context.Context, req *NodeRequest) (*NodeResponse, error) {
			if fn != nil {
				if path := fn(req.Node); path != "" {
					rewritten, err := appendPath(req.URL, path)
					if err != nil {
						return nil, err
					}
					req.URL = rewritten
				}
			}
			return next(ctx, req)
		}
	}
}

// chainNodeMiddleware 把中间件按传入顺序由外到内套在 final 外面。
func chainNodeMiddleware(middlewares []NodeMiddleware, final NodeHandler) NodeHandler {
	handler := final
	for i := len(middlewares) - 1; i >= 0; i-- {
		if middlewares[i] != nil {
			handler = middlewares[i](handler)
		}
	}
	return handler
}

// cloneHeader 返回 header 的拷贝；header 为 nil 时返回可写的空 Header。
func cloneHeader(header http.Header) http.Header {
	cloned := make(http.Header, len(header))
	mergeHeader(cloned, header)
	return cloned
}

// mergeHeader 把 extra 的每个键值设置到 header 上：键规约为规范形式，同键覆盖，值被拷贝。
func mergeHeader(header, extra http.Header) {
	for key, values := range extra {
		header[http.CanonicalHeaderKey(key)] = append([]string(nil), values...)
	}
}

// appendPath 把 path 作为后缀追加到 rawURL 的路径末尾，保留查询串与片段；已经以该后缀结尾时
// 原样返回。错误文本里只出现脱敏后的地址。
func appendPath(rawURL, path string) (string, error) {
	parsed, err := parseNodeURL(rawURL)
	if err != nil {
		return "", err
	}
	want := "/" + strings.Trim(path, "/")
	if want == "/" {
		return rawURL, nil
	}
	current := "/" + strings.Trim(parsed.Path, "/")
	if !strings.HasSuffix(current, want) {
		parsed.Path = strings.TrimRight(parsed.Path, "/") + want
	}
	return parsed.String(), nil
}
