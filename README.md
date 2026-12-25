# oh-my-rpckit

`oh-my-rpckit` 是一个面向异构上游节点的 Go 节点选择与无损 JSON-RPC 客户端底座，服务于扫链器、RPC Proxy 及多节点客户端场景。

## 目录结构

```text
selector/             零依赖节点选择底座：异构节点池契约、软 Pin、并发安全 Peer 与 Outcome 反馈
  balancer/           有状态打分均衡器、水位门禁、分层均衡与门禁组合
  kratos/             Kratos 适配层：实例展开、Balancer 适配与纯 ctx 驱动的 WatchDiscovery 自愈监听
  middleware/         跨节点 Failover 与 Hedge 中间件
jsonrpc/              无损 HTTP JSON-RPC 1.0/2.0 客户端：错误分类链、ResultInspector 与 PinSession
  batcher/            默认关闭的可选每节点微批攒包器（零常驻协程）
```

## 文档

- [节点选择底座 `selector`](docs/selector.md)
- [JSON-RPC 客户端底座 `jsonrpc`](docs/jsonrpc.md)

## 安装与验证

需要 Go 1.26.12 或更高版本：

```bash
go get github.com/AloneAtWar/oh-my-rpckit@v0.1.0
```

本地验证：

```bash
go test -count=1 ./...
go test -race -count=1 ./...
```

## 开源协议

本项目使用 [Apache License 2.0](LICENSE) 开源。
