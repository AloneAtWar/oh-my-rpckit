package batcher

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// countingTransport 统计 RoundTrip 的次数（即发出的 HTTP 请求数），请求交给 next。
type countingTransport struct {
	next http.RoundTripper
	hits *atomic.Int64
}

// RoundTrip 计数后把请求交给 next。
func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.hits.Add(1)
	return c.next.RoundTrip(r)
}

// benchServer 是压测用的模拟节点与它的客户端：每个 HTTP 请求固定延迟 rtt 才应答，批次内的请求照常
// 逐条回显。客户端共用一个连接池足够大的 *http.Client，避免连接复用策略干扰对比。
type benchServer struct {
	client *jsonrpc.HTTPClient
	hits   *atomic.Int64
}

// newBenchServer 启动模拟节点并构造直连它的客户端；batched 为 true 时再挂上微批攒包器。
func newBenchServer(b *testing.B, rtt time.Duration, batched bool, batchOpts ...Option) *benchServer {
	b.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(rtt)
		calls := readWire(r)
		if calls == nil {
			http.Error(w, "malformed request", http.StatusBadRequest)
			return
		}
		writeResponse(w, http.StatusOK, echoElements(calls, false))
	}))
	b.Cleanup(server.Close)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns, transport.MaxIdleConnsPerHost = 256, 256
	serverHits := &atomic.Int64{}
	opts := []jsonrpc.Option{jsonrpc.WithHTTPClient(&http.Client{
		Transport: &countingTransport{next: transport, hits: serverHits},
	})}
	if batched {
		opts = append(opts, WithMicroBatcher(batchOpts...))
	}
	client, err := jsonrpc.NewClient(server.URL, opts...)
	if err != nil {
		b.Fatalf("NewClient: %v", err)
	}
	return &benchServer{client: client, hits: serverHits}
}

// call 发出一次请求，失败时终止基准。
func (s *benchServer) call(b *testing.B) {
	if _, err := s.client.CallRaw(context.Background(), "eth_blockNumber", nil); err != nil {
		b.Fatalf("CallRaw: %v", err)
	}
}

// report 回报每个操作发出的 HTTP 请求数。
func (s *benchServer) report(b *testing.B) {
	b.ReportMetric(float64(s.hits.Load())/float64(b.N), "http_reqs/op")
}

// runLoad 让 workers 个调用方不停地发请求，直到累计完成 b.N 次；除 HTTP 请求数外还回报吞吐。
func (s *benchServer) runLoad(b *testing.B, workers int) {
	var done atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for done.Add(1) <= int64(b.N) {
				s.call(b)
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	s.report(b)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
}

func BenchmarkDirectVsMicroBatcher(b *testing.B) {
	// 模拟节点的往返时延：每个 HTTP 请求固定睡 5ms，与批次大小无关。
	const rtt = 5 * time.Millisecond
	variants := []struct {
		name  string
		batch bool
	}{
		{"direct", false},
		{"micro_batcher", true},
	}
	for _, workers := range []int{32, 64} {
		for _, variant := range variants {
			b.Run(fmt.Sprintf("%s/concurrency=%d", variant.name, workers), func(b *testing.B) {
				// 条数上限取并发数：一个批次正好装得下所有同时在途的请求。
				server := newBenchServer(b, rtt, variant.batch, WithMaxSize(workers), WithMaxWait(3*time.Millisecond))
				server.runLoad(b, workers)
			})
		}
	}
}

func BenchmarkLowTrafficLatency(b *testing.B) {
	// 模拟节点的往返时延 2ms；低流量下同一时刻只有一个请求在途，攒包器每次都等到定时器刷出。
	const rtt = 2 * time.Millisecond
	variants := []struct {
		name  string
		batch bool
		wait  time.Duration
	}{
		{"direct", false, 0},
		{"micro_batcher/wait=1ms", true, time.Millisecond},
		{"micro_batcher/wait=3ms", true, DefaultMaxWait},
	}
	for _, variant := range variants {
		b.Run(variant.name, func(b *testing.B) {
			server := newBenchServer(b, rtt, variant.batch, WithMaxWait(variant.wait))
			for b.Loop() {
				server.call(b)
			}
			server.report(b)
		})
	}
}
