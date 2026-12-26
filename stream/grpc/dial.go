package grpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	stdgrpc "google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/AloneAtWar/oh-my-rpckit/stream"
)

// WaitReady 主动发起连接并等待就绪。timeout 非正时跳过等待。
func WaitReady(ctx context.Context, conn *stdgrpc.ClientConn, timeout time.Duration) error {
	if ctx == nil {
		return stream.ErrNilContext
	}
	if conn == nil {
		return errors.New("stream/grpc: nil client connection")
	}
	if timeout <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn.Connect()
	for {
		state := conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.Shutdown:
			return errors.New("stream/grpc: connection shut down")
		case connectivity.Idle:
			conn.Connect()
		}
		if !conn.WaitForStateChange(ctx, state) {
			return ctx.Err()
		}
	}
}

func (o *options) dial(ctx context.Context, endpoint string) (*stdgrpc.ClientConn, error) {
	target, creds, err := dialTarget(endpoint, o.creds)
	if err != nil {
		return nil, err
	}
	opts := []stdgrpc.DialOption{
		stdgrpc.WithTransportCredentials(creds),
		stdgrpc.WithKeepaliveParams(o.keepalive),
		stdgrpc.WithDefaultCallOptions(stdgrpc.MaxCallRecvMsgSize(o.maxRecvMessageSize)),
		stdgrpc.WithDisableServiceConfig(),
	}
	conn, err := stdgrpc.NewClient(target, append(opts, o.dialOptions...)...)
	if err != nil {
		return nil, fmt.Errorf("stream/grpc: create client for %s: %w", redactURL(endpoint), err)
	}
	if err := WaitReady(ctx, conn, o.connectTimeout); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("stream/grpc: connect %s: %w", redactURL(endpoint), err)
	}
	return conn, nil
}

func dialTarget(endpoint string, creds credentials.TransportCredentials) (string, credentials.TransportCredentials, error) {
	// 拨号时彻底移除 userinfo，展示用的占位符绝不能进入解析器。
	target := replaceUserinfo(endpoint, "")
	parsed, err := parseTarget(target)
	if err != nil {
		// url.Error 的字符串含原始 URL，不能直接包装。
		return "", nil, fmt.Errorf("stream/grpc: invalid endpoint %q", redactURL(endpoint))
	}
	switch parsed.Scheme {
	case "grpc", "grpcs":
		if parsed.Hostname() == "" {
			return "", nil, fmt.Errorf("stream/grpc: endpoint %q has no host", redactURL(endpoint))
		}
		target = "passthrough:///" + parsed.Host
		if creds == nil && parsed.Scheme == "grpc" {
			creds = insecure.NewCredentials()
		}
	case "passthrough", "dns":
		if strings.Trim(parsed.Path, "/") == "" {
			return "", nil, fmt.Errorf("stream/grpc: empty %s target", parsed.Scheme)
		}
	}
	if creds == nil {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	return target, creds, nil
}

func directScheme(endpoint string) string {
	parsed, err := parseTarget(replaceUserinfo(endpoint, ""))
	if err != nil {
		return ""
	}
	return parsed.Scheme
}

func parseTarget(endpoint string) (*url.URL, error) {
	if endpoint == "" {
		return nil, ErrEmptyEndpoint
	}
	if !strings.Contains(endpoint, "://") {
		if _, _, err := net.SplitHostPort(endpoint); err == nil {
			return &url.URL{Host: endpoint}, nil
		}
	}
	return url.Parse(endpoint)
}

// RedactEndpoint 替换地址中的用户信息，适用于错误和日志展示。查询参数不会被改写。
func RedactEndpoint(raw string) string { return redactURL(raw) }

func redactURL(raw string) string {
	return replaceUserinfo(raw, "redacted@")
}

// replaceUserinfo 同时处理普通 URL、无协议地址和 dns:/// 等将目标置于路径的解析器。
// 不依赖 url.Parse 成功，避免格式错误的地址在错误消息中泄漏凭据。
func replaceUserinfo(raw, replacement string) string {
	rest := raw
	if _, after, ok := strings.Cut(raw, "://"); ok {
		rest = after
	}
	rest = strings.TrimLeft(rest, "/")
	authority := rest
	if end := strings.IndexAny(rest, "/?#"); end >= 0 {
		authority = rest[:end]
	}
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		return raw[:len(raw)-len(rest)] + replacement + rest[at+1:]
	}
	return raw
}
