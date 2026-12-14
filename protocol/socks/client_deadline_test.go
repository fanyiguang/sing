package socks_test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"
)

// 代理接受连接后不回包时，握手必须在截止时间内返回。
func TestHandshakeDeadline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, conn) }()
		}
	}()
	client := socks.NewClient(N.SystemDialer, N.SystemDialer, M.ParseSocksaddr(listener.Addr().String()), socks.Version5, "u", "p", false, false)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("握手应当失败")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("握手没有在截止时间内返回")
	}
}
