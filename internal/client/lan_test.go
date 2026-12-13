package client

import (
	"net"
	"path/filepath"
	"testing"
	"time"
)

// newLANTestClient 构造带独立身份密钥的客户端（Registry 指死址——LAN 单测
// 不触网；与 client_test 的 TempDir 密钥口径一致）。
func newLANTestClient(t *testing.T) *Client {
	t.Helper()
	c, err := New(Options{
		Registry:    "http://127.0.0.1:1",
		NodeKeyPath: filepath.Join(t.TempDir(), "node.key"),
		BeaconPort:  0, // 单测不经 beacon 端口（握手/帧层直测）
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// TestLANConnFrameRoundtrip lanConn 帧层：长度前缀 JSON 往返 + 超限拒 +
// 帧长0 拒（net.Pipe 自带截止支持）。
func TestLANConnFrameRoundtrip(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close(); _ = b.Close() }()
	ca, cb := &lanConn{c: a}, &lanConn{c: b}

	type frame struct {
		Type    string `json:"type"`
		Payload []byte `json:"payload"`
	}
	done := make(chan error, 1)
	go func() {
		var got frame
		done <- cb.ReadJSON(&got)
		if got.Type != "data" || string(got.Payload) != "hello-lan" {
			done <- errPeerLeft // 置换为失败信号（值不重要）
		}
	}()
	if err := ca.WriteJSON(frame{Type: "data", Payload: []byte("hello-lan")}); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("ReadJSON: %v", err)
	}

	// 帧长 0 / 超限：手写坏头
	for _, bad := range [][]byte{{0, 0, 0, 0}, {0xff, 0xff, 0xff, 0xff}} {
		go func() { _, _ = a.Write(bad) }()
		var v any
		if err := cb.ReadJSON(&v); err == nil {
			t.Fatalf("坏帧长 %v 应拒", bad)
		}
	}
}

// TestVerifyLANHello 验签三拒：坏签名、错码（hash 绑定——对端不能换
// code_hash 骗签）、过期时间窗；正例过。
func TestVerifyLANHello(t *testing.T) {
	c := newLANTestClient(t)
	code := "ABCD-1234-WXYZ"

	h := c.buildLANHello(code)
	if _, err := verifyLANHello(h, code); err != nil {
		t.Fatalf("正例应过: %v", err)
	}

	bad := h
	bad.Sig = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	if _, err := verifyLANHello(bad, code); err == nil {
		t.Fatal("坏签名应拒")
	}

	// code 绑定：同一 hello 拿另一个 code 验必须失败（防换 hash 骗签）
	if _, err := verifyLANHello(h, "ABCD-1234-WXYZW"); err == nil {
		t.Fatal("换 code 验签应拒（CodeHash 绑定失效）")
	}

	stale := c.buildLANHello(code)
	stale.TS = time.Now().Add(-time.Hour).Unix()
	if _, err := verifyLANHello(stale, code); err == nil {
		t.Fatal("过期时间窗应拒")
	}
}

// TestLANHandshake 临时 TCP 上的双向 hello：两端互得对端 node_id
// （发起方先写、接收方先读的角色分工各一次）。
func TestLANHandshake(t *testing.T) {
	ca, cb := newLANTestClient(t), newLANTestClient(t)
	code := "ABCD-1234-WXYZ"

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	type out struct {
		ch  *channel
		err error
	}
	srvCh := make(chan out, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			srvCh <- out{nil, err}
			return
		}
		ch, _, err := ca.lanHandshake(conn, code, true)
		srvCh <- out{ch, err}
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cli, _, err := cb.lanHandshake(conn, code, false)
	if err != nil {
		t.Fatalf("发起方握手: %v", err)
	}
	defer cli.close()

	srv := <-srvCh
	if srv.err != nil {
		t.Fatalf("接收方握手: %v", srv.err)
	}
	defer srv.ch.close()

	if cli.peerID != ca.id.id {
		t.Fatalf("发起方应得接收方 node_id: %s", cli.peerID)
	}
	if srv.ch.peerID != cb.id.id {
		t.Fatalf("接收方应得发起方 node_id: %s", srv.ch.peerID)
	}
}
