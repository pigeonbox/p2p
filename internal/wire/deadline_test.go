package wire

import (
	"io"
	"net"
	"testing"
	"time"
)

// TestReadMsgWithDeadlineTimesOut 判据：有界读在对端不回应时**按预算返回**
// （不是永久阻塞）。
//
// 这条判据是 2026-12-11 p2p 间歇挂死止血的核心守卫：此前控制面等待是
// 纯 io.ReadFull ⇒ 对端走岔承载路径时永久阻塞（实测整包 -race 跑 7 次有
// 2 次挂死 4 分钟超时，栈见发送侧 listenFirst / 接收侧 recvAll）。
//
// 负对照：把实现换成裸 ReadMsg ⇒ 本用例红（永久阻塞 → 测试超时）。
func TestReadMsgWithDeadlineTimesOut(t *testing.T) {
	// 一对已连的 TCP：客户端发完握手后**故意不回应**，服务端读必然等不到帧。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = client.Close() }()
	server := <-accepted
	defer func() { _ = server.Close() }()

	key := [32]byte{1, 2, 3}
	c, err := New(server, key, true)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const budget = 200 * time.Millisecond
	start := time.Now()
	_, _, err = c.ReadMsgWithDeadline(budget)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("有界读在对端不回应时未返回错误（永久阻塞 ⇒ 挂死未被止血）")
	}
	// 必须**按预算**返回，而不是立刻失败（立刻失败 = 误伤正常链路）。
	if elapsed < budget/2 {
		t.Fatalf("有界读过早失败（%s < 预算的一半 %s）⇒ 会误杀正常控制面等待", elapsed, budget/2)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("有界读耗时 %s 远超预算 %s ⇒ 预算未生效", elapsed, budget)
	}
}

// TestReadMsgWithDeadlineZeroFallsBack 判据：d<=0 时退化为无界读
// （保持既有语义，不给调用方意外的行为变化）。
func TestReadMsgWithDeadlineZeroFallsBack(t *testing.T) {
	// 用一个不支持 deadline 的 rw（内存管道）：断言不崩且能正常读到帧。
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	key := [32]byte{9}
	sender, err := New(a, key, true)
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	receiver, err := New(b, key, false)
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}
	go func() {
		_ = sender.WriteMsg(MsgMeta, []byte("hello"))
	}()
	typ, body, err := receiver.ReadMsgWithDeadline(0)
	if err != nil {
		t.Fatalf("d=0 的退化读失败: %v", err)
	}
	if typ != MsgMeta {
		t.Fatalf("帧类型不对: %d", typ)
	}
	if string(body) != "hello" {
		t.Fatalf("帧负载不对: %q", body)
	}
}

// TestReadMsgWithDeadlineClearsDeadline 判据：有界读结束后**清除**读截止，
// 否则后续读（含数据面长读）会继承本次的截止而被误杀。
func TestReadMsgWithDeadlineClearsDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = client.Close() }()
	server := <-accepted
	defer func() { _ = server.Close() }()

	key := [32]byte{5}
	c, err := New(server, key, true)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, _, _ = c.ReadMsgWithDeadline(100 * time.Millisecond) // 故意超时

	// 截止应已被清除：此刻再读一个**慢速**帧（对端 300ms 后才发）不应失败。
	go func() {
		time.Sleep(300 * time.Millisecond)
		_, _ = client.Write([]byte{0, 0, 0, 1})
	}()
	if _, err := server.Read(make([]byte, 4)); err != nil {
		t.Fatalf("有界读后截止未清除（后续读被误杀）: %v", err)
	}
}

// 编译期防呆：io 仍被 wire.go 使用（io.ReadWriter/ReadFull）。
var _ io.Reader = (*net.TCPConn)(nil)
