package client

import (
	"net"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/wire"
)

// TestControlPlaneWaitHasBoundedBudget 判据：**从调用方视角**验证控制面等待有界——
// 对端不回应时返回明确错误（而非永久阻塞）。
//
// 与 wire 层的判据分工：wire 层三条验的是「机制」（按预算返回 / d<=0 退化 /
// 读后清截止）；这条验的是**传输层调用方真正能观察到的那份值**——它用的正是
// 控制面读点所依赖的那个入口。
//
// 负对照：把 wire.ReadMsgWithDeadline 换成裸 ReadMsg ⇒ 本用例挂死（测试超时）。
func TestControlPlaneWaitHasBoundedBudget(t *testing.T) {
	// 用 TCP：net.Pipe 不支持 SetReadDeadline ⇒ 会退化为无界读，测不出预算。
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

	key := [32]byte{7}
	c, err := wire.New(server, key, true)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const budget = 300 * time.Millisecond
	start := time.Now()
	_, _, err = c.ReadMsgWithDeadline(budget)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("控制面等待未返回错误（永久阻塞）")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("控制面等待耗时 %s 远超预算 %s ⇒ 预算未生效", elapsed, budget)
	}
	t.Logf("控制面等待在 %s 内以明确错误返回: %v", elapsed, err)
}
