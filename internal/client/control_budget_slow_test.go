package client

import (
	"net"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/wire"
)

// TestControlPlaneBudgetDoesNotKillSlowPeer 判据：**预算不得误杀慢速对端**。
//
// 为什么这条必须钉：控制面等待的最坏情形是 awaitFileAck —— 发送完整文件 chunk
// 之后才等回执，对端此刻要落盘 + 可能做全量 hash 校验（hash_after 模式）。
// 预算取得太紧 ⇒ 正常的大文件/慢盘传输被误判为失败（比挂死更隐蔽：表现为
// 「传输偶尔失败」且难以归因）。
//
// 做法：对端**延迟应答**，延迟时长刻意大于一个「过紧」的预算（300ms），
// 但远小于生产预算（ctrlWaitBudget = 180s）⇒ 必须**等到应答**而不是超时。
//
// 负对照：把实现换成裸 ReadMsg ⇒ 也能等到应答 ⇒ 本条不会因此变红（它是
// 「不误杀」守卫，不是「有界」守卫）；有界性由 control_budget_test.go 那条守。
func TestControlPlaneBudgetDoesNotKillSlowPeer(t *testing.T) {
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

	key := [32]byte{11}
	sender, err := wire.New(client, key, true)
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	receiver, err := wire.New(server, key, false)
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}

	// 对端延迟 800ms 才应答（模拟慢盘写完 + 校验后回执）。
	go func() {
		time.Sleep(800 * time.Millisecond)
		_ = sender.WriteMsg(wire.MsgFileAck, []byte("slow-ack"))
	}()

	// 预算 5s：远大于对端延迟 ⇒ 必须等到应答，不能超时。
	typ, body, err := receiver.ReadMsgWithDeadline(5 * time.Second)
	if err != nil {
		t.Fatalf("慢速对端被预算误杀（正常传输被判失败）: %v", err)
	}
	if typ != wire.MsgFileAck {
		t.Fatalf("帧类型不对: %d", typ)
	}
	if string(body) != "slow-ack" {
		t.Fatalf("帧负载不对: %q", body)
	}
}
