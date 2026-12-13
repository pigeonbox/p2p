package client

import (
	"fmt"
	"net"

	"path/filepath"
	"testing"
	"time"
)

// TestSendReceiveWithoutRegistry **断 registry 冒烟**（p2p#88 验收主项）：
// 两侧 Registry 均指死址，同网段（本机回环）经 beacon+LAN 信道完成
// send/recv 全流程（公告失败兜底 → beacon 盲值匹配 → 临时 TCP 信道 →
// hello 验签 → 协商/PAKE → 候选 → QUIC 直连 → 文件送达）。
// 负对照形态（单死池/错口令）由 lan 单测与既有 PAKE 测试覆盖。
func TestSendReceiveWithoutRegistry(t *testing.T) {
	// 本测试空闲 beacon 端口（避免与其他用例/环境冲突）：
	// 绑一个取端口即关，竞窗极小；监听侧若撞端口会 bind 失败显式报错。
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	beaconPort := pc.LocalAddr().(*net.UDPAddr).Port
	_ = pc.Close()

	deadReg := "http://127.0.0.1:1" // 死注册中心（连接拒绝）
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	sendDir := t.TempDir()
	recvDir := t.TempDir()
	src := randomFile(t, sendDir, "lan-e2e.bin", 256<<10)

	opts := func(tag string) Options {
		return Options{
			Registry:    deadReg,
			NodeKeyPath: filepath.Join(t.TempDir(), fmt.Sprintf("%s.key", tag)),
			BeaconPort:  beaconPort,
			Quiet:       !testLogEnabled(),
		}
	}

	errCh := make(chan error, 1)
	go func() {
		c, err := New(opts("send"))
		if err != nil {
			errCh <- err
			return
		}
		_, err = c.Send([]string{src}, code)
		errCh <- err
	}()

	recv, err := New(opts("recv"))
	if err != nil {
		t.Fatal(err)
	}
	outFiles, err := recv.Receive(code, recvDir)
	if err != nil {
		select {
		case e := <-errCh:
			t.Fatalf("接收: %v（发送侧: %v）", err, e)
		default:
			t.Fatalf("接收: %v（发送侧仍在跑，无错误上报）", err)
		}
	}
	if err := <-errCh; err != nil {
		t.Fatalf("发送: %v", err)
	}
	assertSameFile(t, src, outFiles[0])
}

// TestReceiveWrongCodeFailsFastOnLiveRegistry registry 可达但口令 miss ⇒
// 保持今日快速报错（beacon 兜底只在**不可达**时触发——「缺省零变化」分辨点）。
func TestReceiveWrongCodeFailsFastOnLiveRegistry(t *testing.T) {
	f := newFixture(t, true)
	wrong, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(testOpts(f, "recv"))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = c.Receive(wrong, t.TempDir())
	if err == nil {
		t.Fatal("错口令应失败")
	}
	if elapsed := time.Since(start); elapsed > 30*time.Second {
		t.Fatalf("registry 可达时错口令应快速报错，实耗 %s（误入 beacon 兜底？）", elapsed)
	}
}
