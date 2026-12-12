package client

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// TestSenderSymmetricFallbackKeepsDirect 判据（S1 阶段）：**发送侧 punch 判失败、
// 接收侧 punch 成功**时，双方必须落到同一条承载（直连），不得一条直连一条中继。
//
// 场景（2026-12-11 取证坐实的挂死现场）：
//
//	发送侧 punch 失败 ⇒ 走中继 ⇒ **不会拨入**；
//	接收侧 punch 成功 ⇒ 进直连 ⇒ 等对端拨入 ⇒ 必然等满预算。
//	⇒ 双方承载错配（一方中继、一方直连）⇒ 传输永远对不上 ⇒ 挂死。
//
// 本判据构造该场景：注入 punchOne，让**发送侧**在「真实打通」之后丢弃成功结果
// （模拟它判定失败），而接收侧照常成功并拨号。
// ⇒ 修复前：发送侧直接落中继，接收侧 dial 扑空 ⇒ 双方最终都退中继（**不是直连**）；
//
//	修复后：发送侧先 listen 兜底 ⇒ 接住接收侧拨入 ⇒ **直连成立**。
//
// 负对照：去掉发送侧兜底分支 ⇒ 本用例红（via 不含 quic-direct）。
func TestSenderSymmetricFallbackKeepsDirect(t *testing.T) {
	certA, fpA, err := sessionCert()
	if err != nil {
		t.Fatal(err)
	}
	certB, fpB, err := sessionCert()
	if err != nil {
		t.Fatal(err)
	}

	// ⚠️ 必须让**中继可达**（relayOK=true）：中继不可达时走的是「长打洞兜底」分支，
	// 该分支本来就让发送侧 listen ⇒ 本兜底不适用（也不是缺陷）。
	f := newFixture(t, true) // withRelay

	ca := mustRootfixClient(t, testOpts(f, "s1-send"))
	cb := mustRootfixClient(t, testOpts(f, "s1-recv"))

	sa4, sa6, _, _ := ca.punchSockets()
	sb4, sb6, _, _ := cb.punchSockets()
	if sa4 == nil || sb4 == nil {
		t.Fatal("套接字创建失败")
	}
	defer func() {
		_ = sa4.Close()
		_ = sb4.Close()
		if sa6 != nil {
			_ = sa6.Close()
		}
		if sb6 != nil {
			_ = sb6.Close()
		}
	}()

	// 注入：发送侧（对端 CertFP 为 fpB ⇒ 我是发送侧）的 punch 打通后**丢弃结果**，
	// 模拟它判定失败；探针照发 ⇒ 接收侧仍能打通并拨号。
	orig := punchOne
	t.Cleanup(func() { punchOne = orig })
	punchOne = func(sock *net.UDPConn, peer *candInfo, k [32]byte, budget time.Duration) (*net.UDPAddr, error) {
		addr, perr := orig(sock, peer, k, budget)
		if perr != nil {
			return nil, perr
		}
		if peer != nil && peer.CertFP == fpB {
			return nil, errors.New("注入:发送侧 punch 判定失败")
		}
		return addr, nil
	}

	session := make([]byte, 32)
	peerForA := &candInfo{UDPLAN: lanCandidates(sb4), UDPLAN6: lanCandidates6(sb6), CertFP: fpB}
	peerForB := &candInfo{UDPLAN: lanCandidates(sa4), UDPLAN6: lanCandidates6(sa6), CertFP: fpA}

	// 接收侧：punch 成功 ⇒ 按既有角色拨号发送侧。
	var recvErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		x, _, err := cb.establish(&xswap{}, sb4, sb6, "", session, certB, peerForB, false, nil, "")
		if err != nil {
			recvErr = err
			return
		}
		if x != nil && x.cleanup != nil {
			x.cleanup()
		}
	}()

	// 发送侧：punch 判定失败 ⇒ 应走**对称兜底 listen** 接住接收侧拨入。
	x, via, err := ca.establish(&xswap{}, sa4, sa6, "", session, certA, peerForA, true, nil, "")
	if err != nil {
		t.Fatalf("发送侧 establish 失败: %v", err)
	}
	if x != nil && x.cleanup != nil {
		defer x.cleanup()
	}

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("接收侧未在 15s 内结束")
	}
	if recvErr != nil {
		t.Fatalf("接收侧失败: %v", recvErr)
	}

	if !strings.Contains(via, "quic-direct") {
		t.Fatalf("发送侧未走对称兜底直连(via=%q)⇒ 双方承载错配(一方中继/一方直连)⇒ 挂死风险仍在", via)
	}
	t.Logf("发送侧经对称兜底建立直连: via=%s", via)
}
