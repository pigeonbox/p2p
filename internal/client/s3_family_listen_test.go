package client

import (
	"crypto/tls"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// ---- S3 族协商（方案 A：交换「对端拨哪一族」+ 发送侧定向监听）判据 ----
//
// 机制（见 docs/CARRIER-PATH-NEGOTIATION.md A.0）：发送侧 listenFirst 的
// 「先回先出 + 某族失败即放弃另一族」隐含假设「一族的失败 ⇒ 对端不会拨任何族」；
// **双族错位**下不成立（对端恰在拨另一族）⇒ 发送侧放弃了对端真正要拨的那族
// ⇒ 拨入扑空 ⇒ 承载错配 ⇒ 挂死。
//
// 修复：打洞后自述里带上「我要拨哪一族」⇒ 发送侧**定向**监听那一族 ⇒ 必接住。
//
// ⚠️ 断言面只打**发送侧**（S3 真正改变的那一侧）：单测夹具里接收侧的
// 「quic 接受流」会超时（既有 sender_symmetric_fallback_test.go 同样如此
// ——它的断言也只在发送侧）⇒ 那是夹具既有现象，与本改动无关，不作判据。
//
// 本文件四条判据：
//   ① 定向：双族错位下发送侧仍接住对端拨入（**核心**，现状实现必红）；
//   ② 不误降级：族已知且两侧同族 ⇒ 仍走直连（协商不改正常路径）；
//   ③ 兼容：对端不广告 FamCap ⇒ 不等回执、走现状双族竞速（不劣化）；
//   ④ 时序：回执必须在监听**启动之后**才发（否则对端拨号早于监听 ⇒ 扑空）。

// s3Lab 族协商判据现场。
type s3Lab struct {
	ca, cb   *Client
	chA, chB *channel
	peerA    *candInfo // 发送侧眼中的**接收侧**
	peerB    *candInfo // 接收侧眼中的**发送侧**
	session  []byte
	certA    tls.Certificate
	certB    tls.Certificate
	sa4, sa6 *net.UDPConn
	sb4, sb6 *net.UDPConn
}

// newS3Lab 造一对客户端 + 一对已配对信道 + 双向候选（族协商能力已开）。
//
// ⚠️ 候选方向别写反：peerA = 发送侧眼中的接收侧；peerB = 接收侧眼中的发送侧。
// 写反 ⇒ 打洞"成功"的对象是**自己** ⇒ 拨号目标=自己 ⇒ 必然扑空 ⇒ 判据失去区分度。
func newS3Lab(t *testing.T, f *fixture, tag string) *s3Lab {
	t.Helper()
	ca := mustRootfixClient(t, testOpts(f, "s3-"+tag+"-send"))
	cb := mustRootfixClient(t, testOpts(f, "s3-"+tag+"-recv"))
	chA, chB := joinPair(t, f, ca, cb, "S3-"+tag)
	certA, fpA, err := sessionCert()
	if err != nil {
		t.Fatal(err)
	}
	certB, fpB, err := sessionCert()
	if err != nil {
		t.Fatal(err)
	}
	sa4, sa6, _, _ := ca.punchSockets()
	sb4, sb6, _, _ := cb.punchSockets()
	if sa4 == nil || sb4 == nil {
		t.Fatal("套接字创建失败")
	}
	t.Cleanup(func() {
		_ = sa4.Close()
		_ = sb4.Close()
		if sa6 != nil {
			_ = sa6.Close()
		}
		if sb6 != nil {
			_ = sb6.Close()
		}
	})
	lab := &s3Lab{
		ca: ca, cb: cb, chA: chA, chB: chB,
		certA: certA, certB: certB,
		sa4: sa4, sa6: sa6, sb4: sb4, sb6: sb6,
		session: make([]byte, 32),
	}
	lab.peerA = &candInfo{UDPLAN: lanCandidates(sb4), UDPLAN6: lanCandidates6(sb6), CertFP: fpB, VerdictCap: true, FamCap: true}
	lab.peerB = &candInfo{UDPLAN: lanCandidates(sa4), UDPLAN6: lanCandidates6(sa6), CertFP: fpA, VerdictCap: true, FamCap: true}
	return lab
}

// runS3Pair 并行跑两侧 establish（发送侧在调用方，接收侧在协程）。
func runS3Pair(t *testing.T, lab *s3Lab) (via string, elapsed time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		x, _, _ := lab.cb.establish(&xswap{}, lab.sb4, lab.sb6, "", lab.session, lab.certB, lab.peerB, false, lab.chB, "")
		if x != nil && x.cleanup != nil {
			x.cleanup()
		}
	}()
	start := time.Now()
	x, v, err := lab.ca.establish(&xswap{}, lab.sa4, lab.sa6, "", lab.session, lab.certA, lab.peerA, true, lab.chA, "")
	elapsed = time.Since(start)
	if err != nil {
		t.Fatalf("发送侧 establish 失败: %v", err)
	}
	if x != nil && x.cleanup != nil {
		t.Cleanup(x.cleanup)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("接收侧 20s 内未结束")
	}
	return v, elapsed
}

// TestS3TargetedListenCatchesPeerFamily 判据 ①（**核心·定向**）：
// 双族错位下发送侧仍接住对端拨入（且接的是**对端要拨的那一族**）。
//
// 构造（两侧同机 ⇒ 环回地址可打洞）：
//   - 发送侧的 **v6 套接字提前关闭** ⇒ ① 发送侧没有 v6 候选 ⇒ 接收侧只可能胜出 v4
//     （它拨 v4）；② 发送侧双族竞速里的 v6 监听**立刻失败**（套接字已关）⇒
//     **现状实现**（先回先出 + 某族失败即放弃另一族）会因此**放弃 v4** ⇒ 扑空。
//   - 修复后：发送侧按对端自述的族**定向监听 v4** ⇒ 接住拨入 ⇒ 直连。
//
// 负对照：把定向监听改回双族竞速 ⇒ 本用例红（via 落到 relay）。
func TestS3TargetedListenCatchesPeerFamily(t *testing.T) {
	f := newFixture(t, true)
	lab := newS3Lab(t, f, "targeted")

	// ★ 发送侧 v6 套接字提前关闭（见构造说明）。
	if lab.sa6 != nil {
		_ = lab.sa6.Close()
	}
	// 接收侧看不到 v6 候选 ⇒ 它的 punch 只能胜出 v4（它拨 v4）。
	lab.peerB.UDPLAN6 = nil

	via, _ := runS3Pair(t, lab)
	if !strings.Contains(via, "quic-direct(v4)") {
		t.Fatalf("发送侧未按对端族定向监听并接住(via=%q)⇒ 双族错位 ⇒ 扑空", via)
	}
	t.Logf("双族错位下发送侧定向接住：via=%s", via)
}

// TestS3FamilyNegotiationKeepsDirectPath 判据 ②（**不误降级**）：
// 族已知且两侧同族 ⇒ 协商**不得**把直连降级成中继。
func TestS3FamilyNegotiationKeepsDirectPath(t *testing.T) {
	f := newFixture(t, true)
	lab := newS3Lab(t, f, "noregress")
	via, _ := runS3Pair(t, lab)
	if !strings.Contains(via, "quic-direct") {
		t.Fatalf("发送侧未走直连(via=%q)⇒ 族协商把正常路径降级了", via)
	}
	t.Logf("族协商未降级直连：via=%s", via)
}

// TestS3NoAckWaitWithoutFamilyCap 判据 ③（**兼容/不劣化**）：
// 对端**不广告** FamCap（旧对端）⇒ 接收侧**不等回执**立即拨号，
// 发送侧走**现状双族竞速**（族未知）⇒ 行为与改动前一致。
//
// 判据面：发送侧从 establish 到拿到直连的耗时必须**远小于**回执超时
// （postExchangeTimeout=2s）⇒ 若在等回执 ⇒ 必然 ≥2s ⇒ 红。
func TestS3NoAckWaitWithoutFamilyCap(t *testing.T) {
	f := newFixture(t, true)
	lab := newS3Lab(t, f, "compat")
	// 双方都不支持族协商 ⇒ 只有旧版判定帧（failed）⇒ 无族、无回执。
	lab.peerA.FamCap = false
	lab.peerB.FamCap = false

	via, elapsed := runS3Pair(t, lab)
	if !strings.Contains(via, "quic-direct") {
		t.Fatalf("发送侧未走直连(via=%q)⇒ 旧对端路径劣化", via)
	}
	// 旧对端 ⇒ 不等回执 ⇒ 整体耗时应远小于回执超时（2s）。
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("旧对端路径耗时 %s：疑似在等族协商回执 ⇒ 对旧对端劣化（应立即拨号）", elapsed)
	}
	t.Logf("旧对端（无族协商）路径未劣化：耗时 %s，via=%s", elapsed, via)
}

// TestS3AckSentAfterListenStarted 判据 ④（**时序**）：回执必须在监听**启动之后**才发。
//
// 为什么：回执是「可以拨了」的信号 ⇒ 先发回执而后启动监听 ⇒ 对端的拨号可能早于
// 监听就绪 ⇒ 扑空（UDP 收包有缓冲可缓解，但窗口不可依赖）⇒
// ⇒ 判据打在**源码顺序**上：startListen 里 sendAck 必须排在监听协程启动之后。
func TestS3AckSentAfterListenStarted(t *testing.T) {
	src, err := os.ReadFile("client.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(src)
	listenAt := strings.Index(text, "c.listenFirstCtx(parent, socks")
	ackAt := strings.Index(text, "sendAck(ch, k)")
	if listenAt < 0 || ackAt < 0 {
		t.Fatalf("未找到 startListen 的监听/回执调用点(listen=%d ack=%d)", listenAt, ackAt)
	}
	if ackAt < listenAt {
		t.Fatal("回执(sendAck)排在监听启动(listenFirstCtx)之前 ⇒ 对端可能早于监听拨入 ⇒ 扑空")
	}
	t.Log("回执排在监听启动之后 ✓")
}
