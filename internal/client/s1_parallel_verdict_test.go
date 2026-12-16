package client

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// ---- S1 并行化（p2p#111）判据 ----
//
// 背景：S1 的兜底监听在**对称 NAT**下必然空转满一个 quicOpBudget
// （实测：监听窗口 8.97–9.02s、端到端首字节 +8.87s）⇒ 并行化改为
// 「中继预连接 + 兜底监听 + 读对端打洞判定」三件事并行：
// 对端判定=失败 ⇒ 对端不会拨入 ⇒ 监听无意义 ⇒ **立即**落中继。
// 设计与取舍见 docs/S1-PARALLEL-FALLBACK.md；实测见 docs/SYMMETRIC-NAT-RETEST.md。
//
// 本文件三条判据：
//   B：双方 punch 失败 + 对端支持判定 ⇒ 发送侧**立即**落中继（不等监听预算）；
//   C：判定帧与候选帧可辨（分流正确，升级读帧才不会误把判定当 offer）；
//   D：向后兼容：对端不广告能力 ⇒ 行为与改动前一致（仍等满监听预算）。
//
// 兜底能力不丢由既有判据 sender_symmetric_fallback_test.go 保证
// （对端 punch 成功并拨入 ⇒ 发送侧接住 ⇒ 直连成立）。

// s1Lab 判据现场：两侧客户端 + 一对已配对的信令信道 + 候选/证书/套接字。
type s1Lab struct {
	ca, cb   *Client
	chA, chB *channel
	peerA    *candInfo // 发送侧看到的对端候选
	peerB    *candInfo // 接收侧看到的对端候选
	session  []byte
	certA    tls.Certificate
	certB    tls.Certificate
	sa4, sa6 *net.UDPConn
	sb4, sb6 *net.UDPConn
}

// joinPair 建一对已配对的信令信道（同口令 ⇒ 注册中心配对双方）。
//
// ⚠️ 配对是**按到达顺序**的：先到的那个会一直等 ⇒ 两端接入必须**并发**
// （串行调用会死锁在第一个 joinChannel 上）。
func joinPair(t *testing.T, f *fixture, ca, cb *Client, code string) (*channel, *channel) {
	t.Helper()
	// 信令准入要求节点在租约内 ⇒ 先注册。
	// 发送侧：注册+公告（公告是「口令→对端」的索引，接收侧靠它找到对端）。
	if _, err := ca.setupNodeAnnounce(code); err != nil {
		t.Fatalf("发送侧注册失败: %v", err)
	}
	// 接收侧：**只注册**（同一口令的公告由发送侧持有，重复公告会 409 冲突）。
	dereg := cb.setupNode(cb.reg)
	if dereg == nil {
		t.Fatalf("接收侧注册失败")
	}
	t.Cleanup(dereg)
	type res struct {
		ch  *channel
		err error
	}
	chACh := make(chan res, 1)
	go func() {
		ch, err := joinChannel(ca.log, f.base, code, ca.id, 10*time.Second)
		chACh <- res{ch: ch, err: err}
	}()
	chB, err := joinChannel(cb.log, f.base, code, cb.id, 10*time.Second)
	if err != nil {
		t.Fatalf("接收侧信道接入失败: %v", err)
	}
	ra := <-chACh
	if ra.err != nil {
		t.Fatalf("发送侧信道接入失败: %v", ra.err)
	}
	t.Cleanup(ra.ch.close)
	t.Cleanup(chB.close)
	return ra.ch, chB
}

// newS1Lab 构造「双方 punch 必败 + 一对信令信道」的现场。
//
// ⚠️ 套接字必须是**真实**的：兜底监听要用它们等满预算，
// 传 nil 会让 listenFirst 立刻失败 ⇒ 判据失去区分度。
func newS1Lab(t *testing.T, f *fixture, verdictCap bool) *s1Lab {
	t.Helper()
	so := testOpts(f, "s1par-send")
	so.PunchBudget = time.Second
	// DisableUpgrade：只关**升级编排**（落中继后的后台直连升级），不影响打洞
	// 本身 ⇒ 避免留下「落中继后启动的 30s 长洞打洞协程」——它会在用例清理
	// （还原包级 punchOne 注入）之后仍读该变量 ⇒ -race 报数据竞争。
	// （--no-punch/DisablePunch 自 2026-12-16 #132 起语义=真跳过打洞，不再用于此处。）
	so.DisableUpgrade = true
	ro := testOpts(f, "s1par-recv")
	ro.PunchBudget = time.Second
	ro.DisableUpgrade = true

	ca := mustRootfixClient(t, so)
	cb := mustRootfixClient(t, ro)

	chA, chB := joinPair(t, f, ca, cb, "S1PAR-"+t.Name())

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
	lab := &s1Lab{
		ca: ca, cb: cb, chA: chA, chB: chB,
		certA: certA, certB: certB,
		sa4: sa4, sa6: sa6, sb4: sb4, sb6: sb6,
		session: make([]byte, 32),
	}
	lab.peerA = &candInfo{UDPLAN: lanCandidates(sb4), UDPLAN6: lanCandidates6(sb6), CertFP: fpB, VerdictCap: verdictCap}
	lab.peerB = &candInfo{UDPLAN: lanCandidates(sa4), UDPLAN6: lanCandidates6(sa6), CertFP: fpA, VerdictCap: verdictCap}
	return lab
}

// injectPunchAlwaysFail 让**所有**打洞都判定失败（对称 NAT 的等价面）。
func injectPunchAlwaysFail(t *testing.T) {
	t.Helper()
	orig := punchOne
	t.Cleanup(func() { punchOne = orig })
	punchOne = func(sock *net.UDPConn, peer *candInfo, k [32]byte, budget time.Duration) (*net.UDPAddr, error) {
		return nil, errors.New("注入:打洞必败")
	}
}

// TestS1ParallelFallsBackFastWhenPeerPunchFailed 判据 B（**核心**）：
// 双方 punch 都失败（对称 NAT 的等价面）+ 对端支持判定互告
// ⇒ 发送侧必须**立即**落中继，**不等**兜底监听预算。
//
// 旧实现（串行）：punch 失败 ⇒ 先 listenFirst 等满 quicOpBudget（生产 9s）
// ⇒ 落中继被推迟一个预算 ⇒ 对称 NAT 下端到端首字节 +8.87s（实测）。
// 本判据把「推迟」钉成可观测的时间差：
//
//	旧实现 ≈ PunchBudget(1s) + quicOpBudget(6s) = 7s ⇒ 必红；
//	新实现 ≈ PunchBudget(1s) + 判定往返(毫秒级)     ⇒ 远小于阈值。
//
// 负对照：把「读到对端判定 ⇒ 取消监听并立即落中继」这段去掉 ⇒ 本用例红。
func TestS1ParallelFallsBackFastWhenPeerPunchFailed(t *testing.T) {
	f := newFixture(t, true)
	injectPunchAlwaysFail(t)
	lab := newS1Lab(t, f, true)

	// 接收侧：punch 失败 ⇒ 落中继，并把判定「失败」发给发送侧。
	done := make(chan struct{})
	go func() {
		defer close(done)
		x, _, err := lab.cb.establish(&xswap{}, lab.sb4, lab.sb6, "", lab.session, lab.certB, lab.peerB, false, lab.chB, "")
		_ = err
		if x != nil && x.cleanup != nil {
			x.cleanup()
		}
	}()

	// 发送侧：punch 失败 ⇒ 读到对端判定(失败) ⇒ 立即落中继。
	start := time.Now()
	x, via, err := lab.ca.establish(&xswap{}, lab.sa4, lab.sa6, "", lab.session, lab.certA, lab.peerA, true, lab.chA, "")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("发送侧 establish 失败: %v", err)
	}
	if x != nil && x.cleanup != nil {
		defer x.cleanup()
	}
	if !strings.Contains(via, "relay") {
		t.Fatalf("发送侧未落中继(via=%q)⇒ 场景构造有误", via)
	}
	// 判据：落中继耗时必须远小于监听预算（quicOpBudget=PunchBudget+5s=6s）。
	// 旧实现 ≈7s ⇒ 必红；阈值 4s 给 CI 负载留余量。
	if elapsed > 4*time.Second {
		t.Fatalf("发送侧落中继耗时 %s：仍在等兜底监听预算(quicOpBudget=6s)⇒ 判定互告未生效", elapsed)
	}
	// 等接收侧收工：否则清理阶段还原包级 punchOne 注入时，它的打洞协程可能
	// 仍在读该变量 ⇒ -race 报数据竞争。
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("接收侧 20s 内未结束")
	}
	t.Logf("发送侧在 %s 内落中继（punch 1s + 对端判定往返）", elapsed)
}

// TestS1ParallelKeepsLegacyBehaviourWithoutVerdictCap 判据 D（**向后兼容**）：
// 对端**不广告**判定能力（旧对端）⇒ 本侧不得读判定帧 ⇒ 行为与改动前一致：
// 仍等满兜底监听预算再落中继。
//
// 风险面：若「能力位」门禁写错，发送侧会把**候选帧/升级 offer** 当判定读走
// ⇒ 升级通道废掉 ⇒ 故这里同时断言「没有早退」。
//
// 慢用例（约 7s，等满 quicOpBudget）：断言「发送侧耗时 ≥ 4s」⇒ 说明没走早退路径。
func TestS1ParallelKeepsLegacyBehaviourWithoutVerdictCap(t *testing.T) {
	f := newFixture(t, true)
	injectPunchAlwaysFail(t)
	// verdictCap=false ⇒ 双方都不发/不读判定 ⇒ 旧行为。
	lab := newS1Lab(t, f, false)

	done := make(chan struct{})
	go func() {
		defer close(done)
		x, _, err := lab.cb.establish(&xswap{}, lab.sb4, lab.sb6, "", lab.session, lab.certB, lab.peerB, false, lab.chB, "")
		_ = err
		if x != nil && x.cleanup != nil {
			x.cleanup()
		}
	}()

	start := time.Now()
	x, via, err := lab.ca.establish(&xswap{}, lab.sa4, lab.sa6, "", lab.session, lab.certA, lab.peerA, true, lab.chA, "")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("发送侧 establish 失败: %v", err)
	}
	if x != nil && x.cleanup != nil {
		defer x.cleanup()
	}
	if !strings.Contains(via, "relay") {
		t.Fatalf("发送侧未落中继(via=%q)", via)
	}
	if elapsed < 4*time.Second {
		t.Fatalf("发送侧 %s 就落中继：未等监听预算 ⇒ 与旧对端的兼容行为不一致（且可能读走了非判定帧）", elapsed)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("接收侧 20s 内未结束")
	}
	t.Logf("旧对端（无判定能力）行为保持：等满监听预算后落中继，耗时 %s", elapsed)
}

// TestBuildCandidatesAdvertisesVerdictCap 判据 F（**能力位必须真的置上**）：
// 判定互告靠候选里的 VerdictCap 告知对端 ⇒ 漏置 ⇒ 对端永不发判定
// ⇒ 发送侧照旧空转满监听预算（真机实验台实测：漏置时 TTFB 17.4s / S1 窗口 9s）。
//
// ⚠️ 这条判据是被**真机实验台**逼出来的：判据 B 手工构造候选（带能力位）⇒ 绿；
// 而生产路径 buildCandidates 漏置 ⇒ 真机侧毫无变化 ⇒ 单元判据全绿却功能未生效。
// ⇒ 凡「能力靠字段传递」的机制，都要有一条钉在**生产构造点**上的判据。
func TestBuildCandidatesAdvertisesVerdictCap(t *testing.T) {
	f := newFixture(t, false)
	c := mustRootfixClient(t, testOpts(f, "verdict-cap"))
	// 真实套接字：buildCandidates 内的反射查询要用它（nil 会 panic）。
	sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sock.Close() })
	ci := c.buildCandidates(sock, nil, "")
	if !ci.VerdictCap {
		t.Fatal("buildCandidates 未置 VerdictCap ⇒ 对端不会发判定 ⇒ 发送侧照旧空转满监听预算")
	}
}

// TestVerdictFrameDiscrimination 判据 C（**分流**）：控制帧与候选帧必须可辨。
//
// 分流错了的后果：升级路径把控制帧（自述/回执）当 offer（或反之）⇒ 升级废掉。
func TestVerdictFrameDiscrimination(t *testing.T) {
	var k [32]byte
	copy(k[:], []byte("s1par-verdict-key-32bytes!!"))

	// 候选帧不得被误判为判定帧。
	plain, err := json.Marshal(&candInfo{UDPLAN: []string{"10.0.0.1:1234"}, VerdictCap: true})
	if err != nil {
		t.Fatal(err)
	}
	boxed, err := seal(k, plain)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := peekControl(k, boxed); ok {
		t.Fatal("候选帧被误判为控制帧")
	}

	// 自述帧必须被识别且内容不丢（failed + 族）。
	vplain, err := json.Marshal(controlFrame{T: controlPost, Failed: true, Fam: "v4"})
	if err != nil {
		t.Fatal(err)
	}
	vboxed, err := seal(k, vplain)
	if err != nil {
		t.Fatal(err)
	}
	f, ok := peekControl(k, vboxed)
	if !ok {
		t.Fatal("自述帧未被识别")
	}
	if !f.Failed || f.Fam != "v4" {
		t.Fatalf("自述帧内容丢失: %+v", f)
	}

	// 回执帧也必须可辨（升级读帧要跳过它）。
	aplain, err := json.Marshal(controlFrame{T: controlAck})
	if err != nil {
		t.Fatal(err)
	}
	aboxed, err := seal(k, aplain)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := peekControl(k, aboxed); !ok {
		t.Fatal("回执帧未被识别")
	}

	// 错误密钥解不开 ⇒ 不会与别的会话串台。
	var other [32]byte
	copy(other[:], []byte("other-key-32-bytes-long!!!!!!!"))
	if _, ok := peekControl(other, vboxed); ok {
		t.Fatal("错误密钥也能识别控制帧⇒ 会话间可串台")
	}
}
