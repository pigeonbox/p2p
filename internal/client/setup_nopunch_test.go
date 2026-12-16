package client

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRegistryMayHaveIPv6 registry 无 IPv6 端点时跳过 IPv6 反射
// （R6 实测：IPv4 字面量 registry 下 udp6 反射必超时白等 ~4.8s）。
func TestRegistryMayHaveIPv6(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"http://127.0.0.1:22346", false},
		{"127.0.0.1:22346", false},
		{"http://[::1]:22346", true},
		{"[::1]:22346", true},
		{"", true},
	} {
		if got := registryMayHaveIPv6(tc.in); got != tc.want {
			t.Errorf("registryMayHaveIPv6(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// TestBuildCandidatesSkipsIPv6ReflectOnIPv4Registry 带非 nil v6 套接字 +
// IPv4 registry 时不得再做 IPv6 反射（否则每次会话白等 ~4.8s）。
func TestBuildCandidatesSkipsIPv6ReflectOnIPv4Registry(t *testing.T) {
	f := newFakeReflector(t, 0) // 正常响应 v4
	s4, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s4.Close() }()
	s6, err := net.ListenUDP("udp6", &net.UDPAddr{})
	if err != nil {
		s6 = nil // 无 v6 环境：本用例退回只验 v4 路径
	} else {
		defer func() { _ = s6.Close() }()
	}
	c := &Client{
		opt: Options{Registry: "http://" + f.addr()},
		log: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	}
	start := time.Now()
	ci := c.buildCandidates(s4, s6, "")
	elapsed := time.Since(start)
	if ci == nil || ci.UDPPublic == "" {
		t.Fatalf("v4 反射应成功: %+v", ci)
	}
	if s6 != nil && elapsed > time.Second {
		t.Fatalf("IPv4 registry 不应做 IPv6 反射（耗时 %v，预期快速跳过）", elapsed)
	}
}

// TestRunMapProbesParallelAndPriority 三协议并行探测（总耗时≈最慢单个而非
// 串行之和）、优先级 PCP>PMP>UPnP、落选成功项立即 release。
func TestRunMapProbesParallelAndPriority(t *testing.T) {
	const delay = 200 * time.Millisecond
	var mu sync.Mutex
	released := map[string]int{}
	mk := func(name string, ok bool) mapProbe {
		return mapProbe{name: name, fn: func() (*net.UDPAddr, func(), bool) {
			time.Sleep(delay)
			if !ok {
				return nil, nil, false
			}
			return &net.UDPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 1000},
				func() { mu.Lock(); released[name]++; mu.Unlock() }, true
		}}
	}
	start := time.Now()
	ext, rel, ok := runMapProbes([]mapProbe{
		mk("pcp", true), mk("pmp", true), mk("upnp", true),
	})
	elapsed := time.Since(start)
	if !ok || ext == nil || ext.Port != 1000 {
		t.Fatalf("应命中首个成功: ok=%v ext=%v", ok, ext)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("探测应并行（串行=%v），实际 %v", 3*delay, elapsed)
	}
	mu.Lock()
	if released["pcp"] != 0 || released["pmp"] != 1 || released["upnp"] != 1 {
		mu.Unlock()
		t.Fatalf("落选成功项应立即释放: %v", released)
	}
	mu.Unlock()
	rel()
	mu.Lock()
	if released["pcp"] != 1 {
		t.Fatalf("返回的 release 应释放 PCP 映射: %v", released)
	}
	mu.Unlock()
}

// TestRunMapProbesPanicIsolated 单探测 panic 视作失败，不拖垮其余。
func TestRunMapProbesPanicIsolated(t *testing.T) {
	bad := mapProbe{name: "bad", fn: func() (*net.UDPAddr, func(), bool) {
		panic("boom")
	}}
	good := mapProbe{name: "good", fn: func() (*net.UDPAddr, func(), bool) {
		return &net.UDPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 2000}, func() {}, true
	}}
	ext, rel, ok := runMapProbes([]mapProbe{bad, good})
	if !ok || ext == nil || ext.Port != 2000 {
		t.Fatalf("panic 探测不应影响其他探测: ok=%v ext=%v", ok, ext)
	}
	rel()
	if _, rel2, ok2 := runMapProbes(nil); ok2 || rel2 == nil {
		t.Fatalf("空探测应 ok=false 且 release 非 nil")
	}
}

// TestDisablePunchSkipsPunchAndUsesRelay --no-punch 语义（#132）：
// 不调用 punchOne（真跳过打洞），仍成功走中继完成传输。
func TestDisablePunchSkipsPunchAndUsesRelay(t *testing.T) {
	f := newFixture(t, true)
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	srcDir, recvDir := t.TempDir(), t.TempDir()
	src := randomFile(t, srcDir, "nopunch.bin", 4096)
	want, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}

	orig := punchOne
	called := make(chan struct{}, 1)
	punchOne = func(*net.UDPConn, *candInfo, [32]byte, time.Duration) (*net.UDPAddr, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		return nil, errors.New("--no-punch 不应调用打洞")
	}
	t.Cleanup(func() { punchOne = orig })

	so := testOpts(f, "nopunch-send")
	so.DisablePunch = true
	ro := testOpts(f, "nopunch-recv")
	ro.DisablePunch = true
	sendErr := make(chan error, 1)
	go func() {
		c, err := New(so)
		if err != nil {
			sendErr <- err
			return
		}
		_, err = c.Send([]string{src}, code)
		sendErr <- err
	}()
	waitForAnnounce(t, f.base, code)
	rc, err := New(ro)
	if err != nil {
		t.Fatal(err)
	}
	files, err := rc.Receive(code, recvDir)
	if err != nil {
		t.Fatalf("接收: %v", err)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("发送: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("应收到 1 个文件, got %v", files)
	}
	got, err := os.ReadFile(files[0])
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("文件内容不符: err=%v len=%d", err, len(got))
	}
	select {
	case <-called:
		t.Fatal("--no-punch 仍调用了 punchOne（应真跳过打洞）")
	default:
	}
}

// TestDisablePunchAsymmetric --no-punch 仅一侧（发送方）时仍应走中继成功；
// 回归 #133 CI race：接收侧（打洞开）早于 postExchange 读协程进入升级读帧
// ⇒ 同一 WS 双读者。
func TestDisablePunchAsymmetric(t *testing.T) {
	f := newFixture(t, true)
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	srcDir, recvDir := t.TempDir(), t.TempDir()
	src := randomFile(t, srcDir, "asym.bin", 4096)
	want, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	so := testOpts(f, "asym-send")
	so.DisablePunch = true
	ro := testOpts(f, "asym-recv") // 接收侧打洞保持开启
	sendErr := make(chan error, 1)
	go func() {
		c, err := New(so)
		if err != nil {
			sendErr <- err
			return
		}
		_, err = c.Send([]string{src}, code)
		sendErr <- err
	}()
	waitForAnnounce(t, f.base, code)
	rc, err := New(ro)
	if err != nil {
		t.Fatal(err)
	}
	files, err := rc.Receive(code, recvDir)
	if err != nil {
		t.Fatalf("接收: %v", err)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("发送: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("应收到 1 个文件, got %v", files)
	}
	got, err := os.ReadFile(files[0])
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("文件内容不符: err=%v len=%d", err, len(got))
	}
}

// TestDisablePunchConflictsWithNoRelay --no-punch 要求中继；与仅直连配置冲突
// 必须快速显式报错（不静默打洞/不挂起）。
func TestDisablePunchConflictsWithNoRelay(t *testing.T) {
	f := newFixture(t, true)
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	src := randomFile(t, t.TempDir(), "conflict.bin", 1024)
	so := testOpts(f, "nopunch-conflict-send")
	so.DisablePunch = true
	so.NoRelay = true
	ro := testOpts(f, "nopunch-conflict-recv")
	ro.DisablePunch = true
	ro.NoRelay = true
	sendErr := make(chan error, 1)
	go func() {
		c, err := New(so)
		if err != nil {
			sendErr <- err
			return
		}
		_, err = c.Send([]string{src}, code)
		sendErr <- err
	}()
	waitForAnnounce(t, f.base, code)
	rc, err := New(ro)
	if err != nil {
		t.Fatal(err)
	}
	_, rerr := rc.Receive(code, t.TempDir())
	serr := <-sendErr
	if rerr == nil || serr == nil {
		t.Fatalf("冲突配置应双方报错: recv=%v send=%v", rerr, serr)
	}
	if !strings.Contains(rerr.Error(), "冲突") && !strings.Contains(serr.Error(), "冲突") {
		t.Fatalf("错误应说明 --no-punch 与仅直连冲突: recv=%v send=%v", rerr, serr)
	}
}
