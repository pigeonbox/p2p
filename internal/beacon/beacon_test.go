package beacon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strings"
	"testing"
	"time"
)

func testAnnounce() Announce {
	return Announce{
		NodeID:   "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90",
		Kind:     KindBlind,
		Value:    Blind("ABCD-1234-WXYZ"),
		TCPPort:  45123,
		Nonce:    NewNonce(),
		Instance: NewInstance(),
	}
}

// TestEncodeParseRoundTrip 编解码往返（两形态）+ 字段完整。
func TestEncodeParseRoundTrip(t *testing.T) {
	for _, kind := range []string{KindBlind, KindPresence} {
		a := testAnnounce()
		a.Kind = kind
		if kind == KindPresence {
			a.Value = "-"
		}
		got, err := ParseLine(Encode(a))
		if err != nil {
			t.Fatalf("%s: parse: %v", kind, err)
		}
		// Announce 含 net.IP（SrcIP 不进载荷）不可 ==，用编码字节做往返断言
		if string(Encode(got)) != string(Encode(a)) {
			t.Fatalf("%s: 往返漂移\n got=%+v\nwant=%+v", kind, got, a)
		}
	}
}

// TestPresenceZeroPortAllowed presence（opt-in 近场发现）无拨入监听，
// tcp_port=0 合法；blind 流仍须真实临时端口（防敲码方拨 0 恒失败）。
func TestPresenceZeroPortAllowed(t *testing.T) {
	a := Announce{NodeID: strings.Repeat("a", 64), Kind: KindPresence, Value: "-", TCPPort: 0, Nonce: NewNonce(), Instance: NewInstance()}
	got, err := ParseLine(Encode(a))
	if err != nil {
		t.Fatalf("presence tcp_port=0 应接受: %v", err)
	}
	if got.Kind != KindPresence || got.Value != "-" || got.TCPPort != 0 {
		t.Fatalf("presence 解析漂移: %+v", got)
	}
	// blind 流 tcp_port=0 仍拒（保持原契约）
	bad := a
	bad.Kind = KindBlind
	bad.Value = Blind("ABCD-1234-WXYZ")
	if _, err := ParseLine(Encode(bad)); err == nil {
		t.Fatal("blind tcp_port=0 应拒")
	}
	// 越界端口仍拒
	over := a
	over.TCPPort = 65536
	if _, err := ParseLine(Encode(over)); err == nil {
		t.Fatal("presence tcp_port=65536 应拒")
	}
	neg := []byte(Magic + " abcd presence - -1 n i\n")
	if _, err := ParseLine(neg); err == nil {
		t.Fatal("presence 负端口应拒")
	}
}

// TestParseRejectsGarbage 垃圾包逐类拒（LAN 上任何主机都能发）。
func TestParseRejectsGarbage(t *testing.T) {
	a := testAnnounce()
	cases := map[string][]byte{
		"空":        {},
		"字段数":      []byte(Magic + " only-three-fields\n"),
		"魔串":       []byte("fcb-reflect-v1 x blind - 1 n i\n"),
		"空node_id": []byte(Magic + "  blind - 1 n i\n"),
		"坏kind":    []byte(Magic + " abcd sneaky - 1 n i\n"),
		"坏port":    []byte(Magic + " abcd blind - notanint n i\n"),
		"port越界":   []byte(Magic + " abcd blind - 0 n i\n"),
		"非文本":      {0x00, 0x01, 0x02},
		"多余字段":     append(Encode(a), []byte("extra\n")...),
	}
	for name, line := range cases {
		if _, err := ParseLine(line); err == nil {
			t.Errorf("%s: 应拒未拒: %q", name, line)
		}
	}
}

// TestBlindProperties 盲值三性：确定性、域分隔（≠裸 SHA256(code)，防把
// registry CodeHash 跨协议重放当盲值）、载荷不落明文口令。
func TestBlindProperties(t *testing.T) {
	code := "ABCD-1234-WXYZ"
	b1, b2 := Blind(code), Blind(code)
	if b1 != b2 {
		t.Fatal("盲值应确定性")
	}
	if len(b1) != 64 {
		t.Fatalf("盲值应 hex(SHA256)=64 字符, got %d", len(b1))
	}
	plain := sha256.Sum256([]byte(code))
	if b1 == hex.EncodeToString(plain[:]) {
		t.Fatal("盲值不得等于裸 SHA256(code)——域分隔缺失会允许 CodeHash 跨协议重放")
	}
	// 载荷不落明文：两种 kind 的编码行都不含口令本体
	for _, kind := range []string{KindBlind, KindPresence} {
		a := testAnnounce()
		a.Kind = kind
		if kind == KindPresence {
			a.Value = "-"
		}
		if bytes.Contains(Encode(a), []byte(code)) {
			t.Fatalf("%s 载荷含明文口令", kind)
		}
	}
	// 不同口令 ⇒ 不同盲值（预筛有区分度）
	if Blind("ABCD-1234-WXYZW") == b1 {
		t.Fatal("不同口令盲值应不同")
	}
}

// TestPresenceCarriesNoCodeMaterial 4 位码流载荷零码材料（p2p#88 §3：
// 低熵码任何确定性验证子广播即离线枚举失窃——presence 形态连派生值都不带）。
func TestPresenceCarriesNoCodeMaterial(t *testing.T) {
	code := "1234" // 4 位配对码形态
	a := Announce{NodeID: "ff", Kind: KindPresence, Value: "-", TCPPort: 1, Nonce: "n", Instance: "i"}
	line := string(Encode(a))
	if strings.Contains(line, code) || strings.Contains(line, Blind(code)) {
		t.Fatalf("presence 载荷不得含码或码派生值: %s", line)
	}
	if a.Kind != KindPresence || a.Value != "-" {
		t.Fatal("presence 形态约定被破坏")
	}
}

// TestListenerReceivesInjected 敲码方监听：注入单播报文 → 解析命中；
// filter 不匹配的放过继续等；垃圾包静默丢。
func TestListenerReceivesInjected(t *testing.T) {
	l, err := NewListener(0) // 临时端口
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	port := l.conns[0].LocalAddr().(*net.UDPAddr).Port

	conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	want := testAnnounce()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 先发垃圾 + 不匹配公告，再发目标——三者都不应终止 Wait
	_, _ = conn.Write([]byte("garbage\n"))
	mismatch := want
	mismatch.Nonce = "other"
	_, _ = conn.Write(Encode(mismatch))
	gotCh := make(chan Announce, 1)
	go func() {
		a, err := l.Wait(ctx, func(a Announce) bool { return a.Nonce == want.Nonce })
		if err == nil {
			gotCh <- a
		}
	}()
	time.Sleep(100 * time.Millisecond) // 给垃圾/不匹配包到达时间
	_, _ = conn.Write(Encode(want))

	select {
	case got := <-gotCh:
		if string(Encode(got)) != string(Encode(want)) {
			t.Fatalf("命中漂移\n got=%+v\nwant=%+v", got, want)
		}
	case <-ctx.Done():
		t.Fatal("Wait 未在期限内命中")
	}
}

// TestBroadcasterLoopback 发射→监听回环：自环副本保证同机必达（测试与
// 单机双端的确定性依赖这条）。
func TestBroadcasterLoopback(t *testing.T) {
	l, err := NewListener(0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	port := l.conns[0].LocalAddr().(*net.UDPAddr).Port

	ann := testAnnounce()
	b, err := NewBroadcaster(port, ann, time.Hour) // 手动 SendOnce,不跑 Run
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gotCh := make(chan Announce, 1)
	go func() {
		if a, err := l.Wait(ctx, nil); err == nil {
			gotCh <- a
		}
	}()
	if err := b.SendOnce(); err != nil {
		t.Fatalf("SendOnce: %v", err)
	}
	select {
	case got := <-gotCh:
		if string(Encode(got)) != string(Encode(ann)) {
			t.Fatalf("回环公告漂移\n got=%+v\nwant=%+v", got, ann)
		}
		if got.SrcIP == nil {
			t.Fatal("Listener 应回填 SrcIP（拨入地址唯一来源）")
		}
	case <-ctx.Done():
		t.Fatal("回环未达（自环副本语义被破坏？）")
	}
}
