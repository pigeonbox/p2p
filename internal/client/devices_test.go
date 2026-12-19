package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func testNodeID(label string) string {
	sum := sha256.Sum256([]byte("test-node:" + label))
	return hex.EncodeToString(sum[:])
}

func TestDeviceStoreTrustRevokeTombstone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "devices.json")
	st, err := OpenDeviceStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Snapshot()) != 0 {
		t.Fatalf("缺省设备表应为空: %v", st.Snapshot())
	}
	idA := testNodeID("A")
	link := bytes.Repeat([]byte{7}, 32)
	rec, err := st.Trust(idA, "  NAS\t客厅  ", link)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != DeviceStateTrusted || rec.NodeID != idA {
		t.Fatalf("记录异常: %+v", rec)
	}
	if rec.Name != "NAS 客厅" {
		t.Fatalf("名称未消毒: %q", rec.Name)
	}
	if rec.LinkKey != hex.EncodeToString(link) {
		t.Fatalf("link_key 不符")
	}
	if fi, err := os.Stat(path); err != nil {
		t.Fatal(err)
	} else if fi.Mode().Perm() != 0o600 {
		t.Fatalf("设备表权限应为 0600, got %o", fi.Mode().Perm())
	}
	// 文件 JSON 合法 + version=1
	raw, _ := os.ReadFile(path)
	var f deviceFile
	if err := json.Unmarshal(raw, &f); err != nil || f.Version != 1 || len(f.Devices) != 1 {
		t.Fatalf("设备表 JSON 形态异常: err=%v ver=%d n=%d", err, f.Version, len(f.Devices))
	}
	// 重开持久化
	st2, err := OpenDeviceStore(path)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := st2.Get(idA)
	if !ok || !st2.IsTrusted(idA) || st2.IsRevoked(idA) || got.LinkKey != hex.EncodeToString(link) {
		t.Fatalf("重开设备表不符: ok=%v rec=%+v", ok, got)
	}

	// 撤销 → 墓碑；清空 linkKey；不可静默重新信任
	rev, err := st2.Revoke(idA, " 旧设备\n丢失 ")
	if err != nil {
		t.Fatal(err)
	}
	if rev.State != DeviceStateRevoked || rev.LinkKey != "" || rev.RevokeReason != "旧设备 丢失" || rev.RevokedAt.IsZero() {
		t.Fatalf("撤销记录异常: %+v", rev)
	}
	if !st2.IsRevoked(idA) || st2.IsTrusted(idA) {
		t.Fatal("撤销状态查询不符")
	}
	if _, err := st2.Trust(idA, "x", link); !errors.Is(err, ErrDeviceRevoked) {
		t.Fatalf("已撤销设备 Trust 应返回 ErrDeviceRevoked, got %v", err)
	}
	// 重开仍是墓碑（不可自动恢复）
	st3, err := OpenDeviceStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if !st3.IsRevoked(idA) {
		t.Fatal("撤销墓碑未持久化")
	}
	// 显式 remove 后才可重新配对
	removed, err := st3.Remove(idA)
	if err != nil || !removed {
		t.Fatalf("Remove: removed=%v err=%v", removed, err)
	}
	if _, err := st3.Trust(idA, "NAS", link); err != nil {
		t.Fatalf("Remove 后 Trust 应成功: %v", err)
	}

	// 未知设备也可落撤销墓碑（防先撤销后配对）
	idB := testNodeID("B")
	if _, err := st3.Revoke(idB, "未知设备"); err != nil {
		t.Fatal(err)
	}
	if !st3.IsRevoked(idB) {
		t.Fatal("未知设备撤销墓碑未生效")
	}

	// 非法输入
	if _, err := st3.Trust("deadbeef", "x", link); err == nil {
		t.Fatal("非法 node_id 应拒")
	}
	if _, err := st3.Trust(testNodeID("C"), "x", make([]byte, 31)); err == nil {
		t.Fatal("非法 linkKey 长度应拒")
	}
}

func TestSanitizeDeviceFieldsTruncateRunes(t *testing.T) {
	// 展示名限 64 rune：按 rune 截断，不腰斩 UTF-8（原 []rune 路径升级用 stringx.TruncRunes）。
	longName := strings.Repeat("设备", 40) // 80 runes
	gotName := sanitizeDeviceName(longName)
	if !utf8.ValidString(gotName) || utf8.RuneCountInString(gotName) != 64 {
		t.Fatalf("设备名截断应 64 rune 且合法 UTF-8: runes=%d valid=%v", utf8.RuneCountInString(gotName), utf8.ValidString(gotName))
	}
	if short := sanitizeDeviceName("  NAS 客厅  "); short != "NAS 客厅" {
		t.Fatalf("短名不应改变: %q", short)
	}
	// 撤销原因限 200 rune：原字节切片 s[:200] 会在多字节字符中间腰斩 UTF-8。
	longReason := strings.Repeat("失联", 150) // 300 runes / 900 bytes
	gotReason := sanitizeRevokeReason(longReason)
	if !utf8.ValidString(gotReason) || utf8.RuneCountInString(gotReason) != 200 {
		t.Fatalf("撤销原因截断应 200 rune 且合法 UTF-8: runes=%d valid=%v", utf8.RuneCountInString(gotReason), utf8.ValidString(gotReason))
	}
	if gotReason != strings.Repeat("失联", 100) {
		t.Fatalf("撤销原因应保头 200 rune")
	}
}

func TestLocalNodeIDHelpers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.key")
	if id, ok := ReadLocalNodeID(path); ok || id != "" {
		t.Fatalf("密钥不存在时 ReadLocalNodeID 应返回空: got=%q ok=%v", id, ok)
	}
	id1, err := LocalNodeID(path)
	if err != nil {
		t.Fatalf("LocalNodeID: %v", err)
	}
	id2, ok := ReadLocalNodeID(path)
	if !ok || id1 != id2 {
		t.Fatalf("LocalNodeID/ReadLocalNodeID 不一致: %q vs %q ok=%v", id1, id2, ok)
	}
	if !IsValidNodeID(id1) || IsValidNodeID("deadbeef") || IsValidNodeID(strings.Repeat("g", 64)) {
		t.Fatal("IsValidNodeID 判据异常")
	}
}

func TestTrustPeerFromSession(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	c, err := New(Options{Registry: "http://127.0.0.1:1", NodeKeyPath: filepath.Join(dir, "node.key"), DevicesPath: devPath, Quiet: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := TrustPeerFromSession(c, "", "x"); err == nil {
		t.Fatal("无 LastPeer 时应报错")
	}
	peer := testNodeID("peer-trust")
	session := bytes.Repeat([]byte{9}, 32)
	c.recordPeer(peer, session)
	rec, err := TrustPeerFromSession(c, "", "对端")
	if err != nil {
		t.Fatalf("TrustPeerFromSession: %v", err)
	}
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := st.Get(peer)
	if !ok || got.State != DeviceStateTrusted || got.Name != "对端" || got.LinkKey == "" || rec.NodeID != peer {
		t.Fatalf("设备表记录异常: ok=%v got=%+v rec=%+v", ok, got, rec)
	}
	wantLK := DeriveDeviceLinkKey(session, c.id.id, peer)
	if got.LinkKey != hex.EncodeToString(wantLK[:]) {
		t.Fatal("链路密钥未按 PAKE 会话派生")
	}
	raw, _ := os.ReadFile(DefaultAuditLogPath(devPath))
	if !strings.Contains(string(raw), `"event":"device_trusted"`) {
		t.Fatalf("缺少 device_trusted 审计: %s", raw)
	}
}

func TestDeviceStoreCorruptFailClosed(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte("{not json"), 0o600)
	if _, err := OpenDeviceStore(bad); err == nil {
		t.Fatal("损坏 JSON 应报错")
	}
	if _, err := DeviceRevokedAt(bad, testNodeID("X")); err == nil {
		t.Fatal("DeviceRevokedAt 对损坏表应 fail-closed 报错")
	}
	high := filepath.Join(dir, "high.json")
	_ = os.WriteFile(high, []byte(`{"version":99,"devices":[]}`), 0o600)
	if _, err := OpenDeviceStore(high); err == nil {
		t.Fatal("高版本设备表应拒")
	}
	missing := filepath.Join(dir, "missing.json")
	if revoked, err := DeviceRevokedAt(missing, testNodeID("X")); err != nil || revoked {
		t.Fatalf("缺失表应按未撤销处理: revoked=%v err=%v", revoked, err)
	}
}

// TestDeviceStoreConcurrentTOCTOU 并发 Trust/Revoke/Snapshot/Open 读：-race 下
// 无数据竞争、磁盘文件始终可解析（原子替换），最终状态自洽。
func TestDeviceStoreConcurrentTOCTOU(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "devices.json")
	st, err := OpenDeviceStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 4)
	for i := range ids {
		ids[i] = testNodeID(fmt.Sprintf("T%d", i))
	}
	link := bytes.Repeat([]byte{9}, 32)
	var wg sync.WaitGroup
	// 并发写者：交替 Trust/Revoke
	for _, id := range ids {
		id := id
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_, _ = st.Trust(id, "dev", link)
				_, _ = st.Revoke(id, "race")
			}
		}()
	}
	// 并发读者：快照/Get + 持续重开文件校验 JSON 原子性
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				_ = st.Snapshot()
				_, _ = st.Get(ids[0])
				if s2, err := OpenDeviceStore(path); err != nil {
					t.Errorf("并发读取设备表失败: %v", err)
					return
				} else {
					_ = s2.Snapshot()
				}
			}
		}()
	}
	wg.Wait()
	// 最终磁盘状态可解析且与内存一致
	final, err := OpenDeviceStore(path)
	if err != nil {
		t.Fatalf("最终设备表损坏: %v", err)
	}
	if len(final.Snapshot()) != len(st.Snapshot()) {
		t.Fatalf("磁盘/内存条目数不一致: disk=%d mem=%d", len(final.Snapshot()), len(st.Snapshot()))
	}
}

func TestAuditAppend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	id := testNodeID("audit")
	if err := AppendAudit(path, AuditEvent{Event: "device_trusted", NodeID: id, Detail: "short=x"}); err != nil {
		t.Fatal(err)
	}
	if err := AppendAudit(path, AuditEvent{Event: "device_revoked", NodeID: id, Detail: "lost"}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("审计应为 2 行, got %d: %s", len(lines), raw)
	}
	for i, ln := range lines {
		var ev AuditEvent
		if err := json.Unmarshal([]byte(ln), &ev); err != nil {
			t.Fatalf("第 %d 行 JSON 非法: %v", i, err)
		}
		if ev.Time.IsZero() || ev.Event == "" || ev.NodeID != id {
			t.Fatalf("审计事件异常: %+v", ev)
		}
	}
	if fi, err := os.Stat(path); err != nil {
		t.Fatal(err)
	} else if fi.Mode().Perm() != 0o600 {
		t.Fatalf("审计文件权限应为 0600, got %o", fi.Mode().Perm())
	}
	if err := AppendAudit(path, AuditEvent{}); err == nil {
		t.Fatal("缺少 event 应拒")
	}
}

func TestDeriveDeviceLinkKeySymmetric(t *testing.T) {
	a, b := testNodeID("A"), testNodeID("B")
	session := bytes.Repeat([]byte{42}, 32)
	k1 := DeriveDeviceLinkKey(session, a, b)
	k2 := DeriveDeviceLinkKey(session, b, a)
	if k1 != k2 {
		t.Fatal("双方派生链路密钥应一致（与 node_id 顺序无关）")
	}
	if k3 := DeriveDeviceLinkKey(session, a, testNodeID("C")); k3 == k1 {
		t.Fatal("不同对端应派生不同链路密钥")
	}
	other := bytes.Repeat([]byte{43}, 32)
	if k4 := DeriveDeviceLinkKey(other, a, b); k4 == k1 {
		t.Fatal("不同会话应派生不同链路密钥")
	}
}

// TestRevocationGateAndLastPeer P1：PAKE 后记录对端身份/链路密钥；撤销设备被 gate 拒绝。
func TestRevocationGateAndLastPeer(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	sendKey := filepath.Join(dir, "send.key")
	recvKey := filepath.Join(dir, "recv.key")
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	srcDir, recvDir := t.TempDir(), t.TempDir()
	src := randomFile(t, srcDir, "dev.bin", 2048)
	so := testOpts(f, "dev-send")
	so.NodeKeyPath = sendKey
	sendPeer := make(chan string, 1)
	so.OnPeer = func(id string) { sendPeer <- id }
	ro := testOpts(f, "dev-recv")
	ro.NodeKeyPath = recvKey
	recvPeer := make(chan string, 1)
	ro.OnPeer = func(id string) { recvPeer <- id }
	sendErr := make(chan error, 1)
	var sender *Client
	go func() {
		c, err := New(so)
		if err != nil {
			sendErr <- err
			return
		}
		sender = c
		_, err = c.Send([]string{src}, code)
		sendErr <- err
	}()
	waitForAnnounce(t, f.base, code)
	rc, err := New(ro)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rc.Receive(code, recvDir); err != nil {
		t.Fatalf("接收: %v", err)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("发送: %v", err)
	}
	if sender == nil {
		t.Fatal("sender 未记录")
	}
	// 双方各自记录对端 node_id 与同一链路密钥
	sid, slk, sok := sender.LastPeer()
	rid, rlk, rok := rc.LastPeer()
	if !sok || !rok {
		t.Fatalf("LastPeer 未记录: send=%v recv=%v", sok, rok)
	}
	if sid != rc.id.id || rid != sender.id.id {
		t.Fatalf("对端 node_id 不符: send→%s recv→%s", sid, rid)
	}
	if slk != rlk {
		t.Fatal("双方派生的长期链路密钥不一致")
	}
	// OnPeer 在 PAKE 身份核对后回调双方各自对端 node_id（早于传输完成）
	select {
	case got := <-sendPeer:
		if got != rc.id.id {
			t.Fatalf("发送侧 OnPeer=%s want %s", got, rc.id.id)
		}
	case <-time.After(time.Second):
		t.Fatal("发送侧 OnPeer 未回调")
	}
	select {
	case got := <-recvPeer:
		if got != sender.id.id {
			t.Fatalf("接收侧 OnPeer=%s want %s", got, sender.id.id)
		}
	case <-time.After(time.Second):
		t.Fatal("接收侧 OnPeer 未回调")
	}

	// 撤销接收方 → 发送方 gate 拒绝
	devPath := ResolveDeviceStorePath(sendKey)
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Revoke(rc.id.id, "test-revoke"); err != nil {
		t.Fatal(err)
	}
	check := sender
	if err := check.checkPeerRevoked(rc.id.id); err == nil || !strings.Contains(err.Error(), "设备已撤销") {
		t.Fatalf("撤销设备应被 gate 拒绝, got %v", err)
	}
	// 未撤销设备放行
	if err := check.checkPeerRevoked(sender.id.id); err != nil {
		t.Fatalf("未撤销设备应放行: %v", err)
	}
}

// TestRevokedPeerRejectedE2E 端到端：对端 node_id 在设备表被撤销后，新会话
// 在配对门被可读拒绝（gate fresh 读盘，无需重启客户端）。
func TestRevokedPeerRejectedE2E(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	sendKey := filepath.Join(dir, "send.key")
	recvKey := filepath.Join(dir, "recv.key")
	// 先确定接收方 node_id 并预写撤销墓碑
	rid, err := newNodeIdentity(recvKey)
	if err != nil {
		t.Fatal(err)
	}
	devPath := filepath.Join(dir, "devices.json")
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Revoke(rid.id, "pre-revoked"); err != nil {
		t.Fatal(err)
	}
	code, _ := GenerateCode()
	src := randomFile(t, t.TempDir(), "blocked.bin", 512)
	so := testOpts(f, "revoked-send")
	so.NodeKeyPath = sendKey
	so.DevicesPath = devPath
	ro := testOpts(f, "revoked-recv")
	ro.NodeKeyPath = recvKey
	ro.DevicesPath = devPath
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
	if _, err := rc.Receive(code, t.TempDir()); err == nil {
		t.Fatal("撤销设备端到端应被拒（对端应收到错误）")
	}
	select {
	case err := <-sendErr:
		if err == nil || !strings.Contains(err.Error(), "设备已撤销") {
			t.Fatalf("发送方 gate 应返回可读的撤销错误: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("发送方未在 10s 内返回")
	}
}
