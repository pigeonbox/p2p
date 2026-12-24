package client

import (
	"bytes"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDeriveSyncRendezvousCode(t *testing.T) {
	idA, idB := testSyncNodeID('a'), testSyncNodeID('b')
	key1 := bytes.Repeat([]byte{1}, 32)
	key2 := bytes.Repeat([]byte{2}, 32)

	c1, err := DeriveSyncRendezvousCode(key1, idA, idB)
	if err != nil {
		t.Fatalf("派生失败: %v", err)
	}
	if len(c1) != 64 {
		t.Fatalf("口令长度应为 64 hex, got %d", len(c1))
	}
	c2, err := DeriveSyncRendezvousCode(key1, idB, idA)
	if err != nil || c2 != c1 {
		t.Fatalf("口令应双方对称: c1=%q c2=%q err=%v", c1, c2, err)
	}
	if c3, _ := DeriveSyncRendezvousCode(key2, idA, idB); c3 == c1 {
		t.Fatal("不同 link key 应派生不同口令")
	}
	if c4, _ := DeriveSyncRendezvousCode(key1, idA, testSyncNodeID('c')); c4 == c1 {
		t.Fatal("不同对端应派生不同口令")
	}
	if _, err := DeriveSyncRendezvousCode(key1[:31], idA, idB); err == nil {
		t.Fatal("非 32B 链路密钥应拒")
	}
	if _, err := DeriveSyncRendezvousCode(key1, "bad", idB); err == nil {
		t.Fatal("非法 node_id 应拒")
	}
	if _, err := DeriveSyncRendezvousCode(key1, idA, idA); err == nil {
		t.Fatal("自配对应拒")
	}
}

func newTrustedSyncTestClient(t *testing.T, f *fixture, dir string) *Client {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	opt := testOpts(f, filepath.Base(dir))
	opt.NodeKeyPath = filepath.Join(dir, "node.key")
	opt.DevicesPath = filepath.Join(dir, "devices.json")
	opt.DisablePunch = true
	opt.DisableUpgrade = true
	opt.BeaconDisabled = true
	c, err := New(opt)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func trustSyncTestPeer(t *testing.T, devicesPath, peerID, name string, linkKey []byte) {
	t.Helper()
	st, err := OpenDeviceStore(devicesPath)
	if err != nil {
		t.Fatalf("打开设备表: %v", err)
	}
	if _, err := st.Trust(peerID, name, linkKey); err != nil {
		t.Fatalf("写入信任: %v", err)
	}
}

func TestSyncWithPeerTrustedEndToEnd(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	ca := newTrustedSyncTestClient(t, f, filepath.Join(dir, "a"))
	cb := newTrustedSyncTestClient(t, f, filepath.Join(dir, "b"))
	linkKey := make([]byte, 32)
	if _, err := rand.Read(linkKey); err != nil {
		t.Fatal(err)
	}
	trustSyncTestPeer(t, ca.opt.DevicesPath, cb.id.id, "设备B", linkKey)
	trustSyncTestPeer(t, cb.opt.DevicesPath, ca.id.id, "设备A", linkKey)

	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string][]byte{
		"alpha.txt":    syncTestBytes(10000, 1),
		"dir/beta.bin": syncTestBytes(32768, 2),
		"empty.dat":    {},
	}
	for name, content := range files {
		p := filepath.Join(rootA, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	prefixA, err := DevicePrefixFromNodeID(ca.id.id)
	if err != nil {
		t.Fatal(err)
	}
	scanned, err := ScanFolder(rootA, SyncScanOptions{DevicePrefix: prefixA, BlockSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	idxA, err := OpenFolderIndex(ca.opt.DevicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	if upd, err := idxA.UpdateFromScan(prefixA, scanned); err != nil || upd.Added != 3 {
		t.Fatalf("UpdateFromScan: %+v err=%v", upd, err)
	}
	idxB, err := OpenFolderIndex(cb.opt.DevicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}

	type syncOut struct {
		res *SyncFileSessionResult
		err error
	}
	chA, chB := make(chan syncOut, 1), make(chan syncOut, 1)
	go func() {
		res, err := ca.SyncWithPeer(cb.id.id, testSyncFolderID, idxA, rootA)
		chA <- syncOut{res, err}
	}()
	go func() {
		res, err := cb.SyncWithPeer(ca.id.id, testSyncFolderID, idxB, rootB)
		chB <- syncOut{res, err}
	}()
	deadline := time.After(30 * time.Second)
	var oa, ob syncOut
	select {
	case oa = <-chA:
	case <-deadline:
		t.Fatal("可信同步 A 侧 30s 未返回")
	}
	select {
	case ob = <-chB:
	case <-deadline:
		t.Fatal("可信同步 B 侧 30s 未返回")
	}
	if oa.err != nil || ob.err != nil {
		t.Fatalf("可信同步失败: A=%v B=%v", oa.err, ob.err)
	}
	if oa.res == nil || ob.res == nil || oa.res.Index == nil || ob.res.Index == nil {
		t.Fatalf("结果缺失: A=%+v B=%+v", oa.res, ob.res)
	}
	if oa.res.Index.PeerNodeID != cb.id.id || ob.res.Index.PeerNodeID != ca.id.id {
		t.Fatalf("对端身份记录异常: A=%s B=%s", oa.res.Index.PeerNodeID, ob.res.Index.PeerNodeID)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.IndexID() != idxB.IndexID() {
		t.Fatalf("索引未收敛:\nA=%+v\nB=%+v", idxA.Snapshot(), idxB.Snapshot())
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(rootB, filepath.FromSlash(name)))
		if err != nil {
			t.Fatalf("B 缺文件 %s: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("B 文件内容不符: %s (%d vs %d)", name, len(got), len(want))
		}
	}
	total := int64(len(files["alpha.txt"]) + len(files["dir/beta.bin"]))
	if len(ob.res.Folders) != 1 || len(oa.res.Folders) != 1 {
		t.Fatalf("文件夹统计缺失: A=%+v B=%+v", oa.res.Folders, ob.res.Folders)
	}
	if ob.res.Folders[0].BytesReceived != total || oa.res.Folders[0].BytesServed != total {
		t.Fatalf("传输字节统计异常: A served=%d B recv=%d want=%d",
			oa.res.Folders[0].BytesServed, ob.res.Folders[0].BytesReceived, total)
	}
	if ob.res.Folders[0].FilesUpdated != 3 {
		t.Fatalf("B FilesUpdated=%d want 3", ob.res.Folders[0].FilesUpdated)
	}
	// 同步成功/失败写审计哈希链（A 记对端 B，B 记对端 A）
	for _, tc := range []struct{ devPath, peer string }{
		{ca.opt.DevicesPath, cb.id.id}, {cb.opt.DevicesPath, ca.id.id},
	} {
		auditPath := DefaultAuditLogPath(tc.devPath)
		evs := ReadAuditTail(auditPath, 20)
		found := false
		for _, ev := range evs {
			if ev.Event == "sync_completed" && ev.NodeID == tc.peer && strings.Contains(ev.Detail, "folder="+testSyncFolderID) {
				found = true
			}
		}
		if !found {
			t.Fatalf("审计缺少 sync_completed(%s): %+v", tc.peer[:8], evs)
		}
		if vr, verr := VerifyAuditFile(auditPath); verr != nil || !vr.OK {
			t.Fatalf("同步审计链校验失败: %+v err=%v", vr, verr)
		}
	}
}

func TestSyncWithPeerRejectsUntrustedAndRevoked(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	ca := newTrustedSyncTestClient(t, f, filepath.Join(dir, "a"))
	cb := newTrustedSyncTestClient(t, f, filepath.Join(dir, "b"))
	idxA, err := OpenFolderIndex(ca.opt.DevicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	rootA := filepath.Join(dir, "root-a")
	if err := os.MkdirAll(rootA, 0o755); err != nil {
		t.Fatal(err)
	}

	if _, err := ca.SyncWithPeer("bad", testSyncFolderID, idxA, rootA); err == nil {
		t.Fatal("非法对端 node_id 应拒")
	}
	if _, err := ca.SyncWithPeer(ca.id.id, testSyncFolderID, idxA, rootA); err == nil {
		t.Fatal("自配对应拒")
	}
	if _, err := ca.SyncWithPeer(cb.id.id, testSyncFolderID, nil, rootA); err == nil {
		t.Fatal("空索引应拒")
	}
	_, err = ca.SyncWithPeer(cb.id.id, testSyncFolderID, idxA, rootA)
	if err == nil || !strings.Contains(err.Error(), "未信任") {
		t.Fatalf("未信任设备应明确拒绝, got %v", err)
	}
	sawFailAudit := false
	for _, ev := range ReadAuditTail(DefaultAuditLogPath(ca.opt.DevicesPath), 20) {
		if ev.Event == "sync_failed" && ev.NodeID == cb.id.id {
			sawFailAudit = true
		}
	}
	if !sawFailAudit {
		t.Fatal("未信任同步失败应写 sync_failed 审计事件")
	}

	linkKey := bytes.Repeat([]byte{7}, 32)
	trustSyncTestPeer(t, ca.opt.DevicesPath, cb.id.id, "设备B", linkKey)
	st, err := OpenDeviceStore(ca.opt.DevicesPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Revoke(cb.id.id, "lost"); err != nil {
		t.Fatal(err)
	}
	_, err = ca.SyncWithPeer(cb.id.id, testSyncFolderID, idxA, rootA)
	if !errors.Is(err, ErrDeviceRevoked) {
		t.Fatalf("撤销设备应返回 ErrDeviceRevoked, got %v", err)
	}
}

// TestSyncWithPeerRepeatedRoundsNoTerminationRace p2p#164 回归：双端长驻连续会话
// 时，发起方（node_id 小者）曾因响应方写完末个 PullDone 即 CloseWithError(0) 而
// 周期性误报「同步服务帧接收: Application error 0x0 (remote)」（实验室 soak 实锤
// ~87% 周期假失败、数据仍收敛；单发一次性会话测试复现不了——竞速只在真实网络的
// 在途帧与 CONNECTION_CLOSE 赛跑输了才暴露，故本测试**开打洞走真 QUIC 直连**
// （回环 UDP，等价 soak 路径；fixture 中继路径无此竞速面）。修复后协议不变量是
// 「写 final 的一方（响应方）等对端先拆，读 final 的一方（发起方）读毕即拆」，
// 本测试以多轮（digest noop 快路径与变更轮交替，镜像 soak 每周期节奏）断言：
// **任何一轮双方都不允许出现假失败**。
func TestSyncWithPeerRepeatedRoundsNoTerminationRace(t *testing.T) {
	f := newFixture(t, true)
	newQuicSyncClient := func(dir string) *Client {
		t.Helper()
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		opt := testOpts(f, filepath.Base(dir))
		opt.NodeKeyPath = filepath.Join(dir, "node.key")
		opt.DevicesPath = filepath.Join(dir, "devices.json")
		// ⚠️ 不禁打洞：走真 QUIC 直连（回环 UDP）才有 #164 的在途帧竞速面
		opt.DisablePunch = false
		opt.DisableUpgrade = true
		opt.BeaconDisabled = true
		c, err := New(opt)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return c
	}
	dir := t.TempDir()
	ca := newQuicSyncClient(filepath.Join(dir, "a"))
	cb := newQuicSyncClient(filepath.Join(dir, "b"))
	linkKey := make([]byte, 32)
	if _, err := rand.Read(linkKey); err != nil {
		t.Fatal(err)
	}
	trustSyncTestPeer(t, ca.opt.DevicesPath, cb.id.id, "设备B", linkKey)
	trustSyncTestPeer(t, cb.opt.DevicesPath, ca.id.id, "设备A", linkKey)

	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	alpha := filepath.Join(rootA, "alpha.txt")
	if err := os.WriteFile(alpha, syncTestBytes(10000, 1), 0o644); err != nil {
		t.Fatal(err)
	}
	prefixA, err := DevicePrefixFromNodeID(ca.id.id)
	if err != nil {
		t.Fatal(err)
	}
	prefixB, err := DevicePrefixFromNodeID(cb.id.id)
	if err != nil {
		t.Fatal(err)
	}
	idxA, err := OpenFolderIndex(ca.opt.DevicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	idxB, err := OpenFolderIndex(cb.opt.DevicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}

	type syncOut struct {
		res *SyncFileSessionResult
		err error
	}
	const rounds = 12
	for i := 1; i <= rounds; i++ {
		if i%3 == 0 {
			// 变更轮：改 rootA 内容触发索引差异 + 块交换；其余轮走 digest noop 快路径
			if err := os.WriteFile(alpha, syncTestBytes(10000+i, byte(i)), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		// 镜像 soak 每周期节奏：双方先扫描落索引，再并发进入会话（node_id 小者公告发起）
		scanned, err := ScanFolder(rootA, SyncScanOptions{DevicePrefix: prefixA, BlockSize: 4096})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := idxA.UpdateFromScan(prefixA, scanned); err != nil {
			t.Fatal(err)
		}
		scannedB, err := ScanFolder(rootB, SyncScanOptions{DevicePrefix: prefixB, BlockSize: 4096})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := idxB.UpdateFromScan(prefixB, scannedB); err != nil {
			t.Fatal(err)
		}
		chA, chB := make(chan syncOut, 1), make(chan syncOut, 1)
		go func() {
			res, err := ca.SyncWithPeer(cb.id.id, testSyncFolderID, idxA, rootA)
			chA <- syncOut{res, err}
		}()
		go func() {
			res, err := cb.SyncWithPeer(ca.id.id, testSyncFolderID, idxB, rootB)
			chB <- syncOut{res, err}
		}()
		deadline := time.After(45 * time.Second)
		var oa, ob syncOut
		select {
		case oa = <-chA:
		case <-deadline:
			t.Fatalf("第 %d 轮 A 侧 45s 未返回", i)
		}
		select {
		case ob = <-chB:
		case <-deadline:
			t.Fatalf("第 %d 轮 B 侧 45s 未返回", i)
		}
		if oa.err != nil || ob.err != nil {
			t.Fatalf("第 %d/%d 轮出现假失败（#164 终止竞速回归）: A=%v B=%v", i, rounds, oa.err, ob.err)
		}
	}
	// 终态收敛：文件内容与索引快照一致
	want, err := os.ReadFile(alpha)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(rootB, "alpha.txt"))
	if err != nil {
		t.Fatalf("B 缺 alpha.txt: %v", err)
	}
	if !bytes.Equal(want, got) {
		t.Fatalf("B 文件内容未收敛: %d vs %d 字节", len(got), len(want))
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.IndexID() != idxB.IndexID() {
		t.Fatalf("索引未收敛:\nA=%+v\nB=%+v", idxA.Snapshot(), idxB.Snapshot())
	}
}
