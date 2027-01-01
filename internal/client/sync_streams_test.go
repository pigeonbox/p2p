package client

// v0.49 同步块并行段流测试：协商（双方宣告取小值）、并行收敛（多文件分区）、
// 禁用开关回退（恒单流）、中继路径不变（无段流工厂即顺序）。
// 段流仅直连 QUIC 存在——复用 soak 同款「开打洞走真 QUIC 直连」测试客户端。

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/wire"
)

func newQuicSyncTestClient(t *testing.T, f *fixture, dir string, disableStreams bool) *Client {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	opt := testOpts(f, filepath.Base(dir))
	opt.NodeKeyPath = filepath.Join(dir, "node.key")
	opt.DevicesPath = filepath.Join(dir, "devices.json")
	// 开打洞走真 QUIC 直连（段流只在 direct 承载存在；中继单管道自动顺序）
	opt.DisablePunch = false
	opt.DisableUpgrade = true
	opt.BeaconDisabled = true
	opt.DisableSyncStreams = disableStreams
	c, err := New(opt)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func TestSyncBlockStreamsParallelConverges(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	ca := newQuicSyncTestClient(t, f, filepath.Join(dir, "a"), false)
	cb := newQuicSyncTestClient(t, f, filepath.Join(dir, "b"), false)
	trustBothSyncClients(t, ca, cb)

	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// 6 个文件 × 多块（BlockSize 4096）⇒ 并行路径生效（len(files)>1）
	const files = 6
	for i := 0; i < files; i++ {
		name := filepath.Join(rootA, "big"+string(rune('a'+i))+".bin")
		if err := os.WriteFile(name, syncTestBytes(4096*3, byte(i+1)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	aRes, bRes := runTrustedSyncOnce(t, ca, cb, rootA, rootB)
	var st *SyncFolderTransferStats
	for _, r := range []*SyncFileSessionResult{aRes, bRes} {
		if r != nil && len(r.Folders) == 1 && r.Folders[0].FilesUpdated == files {
			st = &r.Folders[0]
		}
	}
	if st == nil {
		t.Fatalf("无拉方结果/统计缺失: A=%+v B=%+v", aRes.Folders, bRes.Folders)
	}
	if st.Streams < 2 {
		t.Fatalf("并行段流未生效: Streams=%d", st.Streams)
	}
	if st.BlocksReceived <= 0 {
		t.Fatalf("并行拉取统计异常: %+v", st)
	}
	for i := 0; i < files; i++ {
		want, _ := os.ReadFile(filepath.Join(rootA, "big"+string(rune('a'+i))+".bin"))
		got, err := os.ReadFile(filepath.Join(rootB, "big"+string(rune('a'+i))+".bin"))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("B 侧文件未收敛: %d err=%v", i, err)
		}
	}
}

func TestSyncBlockStreamsDisabledFallsBackSequential(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	ca := newQuicSyncTestClient(t, f, filepath.Join(dir, "a"), true) // A 禁用
	cb := newQuicSyncTestClient(t, f, filepath.Join(dir, "b"), false)
	trustBothSyncClients(t, ca, cb)

	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		if err := os.WriteFile(filepath.Join(rootA, "f"+string(rune('a'+i))+".bin"), syncTestBytes(4096*2, byte(i+1)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	aRes, bRes := runTrustedSyncOnce(t, ca, cb, rootA, rootB)
	var st *SyncFolderTransferStats
	for _, r := range []*SyncFileSessionResult{aRes, bRes} {
		if r != nil && len(r.Folders) == 1 && r.Folders[0].FilesUpdated == 4 {
			st = &r.Folders[0]
		}
	}
	if st == nil {
		t.Fatalf("无拉方结果/统计缺失: A=%+v B=%+v", aRes.Folders, bRes.Folders)
	}
	if st.Streams != 1 {
		t.Fatalf("禁用侧应恒单流: %+v", st)
	}
	for i := 0; i < 4; i++ {
		want, _ := os.ReadFile(filepath.Join(rootA, "f"+string(rune('a'+i))+".bin"))
		got, err := os.ReadFile(filepath.Join(rootB, "f"+string(rune('a'+i))+".bin"))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("B 侧文件未收敛: %d err=%v", i, err)
		}
	}
}

// trustBothSyncClients 双侧互 --trust（同 32B 链路密钥）。
func trustBothSyncClients(t *testing.T, ca, cb *Client) {
	t.Helper()
	linkKey := make([]byte, 32)
	if _, err := rand.Read(linkKey); err != nil {
		t.Fatal(err)
	}
	trustSyncTestPeer(t, ca.opt.DevicesPath, cb.id.id, "设备B", linkKey)
	trustSyncTestPeer(t, cb.opt.DevicesPath, ca.id.id, "设备A", linkKey)
}

// runTrustedSyncOnce 双侧扫描落索引后并发 SyncWithPeer（folder=testSyncFolderID），
// 返回双侧结果；任一侧失败即 Fatal。拉方/供方由 node_id 大小决定，断言时取
// FilesUpdated 侧。
func runTrustedSyncOnce(t *testing.T, ca, cb *Client, rootA, rootB string) (aRes, bRes *SyncFileSessionResult) {
	t.Helper()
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
	deadline := time.After(45 * time.Second)
	var oa, ob syncOut
	select {
	case oa = <-chA:
	case <-deadline:
		t.Fatal("A 侧 45s 未返回")
	}
	select {
	case ob = <-chB:
	case <-deadline:
		t.Fatal("B 侧 45s 未返回")
	}
	if oa.err != nil || ob.err != nil {
		t.Fatalf("同步失败: A=%v B=%v", oa.err, ob.err)
	}
	return oa.res, ob.res
}

func TestSyncBlockStreamsNegotiation(t *testing.T) {
	if got := negotiatedSyncStreams(SyncSessionOptions{SegOpen: func(context.Context, int) (*wire.Conn, error) { return nil, nil }, SegAccept: func(context.Context, int) (*wire.Conn, error) { return nil, nil }}, 4); got != 4 {
		t.Fatalf("双方宣告应取小值: got=%d want=4", got)
	}
	if got := negotiatedSyncStreams(SyncSessionOptions{SegOpen: func(context.Context, int) (*wire.Conn, error) { return nil, nil }, SegAccept: func(context.Context, int) (*wire.Conn, error) { return nil, nil }, DisableSyncStreams: true}, syncMaxBlockStreams); got != 1 {
		t.Fatalf("显式禁用应恒 1: got=%d", got)
	}
	if got := negotiatedSyncStreams(SyncSessionOptions{}, 8); got != 1 {
		t.Fatalf("无段流工厂应恒 1: got=%d", got)
	}
	if got := negotiatedSyncStreams(SyncSessionOptions{SegOpen: func(context.Context, int) (*wire.Conn, error) { return nil, nil }, SegAccept: func(context.Context, int) (*wire.Conn, error) { return nil, nil }}, 0); got != 1 {
		t.Fatalf("对端未宣告（旧端）应恒 1: got=%d", got)
	}
}

// TestSyncBlockStreamsThroughput 吞吐压测（env PB_P2P_SYNC_BENCH=1 才跑；CI 默认跳过）：
// 同一工作负载（16 文件 × 4MiB，loopback QUIC 直连）对比 单流顺序 vs 并行段流 的
// 端到端同步耗时与 MB/s。结果进 docs/WIRE-V6 §10 与 PR 描述。
func TestSyncBlockStreamsThroughput(t *testing.T) {
	if os.Getenv("PB_P2P_SYNC_BENCH") == "" {
		t.Skip("设 PB_P2P_SYNC_BENCH=1 启用吞吐压测")
	}
	const files, fileLen = 16, 4 << 20
	mk := func(disable bool) time.Duration {
		f := newFixture(t, true)
		dir := t.TempDir()
		ca := newQuicSyncTestClient(t, f, filepath.Join(dir, "a"), disable)
		cb := newQuicSyncTestClient(t, f, filepath.Join(dir, "b"), disable)
		trustBothSyncClients(t, ca, cb)
		rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
		for _, r := range []string{rootA, rootB} {
			if err := os.MkdirAll(r, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < files; i++ {
			name := filepath.Join(rootA, "bench"+strconv.Itoa(i)+".bin")
			if err := os.WriteFile(name, syncTestBytes(fileLen, byte(i%251+1)), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		start := time.Now()
		aRes, bRes := runTrustedSyncOnce(t, ca, cb, rootA, rootB)
		_ = aRes
		_ = bRes
		return time.Since(start)
	}
	single := mk(true)
	parallel := mk(false)
	total := int64(files * fileLen)
	t.Logf("单流顺序:   %v (%.1f MB/s)", single, float64(total)/single.Seconds()/(1<<20))
	t.Logf("并行段流:   %v (%.1f MB/s)", parallel, float64(total)/parallel.Seconds()/(1<<20))
}

// TestNotifySyncPeerAborted #177：会话失败侧 best-effort 告知对端可读中止原因——
// 对端 serve 循环收 MsgSyncError 应得「对端中止: <原因>」而非裸 0x0；超长原因截断。
func TestNotifySyncPeerAborted(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	type acceptedConn struct {
		c net.Conn
	}
	acc := make(chan acceptedConn, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr == nil {
			acc <- acceptedConn{c}
		}
	}()
	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cli.Close() }()
	server := <-acc
	defer func() { _ = server.c.Close() }()

	key := [32]byte{9}
	sender, err := wire.New(cli, key, true)
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := wire.New(server.c, key, false)
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("炸", 400) // 800+ 字节，超 300 截断
	peerClosed := make(chan struct{})
	done := make(chan struct{})
	go func() {
		notifySyncPeerAborted(sender, peerClosed, fmt.Errorf("同步失败: %s", long))
		close(done)
	}()
	typ, body, rerr := receiver.ReadMsgWithDeadline(5 * time.Second)
	if rerr != nil {
		t.Fatalf("对端未收到中止帧: %v", rerr)
	}
	if typ != wire.MsgSyncError {
		t.Fatalf("帧类型应 MsgSyncError: %d", typ)
	}
	var se SyncError
	if jerr := json.Unmarshal(body, &se); jerr != nil {
		t.Fatal(jerr)
	}
	if se.Code != "peer_aborted" || !strings.Contains(se.Message, "对端中止") || len(se.Message) > 400 {
		t.Fatalf("中止帧内容异常: code=%s len=%d", se.Code, len(se.Message))
	}
	if !strings.Contains(se.Message, "同步失败") {
		t.Fatalf("中止帧应携带可读原因: %q", se.Message[:80])
	}
	// 投递时序：notify 必须等对端关闭信号才返回（中止帧先于拆除投递）
	select {
	case <-done:
		t.Fatal("notify 在对端关闭信号前返回（投递竞速未修）")
	case <-time.After(200 * time.Millisecond):
	}
	close(peerClosed)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("关闭信号后 notify 未返回")
	}
	// nil 安全
	notifySyncPeerAborted(nil, nil, fmt.Errorf("x"))
	notifySyncPeerAborted(sender, nil, nil)
}

// TestSyncCycleScanApplyRaceRetry #176：扫描-写入竞态导致应用失败时立即重扫
// （第二次成功）；连续两次失败仍 fail-closed；注入扫描失败不重试直接上抛。
func TestSyncCycleScanApplyRaceRetry(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	prefix := strings.Repeat("a", 16)
	idx, err := OpenFolderIndex(filepath.Join(dir, "devices.json"), testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	orig := syncCycleScanOnce
	t.Cleanup(func() { syncCycleScanOnce = orig })

	realScanApply := syncCycleScanOnce
	attempts := 0
	syncCycleScanOnce = func(idx *FolderIndex, prefix, root string) (SyncScanUpdateResult, error) {
		attempts++
		if attempts == 1 {
			// 模拟竞态：应用阶段一致性失败（块表覆盖 ≠ 文件大小同类的拦截）
			return SyncScanUpdateResult{}, fmt.Errorf(`更新同步索引: 同步条目 "x" 块表覆盖 100 ≠ 文件大小 67`)
		}
		return realScanApply(idx, prefix, root)
	}
	res, err := syncCycleScanApply(idx, prefix, root, func(error) {})
	if err != nil || res.Added != 1 {
		t.Fatalf("竞态重扫应成功: res=%+v err=%v", res, err)
	}
	if attempts != 2 {
		t.Fatalf("应恰好重扫一次: attempts=%d", attempts)
	}
	// 连续两次失败 → fail-closed
	attempts = 0
	syncCycleScanOnce = func(*FolderIndex, string, string) (SyncScanUpdateResult, error) {
		attempts++
		return SyncScanUpdateResult{}, fmt.Errorf("更新同步索引: 持续失败")
	}
	if _, err := syncCycleScanApply(idx, prefix, root, nil); err == nil || attempts != 2 {
		t.Fatalf("两次失败应上抛: err=%v attempts=%d", err, attempts)
	}
}
