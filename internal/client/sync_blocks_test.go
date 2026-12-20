package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/wire"
)

func syncTestBytes(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*31 + int(seed)*17 + 7) & 0xff)
	}
	return b
}

func buildSyncTestIndex(t *testing.T, devicesPath, folderID, root string, files map[string][]byte, blockSize int) *FolderIndex {
	t.Helper()
	idx := openTestIndex(t, devicesPath, folderID)
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, files[name], 0o644); err != nil {
			t.Fatal(err)
		}
		blocks, err := ComputeSyncBlocks(p, blockSize)
		if err != nil {
			t.Fatalf("ComputeSyncBlocks %s: %v", name, err)
		}
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := idx.UpsertWithBlocks(name, fi.Size(), fi.ModTime().UnixMilli(), blocks); err != nil {
			t.Fatalf("UpsertWithBlocks %s: %v", name, err)
		}
	}
	return idx
}

type syncFileOut struct {
	res *SyncFileSessionResult
	err error
}

func runSyncFilePair(t *testing.T, folderID string, idxA, idxB *FolderIndex, rootA, rootB string) (a, b *SyncFileSessionResult, errA, errB error) {
	t.Helper()
	key := [32]byte{89}
	snd, rcv := pipeXport(t, key)
	chA, chB := make(chan syncFileOut, 1), make(chan syncFileOut, 1)
	go func() {
		res, err := RunSyncFileSession(snd.ctrl, SyncSessionOptions{
			NodeID: testSyncNodeID('a'), PeerNodeID: testSyncNodeID('b'), Client: "test-a",
			Folders: map[string]*FolderIndex{folderID: idxA},
		}, map[string]string{folderID: rootA})
		chA <- syncFileOut{res, err}
	}()
	go func() {
		res, err := RunSyncFileSession(rcv.ctrl, SyncSessionOptions{
			NodeID: testSyncNodeID('b'), PeerNodeID: testSyncNodeID('a'), Client: "test-b",
			Folders: map[string]*FolderIndex{folderID: idxB},
		}, map[string]string{folderID: rootB})
		chB <- syncFileOut{res, err}
	}()
	deadline := time.After(20 * time.Second)
	var oa, ob syncFileOut
	select {
	case oa = <-chA:
	case <-deadline:
		t.Fatal("同步文件会话 A 侧 20s 未返回")
	}
	select {
	case ob = <-chB:
	case <-deadline:
		t.Fatal("同步文件会话 B 侧 20s 未返回")
	}
	return oa.res, ob.res, oa.err, ob.err
}

// TestSyncBlockTransferConvergence 索引交换 + 块交换双端收敛：文件（含空文件/子目录）
// 从 A 完整同步到空 B；B 索引采纳 A 的块表，落盘内容一致。
func TestSyncBlockTransferConvergence(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{
		"alpha.txt":    syncTestBytes(10000, 1),
		"dir/beta.bin": syncTestBytes(32768, 2),
		"empty.dat":    {},
	}, 4096)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)

	resA, resB, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA != nil || errB != nil {
		t.Fatalf("同步失败: a=%v b=%v", errA, errB)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.IndexID() != idxB.IndexID() {
		t.Fatalf("索引未收敛:\nA=%+v\nB=%+v", idxA.Snapshot(), idxB.Snapshot())
	}
	for _, name := range []string{"alpha.txt", "dir/beta.bin", "empty.dat"} {
		got, err := os.ReadFile(filepath.Join(rootB, filepath.FromSlash(name)))
		if err != nil {
			t.Fatalf("B 缺文件 %s: %v", name, err)
		}
		want, _ := os.ReadFile(filepath.Join(rootA, filepath.FromSlash(name)))
		if !bytes.Equal(got, want) {
			t.Fatalf("B 文件内容不符: %s (%d vs %d)", name, len(got), len(want))
		}
	}
	total := int64(10000 + 32768)
	if resB.Folders[0].BytesReceived != total || resA.Folders[0].BytesServed != total {
		t.Fatalf("传输字节统计异常: A served=%d B recv=%d want=%d", resA.Folders[0].BytesServed, resB.Folders[0].BytesReceived, total)
	}
	if resB.Folders[0].FilesUpdated != 3 {
		t.Fatalf("B FilesUpdated=%d want 3", resB.Folders[0].FilesUpdated)
	}

	// 反向增量：B 新增文件（带块表）→ 增量索引同步 + A 拉取
	newContent := syncTestBytes(15000, 9)
	newPath := filepath.Join(rootB, "from-b.bin")
	if err := os.WriteFile(newPath, newContent, 0o644); err != nil {
		t.Fatal(err)
	}
	nb, err := ComputeSyncBlocks(newPath, 4096)
	if err != nil {
		t.Fatal(err)
	}
	nfi, _ := os.Stat(newPath)
	if _, err := idxB.UpsertWithBlocks("from-b.bin", nfi.Size(), nfi.ModTime().UnixMilli(), nb); err != nil {
		t.Fatal(err)
	}
	resA2, resB2, errA2, errB2 := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA2 != nil || errB2 != nil {
		t.Fatalf("反向增量同步失败: a=%v b=%v", errA2, errB2)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) {
		t.Fatal("反向增量索引未收敛")
	}
	gotNew, err := os.ReadFile(filepath.Join(rootA, "from-b.bin"))
	if err != nil || !bytes.Equal(gotNew, newContent) {
		t.Fatalf("A 未拉取 B 新增文件: err=%v len=%d", err, len(gotNew))
	}
	if resA2.Folders[0].BytesReceived != int64(len(newContent)) || resB2.Folders[0].BytesServed != int64(len(newContent)) {
		t.Fatalf("反向块统计异常: A recv=%d B served=%d want=%d", resA2.Folders[0].BytesReceived, resB2.Folders[0].BytesServed, len(newContent))
	}
}

// TestSyncBlockMultiChunk 单块 >256KiB 分多帧 MsgSyncBlock 传输并校验还原。
func TestSyncBlockMultiChunk(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	content := syncTestBytes(600<<10, 11)
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{"big.bin": content}, 600<<10)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	resA, resB, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA != nil || errB != nil {
		t.Fatalf("大块同步失败: a=%v b=%v", errA, errB)
	}
	got, err := os.ReadFile(filepath.Join(rootB, "big.bin"))
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("大块落盘不符: err=%v len=%d", err, len(got))
	}
	if resB.Folders[0].BytesReceived != int64(len(content)) || resA.Folders[0].BytesServed != int64(len(content)) {
		t.Fatalf("大块统计异常: A served=%d B recv=%d", resA.Folders[0].BytesServed, resB.Folders[0].BytesReceived)
	}
}

// TestSyncBlockRepairsCorruptBlockOnly 本地已有文件仅一块损坏 ⇒ 只重传该块
// （BytesReceived == 单块大小 < 全量），修复后内容一致。
func TestSyncBlockRepairsCorruptBlockOnly(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	content := syncTestBytes(8*4096, 3)
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{"data.bin": content}, 4096)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	if _, _, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB); errA != nil || errB != nil {
		t.Fatalf("首次同步失败: a=%v b=%v", errA, errB)
	}
	// 损坏 B 侧第 3 块一个字节
	bPath := filepath.Join(rootB, "data.bin")
	f, err := os.OpenFile(bPath, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	off := int64(3*4096 + 10)
	if _, err := f.WriteAt([]byte{content[off] ^ 0xff}, off); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	resA, resB, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA != nil || errB != nil {
		t.Fatalf("修复同步失败: a=%v b=%v", errA, errB)
	}
	if resB.Folders[0].BytesReceived != 4096 || resB.Folders[0].BlocksRequested != 1 || resB.Folders[0].FilesUpdated != 1 {
		t.Fatalf("应只重传损坏块: B stats=%+v", resB.Folders[0])
	}
	if resA.Folders[0].BytesServed != 4096 || resA.Folders[0].BlocksServed != 1 {
		t.Fatalf("提供方统计异常: A stats=%+v", resA.Folders[0])
	}
	got, _ := os.ReadFile(bPath)
	if !bytes.Equal(got, content) {
		t.Fatal("损坏文件未修复")
	}
	if _, err := os.Lstat(bPath + ".sync-part"); !os.IsNotExist(err) {
		t.Fatalf(".sync-part 应清理: %v", err)
	}
}

// TestSyncBlockResumeFromPartial .sync-part 半成品跨会话续传：只请求缺失块
// （重传字节 < 全量），完成后原子改名且清理 .sync-part。
func TestSyncBlockResumeFromPartial(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	content := syncTestBytes(8*4096, 4)
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{"resume.bin": content}, 4096)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	// 预置半成品：前 2 块完整 + 第 3 块前半（模拟上次中断）
	partPath := filepath.Join(rootB, "resume.bin.sync-part")
	if err := os.WriteFile(partPath, content[:2*4096+2048], 0o644); err != nil {
		t.Fatal(err)
	}
	resA, resB, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA != nil || errB != nil {
		t.Fatalf("续传同步失败: a=%v b=%v", errA, errB)
	}
	wantRecv := int64(6 * 4096)
	if resB.Folders[0].BytesReceived != wantRecv || resA.Folders[0].BytesServed != wantRecv {
		t.Fatalf("应只重传缺失 6 块(%d): A served=%d B recv=%d", wantRecv, resA.Folders[0].BytesServed, resB.Folders[0].BytesReceived)
	}
	if resB.Folders[0].BytesReceived >= int64(len(content)) {
		t.Fatalf("重传字节应小于全量: %d vs %d", resB.Folders[0].BytesReceived, len(content))
	}
	got, err := os.ReadFile(filepath.Join(rootB, "resume.bin"))
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("续传最终文件不符: err=%v len=%d", err, len(got))
	}
	if _, err := os.Lstat(partPath); !os.IsNotExist(err) {
		t.Fatalf(".sync-part 应已改名清理: %v", err)
	}
}

// TestSyncBlockSizeAndValidation 块大小 <2000 规则 / ComputeSyncBlocks / 块表校验。
func TestSyncBlockSizeAndValidation(t *testing.T) {
	const kib = 1 << 10
	cases := []struct {
		size int64
		want int
	}{
		{0, 128 * kib},
		{128 * kib, 128 * kib},
		{1999 * 128 * kib, 128 * kib},
		{2000 * 128 * kib, 256 * kib},
		{16 << 30, 16 << 20}, // 巨大文件封顶 16MiB
	}
	for _, tc := range cases {
		if got := ChooseSyncBlockSize(tc.size); got != tc.want {
			t.Errorf("ChooseSyncBlockSize(%d)=%d want %d", tc.size, got, tc.want)
		}
	}

	dir := t.TempDir()
	p := filepath.Join(dir, "f.bin")
	data := syncTestBytes(10000, 5)
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	blocks, err := ComputeSyncBlocks(p, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 3 || blocks[0].Size != 4096 || blocks[1].Size != 4096 || blocks[2].Size != 1808 {
		t.Fatalf("块表形态异常: %+v", blocks)
	}
	if blocks[2].Offset != 8192 || len(blocks[2].SHA256) != 64 {
		t.Fatalf("块偏移/hash 异常: %+v", blocks[2])
	}
	idx := openTestIndex(t, filepath.Join(dir, "devices.json"), testSyncFolderID)
	if _, err := idx.UpsertWithBlocks("f.bin", 10000, 1234, blocks); err != nil {
		t.Fatalf("UpsertWithBlocks: %v", err)
	}
	idx2 := openTestIndex(t, filepath.Join(dir, "devices.json"), testSyncFolderID)
	e, ok := idx2.Get("f.bin")
	if !ok || !reflect.DeepEqual(e.Blocks, blocks) {
		t.Fatalf("块表未持久化: %+v", e)
	}
	// 非法块表：gap / 坏 hash / 覆盖不符
	bad := [][]SyncBlock{
		{{Offset: 1, Size: 10, SHA256: strings.Repeat("0", 64)}},
		{{Offset: 0, Size: 10, SHA256: "zz"}},
		{{Offset: 0, Size: 9, SHA256: strings.Repeat("0", 64)}},
	}
	for i, bs := range bad {
		if _, err := idx.UpsertWithBlocks("bad.bin", 10, 1, bs); err == nil {
			t.Fatalf("非法块表 #%d 应拒: %+v", i, bs)
		}
	}
}

// TestSyncBlockMissingServerFile Fatal 错误双端可读返回且不挂死（提供方文件缺失）。
func TestSyncBlockMissingServerFile(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	content := syncTestBytes(8192, 6)
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{"gone.bin": content}, 4096)
	// 索引记录仍在，提供方文件被删（B 空；A 也缺文件 → B 尝试向 A 请求会报 file_missing）
	if err := os.Remove(filepath.Join(rootA, "gone.bin")); err != nil {
		t.Fatal(err)
	}
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	_, _, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA == nil || errB == nil {
		t.Fatalf("文件缺失应双端失败: a=%v b=%v", errA, errB)
	}
	msg := errA.Error() + " | " + errB.Error()
	if !strings.Contains(msg, "file_missing") {
		t.Fatalf("错误应含 file_missing: %s", msg)
	}
}

// TestSyncBlockCompression 双方 hello 均声明 block_compress 时可压缩块走 zstd：
// 落盘内容一致、统计线上字节小于逻辑字节、双方协商标记为 true。
func TestSyncBlockCompression(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	content := bytes.Repeat([]byte("0123456789abcdef"), 4096) // 64KiB 高可压缩
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{"doc.log": content}, 4096)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	resA, resB, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA != nil || errB != nil {
		t.Fatalf("压缩同步失败: a=%v b=%v", errA, errB)
	}
	if !resA.Index.PeerBlockCompress || !resB.Index.PeerBlockCompress {
		t.Fatalf("双方应协商启用块压缩: a=%v b=%v", resA.Index.PeerBlockCompress, resB.Index.PeerBlockCompress)
	}
	got, err := os.ReadFile(filepath.Join(rootB, "doc.log"))
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("压缩同步落盘不符: err=%v len=%d", err, len(got))
	}
	a, b := resA.Folders[0], resB.Folders[0]
	if a.BytesServed != int64(len(content)) || b.BytesReceived != int64(len(content)) {
		t.Fatalf("逻辑字节统计异常: served=%d recv=%d want=%d", a.BytesServed, b.BytesReceived, len(content))
	}
	if a.WireBytesServed <= 0 || a.WireBytesServed >= a.BytesServed {
		t.Fatalf("提供侧线上字节应小于逻辑字节: wire=%d raw=%d", a.WireBytesServed, a.BytesServed)
	}
	if b.WireBytesReceived != a.WireBytesServed {
		t.Fatalf("双端线上字节应一致: served=%d recv=%d", a.WireBytesServed, b.WireBytesReceived)
	}
}

// TestSyncBlockCompressionFallback 未协商/旧端仍走原始帧；未协商却收到压缩帧可读拒绝。
func TestSyncBlockCompressionFallback(t *testing.T) {
	dir := t.TempDir()
	rootA := filepath.Join(dir, "root-a")
	if err := os.MkdirAll(rootA, 0o755); err != nil {
		t.Fatal(err)
	}
	content := bytes.Repeat([]byte("abcdefgh"), 2048)
	idxA := buildSyncTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID, rootA, map[string][]byte{"raw.log": content}, 4096)
	entry, ok := idxA.Get("raw.log")
	if !ok || len(entry.Blocks) == 0 {
		t.Fatalf("测试索引缺块表: %+v", entry)
	}
	blk := entry.Blocks[0]
	drive := func(serveCompress bool) ([]byte, *SyncFolderTransferStats, error) {
		key := [32]byte{90}
		snd, rcv := pipeXport(t, key)
		stats := &SyncFolderTransferStats{FolderID: testSyncFolderID}
		done := make(chan error, 1)
		go func() {
			typ, body, err := snd.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
			if err != nil {
				done <- err
				return
			}
			if typ != wire.MsgSyncRequest {
				done <- fmt.Errorf("unexpected type %d", typ)
				return
			}
			var req SyncBlockRequest
			if err := json.Unmarshal(body, &req); err != nil {
				done <- err
				return
			}
			done <- serveOneBlock(snd.ctrl, testSyncFolderID, idxA, rootA, req, nil, stats, serveCompress)
		}()
		data, err := requestBlockFromPeer(rcv.ctrl, testSyncFolderID, "raw.log", blk, true, stats)
		if serveCompress && err != nil {
			// 客户端在未协商时拒绝读取压缩负载：关闭管道释放服务侧写协程。
			snd.cleanup()
			rcv.cleanup()
		}
		select {
		case serr := <-done:
			if serr != nil && err == nil {
				err = serr
			}
		case <-time.After(5 * time.Second):
			t.Fatal("块交换协程超时")
		}
		return data, stats, err
	}
	// 服务端不压缩（旧端）→ 客户端按原始帧接收，统计线上字节==逻辑字节。
	data, stats, err := drive(false)
	if err != nil || !bytes.Equal(data, content[blk.Offset:blk.Offset+blk.Size]) {
		t.Fatalf("原始帧回退失败: err=%v len=%d", err, len(data))
	}
	if stats.WireBytesServed != blk.Size {
		t.Fatalf("原始帧线上字节应等于块大小: %d != %d", stats.WireBytesServed, blk.Size)
	}
	// 服务端压缩但客户端未协商（用 compress=false 直接请求）→ 可读拒绝。
	key := [32]byte{91}
	snd, rcv := pipeXport(t, key)
	stats2 := &SyncFolderTransferStats{FolderID: testSyncFolderID}
	done := make(chan struct{})
	go func() {
		typ, body, err := snd.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
		if err == nil && typ == wire.MsgSyncRequest {
			var req SyncBlockRequest
			if json.Unmarshal(body, &req) == nil {
				_ = serveOneBlock(snd.ctrl, testSyncFolderID, idxA, rootA, req, nil, stats2, true)
			}
		}
		close(done)
	}()
	_, err = requestBlockFromPeer(rcv.ctrl, testSyncFolderID, "raw.log", blk, false, stats2)
	if err == nil || !strings.Contains(err.Error(), "未协商") {
		t.Fatalf("未协商压缩响应应拒绝: %v", err)
	}
	snd.cleanup()
	rcv.cleanup()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("拒绝压缩后服务协程未退出")
	}
}
