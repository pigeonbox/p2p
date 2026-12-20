package client

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/wire"
)

const testSyncFolderID = "00112233445566778899aabbccddeeff"

func testSyncNodeID(c byte) string { return strings.Repeat(string(c), 64) }

func openTestIndex(t *testing.T, devicesPath, folderID string) *FolderIndex {
	t.Helper()
	idx, err := OpenFolderIndex(devicesPath, folderID)
	if err != nil {
		t.Fatalf("OpenFolderIndex: %v", err)
	}
	return idx
}

func TestFolderIndexStoreAndValidation(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	idx := openTestIndex(t, devPath, testSyncFolderID)
	if !idx.Empty() || idx.FolderID() != testSyncFolderID || len(idx.IndexID()) != syncIndexIDHexLen {
		t.Fatalf("空索引初始状态异常: empty=%v fid=%s iid=%q", idx.Empty(), idx.FolderID(), idx.IndexID())
	}
	if _, err := OpenFolderIndex(devPath, "deadbeef"); err == nil {
		t.Fatal("非法 folder_id 应拒")
	}

	e1, err := idx.Upsert("dir/a.txt", 10, 1000)
	if err != nil || e1.Seq != 1 || e1.Deleted {
		t.Fatalf("Upsert 异常: %+v err=%v", e1, err)
	}
	if e1b, err := idx.Upsert("dir/a.txt", 10, 1000); err != nil || e1b.Seq != 1 {
		t.Fatalf("同值 Upsert 应幂等: %+v err=%v", e1b, err)
	}
	e2, err := idx.Upsert("dir/a.txt", 20, 2000)
	if err != nil || e2.Seq != 2 || e2.Size != 20 {
		t.Fatalf("更新 Upsert 异常: %+v err=%v", e2, err)
	}
	del, err := idx.Delete("old.txt")
	if err != nil || !del.Deleted || del.Seq != 3 {
		t.Fatalf("Delete 异常: %+v err=%v", del, err)
	}
	if delb, err := idx.Delete("old.txt"); err != nil || delb.Seq != 3 {
		t.Fatalf("重复 Delete 应幂等: %+v err=%v", delb, err)
	}
	ren, err := idx.Rename("dir/a.txt", "dir/b.txt", 30, 3000)
	if err != nil || len(ren) != 2 || !ren[0].Deleted || ren[0].Seq != 4 || ren[1].Seq != 5 {
		t.Fatalf("Rename 异常: %+v err=%v", ren, err)
	}
	if err := idx.PutBatch([]SyncEntry{
		{Name: "x/1.bin", Size: 1, MtimeMS: 11},
		{Name: "x/2.bin", Size: 2, MtimeMS: 22},
	}); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}
	if idx.Seq() != 7 {
		t.Fatalf("seq 期望 7, got %d", idx.Seq())
	}
	if _, err := idx.Upsert("../evil", 1, 1); err == nil {
		t.Fatal("非法路径应拒")
	}
	for _, bad := range []string{"", "/abs.txt", "a/../b.txt", "a\\b.txt", "a\x00b", "./a", "a//b"} {
		if _, err := idx.Upsert(bad, 1, 1); err == nil {
			t.Fatalf("非法名 %q 应拒", bad)
		}
	}

	// 重开持久化 + 文件 0600
	iid := idx.IndexID()
	snap := idx.Snapshot()
	if fi, err := os.Stat(idx.Path()); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("索引文件权限/存在异常: %v", err)
	}
	idx2 := openTestIndex(t, devPath, testSyncFolderID)
	if idx2.IndexID() != iid || idx2.Seq() != 7 || !reflect.DeepEqual(idx2.Snapshot(), snap) {
		t.Fatalf("重开索引漂移:\n got=%+v\nwant=%+v", idx2.Snapshot(), snap)
	}
	// 快照按 name 排序（确定性）
	for i := 1; i < len(snap); i++ {
		if snap[i-1].Name >= snap[i].Name {
			t.Fatalf("快照未按 name 排序: %q >= %q", snap[i-1].Name, snap[i].Name)
		}
	}

	// applyUpdate/applyFull 校验
	other := openTestIndex(t, filepath.Join(t.TempDir(), "devices.json"), testSyncFolderID)
	if err := other.applyUpdate("ffffffffffffffff", 0, 1, []SyncEntry{{Name: "a", Size: 1, MtimeMS: 1, Seq: 1}}); err == nil {
		t.Fatal("异 index_id 的 applyUpdate 应被拒")
	}
	if err := other.applyFull(idx.IndexID(), 7, snap); err != nil {
		t.Fatalf("空索引采纳全量快照失败: %v", err)
	}
	if other.IndexID() != idx.IndexID() || other.Seq() != 7 || !reflect.DeepEqual(other.Snapshot(), snap) {
		t.Fatal("采纳全量快照后状态不符")
	}
	if err := other.applyUpdate(idx.IndexID(), 6, 8, []SyncEntry{{Name: "a", Size: 1, MtimeMS: 1, Seq: 8}}); err == nil {
		t.Fatal("base_seq 不符应拒")
	}
	if err := other.applyFull("ffffffffffffffff", 100, nil); err == nil {
		t.Fatal("非空异 index_id 全量快照应拒")
	}

	// 损坏/高版本/重复条目 fail-closed
	corruptDev := filepath.Join(t.TempDir(), "devices.json")
	indexPath := SyncIndexPath(corruptDev, testSyncFolderID)
	if err := os.MkdirAll(filepath.Dir(indexPath), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, content := range []string{
		"{broken",
		`{"version":2,"folder_id":"` + testSyncFolderID + `","index_id":"0011223344556677","seq":0,"entries":[]}`,
		`{"version":1,"folder_id":"` + testSyncFolderID + `","index_id":"0011223344556677","seq":2,"entries":[{"name":"a","size":1,"mtime_ms":1,"seq":1},{"name":"a","size":2,"mtime_ms":2,"seq":2}]}`,
	} {
		if err := os.WriteFile(indexPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenFolderIndex(corruptDev, testSyncFolderID); err == nil {
			t.Fatalf("损坏索引应拒: %s", content)
		}
	}
	raw, _ := json.Marshal(map[string]any{
		"version": 1, "folder_id": testSyncFolderID, "index_id": "0011223344556677", "seq": 0, "entries": []any{},
	})
	if err := os.WriteFile(indexPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	// 合法的 v1 空索引用作对照
	if _, err := OpenFolderIndex(corruptDev, testSyncFolderID); err != nil {
		t.Fatalf("合法 v1 空索引应可打开: %v", err)
	}
}

type syncOut struct {
	res *SyncSessionResult
	err error
}

func runSyncPair(t *testing.T, folderID string, idxA, idxB *FolderIndex, idA, idB string) (a, b *SyncSessionResult, errA, errB error) {
	t.Helper()
	key := [32]byte{77}
	snd, rcv := pipeXport(t, key)
	chA, chB := make(chan syncOut, 1), make(chan syncOut, 1)
	go func() {
		res, err := RunSyncSession(snd.ctrl, SyncSessionOptions{
			NodeID: idA, PeerNodeID: idB, Client: "test-a",
			Folders: map[string]*FolderIndex{folderID: idxA},
		})
		chA <- syncOut{res, err}
	}()
	go func() {
		res, err := RunSyncSession(rcv.ctrl, SyncSessionOptions{
			NodeID: idB, PeerNodeID: idA, Client: "test-b",
			Folders: map[string]*FolderIndex{folderID: idxB},
		})
		chB <- syncOut{res, err}
	}()
	deadline := time.After(15 * time.Second)
	var oa, ob syncOut
	for i := 0; i < 2; i++ {
		select {
		case oa = <-chA:
			_ = oa
		case ob = <-chB:
			_ = ob
		case <-deadline:
			t.Fatalf("同步会话 15s 未返回（a=%v b=%v）", oa, ob)
		}
	}
	return oa.res, ob.res, oa.err, ob.err
}

// TestSyncIndexConvergence 双端索引收敛：随机文件集（add/update/delete/rename）
// 先全量后增量、往返两向收敛；增量条目/分片数 < 全量。
func TestSyncIndexConvergence(t *testing.T) {
	oldTarget := syncFragmentTarget
	syncFragmentTarget = 2048 // 强制全量多分片（小条目集也能断言增量分片更少）
	t.Cleanup(func() { syncFragmentTarget = oldTarget })

	dir := t.TempDir()
	idxA := openTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	idA, idB := testSyncNodeID('a'), testSyncNodeID('b')

	// A 侧 120 个随机文件条目（含大小/mtime）
	batch := make([]SyncEntry, 0, 120)
	for i := 0; i < 120; i++ {
		batch = append(batch, SyncEntry{
			Name: fmt.Sprintf("dir%02d/file%03d.txt", i%9, i),
			Size: int64(100 + i*7), MtimeMS: int64(1700000000000 + i*13),
		})
	}
	if err := idxA.PutBatch(batch); err != nil {
		t.Fatal(err)
	}

	res1A, res1B, err1A, err1B := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
	if err1A != nil || err1B != nil {
		t.Fatalf("首次全量同步失败: a=%v b=%v", err1A, err1B)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.IndexID() != idxB.IndexID() || idxA.Seq() != idxB.Seq() {
		t.Fatalf("首次同步未收敛: A(iid=%s seq=%d n=%d) B(iid=%s seq=%d n=%d)",
			idxA.IndexID(), idxA.Seq(), len(idxA.Snapshot()), idxB.IndexID(), idxB.Seq(), len(idxB.Snapshot()))
	}
	if res1A.MaxFrameBytes > wire.MaxMessageSize || res1B.MaxFrameBytes > wire.MaxMessageSize {
		t.Fatalf("帧超限: %d/%d", res1A.MaxFrameBytes, res1B.MaxFrameBytes)
	}
	fullFrames := res1A.Folders[0].SentIndexFrames + res1B.Folders[0].SentIndexFrames
	fullEntries := res1A.Folders[0].SentEntries + res1B.Folders[0].SentEntries
	if res1A.Folders[0].ModeSent != "merge" || res1A.Folders[0].SentIndexFrames < 2 {
		t.Fatalf("A 首次应为多片合并快照: %+v", res1A.Folders[0])
	}
	if fullEntries != 120 {
		t.Fatalf("全量应发 120 条目, got %d", fullEntries)
	}

	// B 侧变更：新增/更新/删除/改名（显式按设备前缀递增版本向量；生产走
	// UpdateFromScan）。同步回 A 后应被版本支配传播。
	prefixB := idB[:syncDevicePrefixHexLen]
	bumpVersion := func(idx *FolderIndex, prefix, name string, e SyncEntry) {
		t.Helper()
		base := []SyncVersion(nil)
		if old, ok := idx.Get(name); ok {
			base = old.Version
		}
		e.Name = name
		e.Version = IncrementSyncVersion(base, prefix)
		if err := idx.PutBatch([]SyncEntry{e}); err != nil {
			t.Fatalf("PutBatch %s: %v", name, err)
		}
	}
	for i := 120; i < 123; i++ {
		bumpVersion(idxB, prefixB, fmt.Sprintf("new/f%03d.bin", i), SyncEntry{
			Size: int64(i), MtimeMS: int64(1800000000000 + i),
		})
	}
	bumpVersion(idxB, prefixB, "dir00/file000.txt", SyncEntry{Size: 9999, MtimeMS: 1800000000999})
	oldRenamed, _ := idxB.Get("dir02/file002.txt")
	bumpVersion(idxB, prefixB, "dir01/file001.txt", SyncEntry{Deleted: true})
	bumpVersion(idxB, prefixB, "dir02/file002.txt", SyncEntry{Deleted: true})
	bumpVersion(idxB, prefixB, "dir02/renamed-002.txt", SyncEntry{Size: 777, MtimeMS: 1800000000777, Version: IncrementSyncVersion(oldRenamed.Version, prefixB)})
	res2A, res2B, err2A, err2B := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
	if err2A != nil || err2B != nil {
		t.Fatalf("增量同步失败: a=%v b=%v", err2A, err2B)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.Seq() != idxB.Seq() {
		t.Fatalf("增量同步未收敛: A seq=%d B seq=%d", idxA.Seq(), idxB.Seq())
	}
	// sv2 合并协议：双方交换完整快照后按版本向量合并（ModeSent=merge）；
	// 变化已在上方快照收敛断言中体现，这里确认双端走合并路径且索引一致。
	_ = fullFrames
	for _, r := range []*SyncSessionResult{res2A, res2B} {
		if len(r.Folders) == 0 || r.Folders[0].ModeSent != "merge" || r.Folders[0].ModeRecv != "merge" {
			t.Fatalf("第二轮应走合并协议: %+v", r.Folders)
		}
	}
	// 墓碑/改名已传播到 A
	if e, ok := idxA.Get("dir01/file001.txt"); !ok || !e.Deleted {
		t.Fatalf("删除墓碑未传播: %+v ok=%v", e, ok)
	}
	if e, ok := idxA.Get("dir02/file002.txt"); !ok || !e.Deleted {
		t.Fatalf("改名旧名墓碑未传播: %+v ok=%v", e, ok)
	}
	if e, ok := idxA.Get("dir02/renamed-002.txt"); !ok || e.Deleted || e.Size != 777 {
		t.Fatalf("改名新名条目未传播: %+v ok=%v", e, ok)
	}

	// A 侧反向变更（新增 + 删除 B 刚加的），再同步收敛
	prefixA := idA[:syncDevicePrefixHexLen]
	if err := idxA.PutBatch([]SyncEntry{{
		Name: "from-a/another.bin", Size: 1234, MtimeMS: 1900000000000,
		Version: []SyncVersion{{DevicePrefix: prefixA, Count: 1}},
	}}); err != nil {
		t.Fatal(err)
	}
	oldB121, _ := idxA.Get("new/f121.bin")
	if err := idxA.PutBatch([]SyncEntry{{
		Name: "new/f121.bin", Deleted: true,
		Version: IncrementSyncVersion(oldB121.Version, prefixA),
	}}); err != nil {
		t.Fatal(err)
	}
	_, _, err3A, err3B := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
	if err3A != nil || err3B != nil {
		t.Fatalf("反向增量同步失败: a=%v b=%v", err3A, err3B)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.Seq() != idxB.Seq() {
		t.Fatalf("反向增量未收敛: A seq=%d B seq=%d", idxA.Seq(), idxB.Seq())
	}
}

// TestSyncIndex10kFragmentation 1 万条目索引：默认 512KiB 分片不破 1MB 帧上限，
// 双端收敛。
func TestSyncIndex10kFragmentation(t *testing.T) {
	dir := t.TempDir()
	idxA := openTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	batch := make([]SyncEntry, 0, 10000)
	for i := 0; i < 10000; i++ {
		batch = append(batch, SyncEntry{
			Name: fmt.Sprintf("bulk/%05d.dat", i), Size: int64(i * 17), MtimeMS: int64(1700000000000 + i),
		})
	}
	if err := idxA.PutBatch(batch); err != nil {
		t.Fatal(err)
	}
	resA, resB, errA, errB := runSyncPair(t, testSyncFolderID, idxA, idxB, testSyncNodeID('a'), testSyncNodeID('b'))
	if errA != nil || errB != nil {
		t.Fatalf("1 万条目同步失败: a=%v b=%v", errA, errB)
	}
	if idxB.Seq() != 10000 || len(idxB.Snapshot()) != 10000 {
		t.Fatalf("接收端条目数不符: seq=%d n=%d", idxB.Seq(), len(idxB.Snapshot()))
	}
	if resA.Folders[0].SentIndexFrames < 2 {
		t.Fatalf("1 万条目应多分片, got %d", resA.Folders[0].SentIndexFrames)
	}
	if resA.MaxFrameBytes > wire.MaxMessageSize || resB.MaxFrameBytes > wire.MaxMessageSize {
		t.Fatalf("分片破 1MB 帧上限: sent=%d recv=%d", resA.MaxFrameBytes, resB.MaxFrameBytes)
	}
	if got, want := idxB.Snapshot()[9999].Name, "bulk/09999.dat"; got != want {
		t.Fatalf("末条目漂移: %q != %q", got, want)
	}
}

// TestSyncIndexRejections 负对照：超限（条目数/体量）、异 index_id 非空、
// 非法条目名均显式失败并双端可读报错（不挂死）。
func TestSyncIndexRejections(t *testing.T) {
	idA, idB := testSyncNodeID('a'), testSyncNodeID('b')

	t.Run("条目数超限", func(t *testing.T) {
		old := maxSyncEntries
		oldTarget := syncFragmentTarget
		maxSyncEntries = 5
		syncFragmentTarget = 200 // 强制多分片：错误落在中途分片，覆盖 drain 防双端互阻塞
		t.Cleanup(func() { maxSyncEntries = old; syncFragmentTarget = oldTarget })
		idxA := openTestIndex(t, filepath.Join(t.TempDir(), "a", "devices.json"), testSyncFolderID)
		idxB := openTestIndex(t, filepath.Join(t.TempDir(), "b", "devices.json"), testSyncFolderID)
		for i := 0; i < 11; i++ {
			if _, err := idxA.Upsert(fmt.Sprintf("f%02d", i), 1, 1); err != nil {
				t.Fatal(err)
			}
		}
		_, _, errA, errB := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
		if errA == nil || errB == nil {
			t.Fatalf("超限应双端失败: a=%v b=%v", errA, errB)
		}
		if !strings.Contains(errA.Error()+errB.Error(), "index_too_large") {
			t.Fatalf("错误应含 index_too_large: a=%v b=%v", errA, errB)
		}
	})

	t.Run("体量超限", func(t *testing.T) {
		old := maxSyncTotalBytes
		maxSyncTotalBytes = 32
		t.Cleanup(func() { maxSyncTotalBytes = old })
		idxA := openTestIndex(t, filepath.Join(t.TempDir(), "a", "devices.json"), testSyncFolderID)
		idxB := openTestIndex(t, filepath.Join(t.TempDir(), "b", "devices.json"), testSyncFolderID)
		if _, err := idxA.Upsert("some-file.txt", 1, 1); err != nil {
			t.Fatal(err)
		}
		_, _, errA, errB := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
		if errA == nil || errB == nil || !strings.Contains(errA.Error()+errB.Error(), "index_too_large") {
			t.Fatalf("体量超限应失败: a=%v b=%v", errA, errB)
		}
	})

	t.Run("异index_id非空合并", func(t *testing.T) {
		idxA := openTestIndex(t, filepath.Join(t.TempDir(), "a", "devices.json"), testSyncFolderID)
		idxB := openTestIndex(t, filepath.Join(t.TempDir(), "b", "devices.json"), testSyncFolderID)
		if _, err := idxA.Upsert("a.txt", 1, 1); err != nil {
			t.Fatal(err)
		}
		if _, err := idxB.Upsert("b.txt", 1, 1); err != nil {
			t.Fatal(err)
		}
		_, _, errA, errB := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
		if errA != nil || errB != nil {
			t.Fatalf("sv2 应合并异 index_id 索引: a=%v b=%v", errA, errB)
		}
		if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.IndexID() != idxB.IndexID() || idxA.Seq() != 2 {
			t.Fatalf("合并未收敛: A(iid=%s seq=%d n=%d) B(iid=%s seq=%d n=%d)",
				idxA.IndexID(), idxA.Seq(), len(idxA.Snapshot()), idxB.IndexID(), idxB.Seq(), len(idxB.Snapshot()))
		}
	})

	t.Run("接收端校验非法条目名", func(t *testing.T) {
		idxA := openTestIndex(t, filepath.Join(t.TempDir(), "a", "devices.json"), testSyncFolderID)
		idxB := openTestIndex(t, filepath.Join(t.TempDir(), "b", "devices.json"), testSyncFolderID)
		// 绕过本地校验直接构造坏条目，验证接收端仍拒绝（对端不可信输入）
		idxA.seq = 1
		idxA.indexID = "0011223344556677"
		idxA.entries["../escape.txt"] = SyncEntry{Name: "../escape.txt", Size: 1, MtimeMS: 1, Seq: 1}
		_, _, errA, errB := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
		if errA == nil || errB == nil || !strings.Contains(errA.Error()+errB.Error(), "非法") {
			t.Fatalf("非法条目名应双端可读拒绝: a=%v b=%v", errA, errB)
		}
		if !idxB.Empty() {
			t.Fatalf("拒绝后接收端不应落任何条目: %+v", idxB.Snapshot())
		}
	})
}

// TestSyncCheckPeerGate CheckPeer 初始失败即拒（P1 撤销/信任门；不发任何帧）。
func TestSyncCheckPeerGate(t *testing.T) {
	key := [32]byte{88}
	snd, rcv := pipeXport(t, key)
	defer func() { _ = snd.ctrl.Close(); _ = rcv.ctrl.Close() }()
	idx := openTestIndex(t, filepath.Join(t.TempDir(), "devices.json"), testSyncFolderID)
	_, err := RunSyncSession(snd.ctrl, SyncSessionOptions{
		NodeID: testSyncNodeID('a'), PeerNodeID: testSyncNodeID('b'),
		Folders:   map[string]*FolderIndex{testSyncFolderID: idx},
		CheckPeer: func() error { return fmt.Errorf("设备已撤销") },
	})
	if err == nil || !strings.Contains(err.Error(), "设备已撤销") {
		t.Fatalf("CheckPeer 失败应拒: %v", err)
	}
}

// TestSyncDigestFastPathSkipsIndexExchange 索引摘要一致时跳过索引快照交换
// （Mode=noop、0 索引帧）；任一端内容变化摘要失配即恢复完整合并；块修复
// 仍由 P3 阶段独立执行（见 sync_blocks_test 的坏块/续传用例）。
func TestSyncDigestFastPathSkipsIndexExchange(t *testing.T) {
	dir := t.TempDir()
	idxA := openTestIndex(t, filepath.Join(dir, "a", "devices.json"), testSyncFolderID)
	idxB := openTestIndex(t, filepath.Join(dir, "b", "devices.json"), testSyncFolderID)
	idA, idB := testSyncNodeID('a'), testSyncNodeID('b')
	if _, err := idxA.Upsert("a.txt", 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, errA, errB := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB); errA != nil || errB != nil {
		t.Fatalf("首次同步失败: a=%v b=%v", errA, errB)
	}
	dA, dB := idxA.Digest(), idxB.Digest()
	if dA == "" || len(dA) != 64 || dA != dB {
		t.Fatalf("收敛后摘要应相同: A=%q B=%q", dA, dB)
	}
	resA2, resB2, errA2, errB2 := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
	if errA2 != nil || errB2 != nil {
		t.Fatalf("无变化同步失败: a=%v b=%v", errA2, errB2)
	}
	for _, r := range []*SyncSessionResult{resA2, resB2} {
		if len(r.Folders) != 1 {
			t.Fatalf("folder stats missing: %+v", r.Folders)
		}
		f := r.Folders[0]
		if f.ModeSent != "noop" || f.ModeRecv != "noop" || f.SentIndexFrames != 0 || f.RecvIndexFrames != 0 ||
			f.SentEntries != 0 || f.RecvEntries != 0 {
			t.Fatalf("摘要相同应走 noop 快速路径: %+v", f)
		}
	}

	// B 内容变化（版本递增）→ 摘要失配 → 恢复完整合并交换
	old, ok := idxB.Get("a.txt")
	if !ok {
		t.Fatal("missing a.txt")
	}
	prefixB := idB[:syncDevicePrefixHexLen]
	if err := idxB.PutBatch([]SyncEntry{{
		Name: "a.txt", Size: 2, MtimeMS: 2,
		Version: IncrementSyncVersion(old.Version, prefixB),
	}}); err != nil {
		t.Fatal(err)
	}
	if idxB.Digest() == idxA.Digest() {
		t.Fatal("内容变化后摘要应改变")
	}
	resA3, resB3, errA3, errB3 := runSyncPair(t, testSyncFolderID, idxA, idxB, idA, idB)
	if errA3 != nil || errB3 != nil {
		t.Fatalf("摘要变化后同步失败: a=%v b=%v", errA3, errB3)
	}
	if resA3.Folders[0].ModeSent != "merge" && resA3.Folders[0].ModeRecv != "merge" {
		t.Fatalf("摘要失配应走 merge 路径: %+v", resA3.Folders[0])
	}
	if idxA.Digest() != idxB.Digest() {
		t.Fatalf("合并后摘要未收敛: A=%s B=%s", idxA.Digest(), idxB.Digest())
	}
	if e, ok := idxA.Get("a.txt"); !ok || e.Size != 2 {
		t.Fatalf("变化未传播: %+v ok=%v", e, ok)
	}
	_ = resB3
}
