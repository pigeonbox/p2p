package client

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func writeMergeTestFile(t *testing.T, root, name, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func buildScannedIndex(t *testing.T, devicesPath string, nodeID, root string) *FolderIndex {
	t.Helper()
	prefix, err := DevicePrefixFromNodeID(nodeID)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	idx, err := OpenFolderIndex(devicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := idx.UpdateFromScan(prefix, entries); err != nil {
		t.Fatal(err)
	}
	return idx
}

func readMergeTestFile(t *testing.T, root, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
	if err != nil {
		t.Fatalf("读 %s: %v", name, err)
	}
	return string(b)
}

// TestSyncMergeConflictMaterializesConflictCopy 并发修改同一文件：确定性 winner
// 保留原名，loser 侧先物化为冲突副本，P3 块交换让双端都拥有 winner + 冲突副本。
func TestSyncMergeConflictMaterializesConflictCopy(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	idA, idB := testSyncNodeID('a'), testSyncNodeID('b')
	contentA := "version-from-device-a"
	contentB := "version-from-device-b"
	writeMergeTestFile(t, rootA, "doc.txt", contentA)
	writeMergeTestFile(t, rootB, "doc.txt", contentB)

	idxA := buildScannedIndex(t, filepath.Join(dir, "a", "devices.json"), idA, rootA)
	idxB := buildScannedIndex(t, filepath.Join(dir, "b", "devices.json"), idB, rootB)
	resA, resB, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB)
	if errA != nil || errB != nil {
		t.Fatalf("冲突同步失败: a=%v b=%v", errA, errB)
	}
	if !reflect.DeepEqual(idxA.Snapshot(), idxB.Snapshot()) || idxA.IndexID() != idxB.IndexID() {
		t.Fatalf("冲突合并后索引未收敛:\nA=%+v\nB=%+v", idxA.Snapshot(), idxB.Snapshot())
	}
	prefixA, _ := DevicePrefixFromNodeID(idA)
	prefixB, _ := DevicePrefixFromNodeID(idB)
	// prefixB（'bbbb…'）规范串 > prefixA（'aaaa…'）→ B 内容胜出，A 为 loser 冲突副本
	if prefixB <= prefixA {
		t.Fatalf("测试前缀假设不成立: %s vs %s", prefixA, prefixB)
	}
	conflictName := "doc.txt.sync-conflict-" + prefixA + "-1"
	for _, root := range []string{rootA, rootB} {
		if got := readMergeTestFile(t, root, "doc.txt"); got != contentB {
			t.Fatalf("%s winner 内容不符: %q want %q", root, got, contentB)
		}
		if got := readMergeTestFile(t, root, conflictName); got != contentA {
			t.Fatalf("%s 冲突副本文本不符: %q want %q", root, got, contentA)
		}
	}
	// 物化计划：仅 loser 侧（A）有本地复制动作；B 侧靠块拉取拿冲突副本
	pa := resA.Index.ConflictPlans[testSyncFolderID]
	pb := resB.Index.ConflictPlans[testSyncFolderID]
	if pa == nil || pb == nil || len(pa.Conflicts) != 1 || len(pb.Conflicts) != 1 {
		t.Fatalf("冲突计划缺失: A=%+v B=%+v", pa, pb)
	}
	if len(resA.Folders) != 1 || resA.Folders[0].Conflicts != 1 || len(resB.Folders) != 1 || resB.Folders[0].Conflicts != 1 {
		t.Fatalf("冲突计数未透传: A=%+v B=%+v", resA.Folders, resB.Folders)
	}
	if pa.Conflicts[0].ConflictName != conflictName || len(pa.LocalCopies) != 1 || pa.LocalCopies[0].To != conflictName {
		t.Fatalf("A 侧物化计划异常: %+v", pa)
	}
	if len(pb.LocalCopies) != 0 {
		t.Fatalf("B 侧不应有本地冲突复制: %+v", pb)
	}
}

// TestSyncMergeUnionAndTombstoneDeletion 不同文件并集合并 + 墓碑传播删除本地文件。
func TestSyncMergeUnionAndTombstoneDeletion(t *testing.T) {
	dir := t.TempDir()
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	idA, idB := testSyncNodeID('c'), testSyncNodeID('d')
	writeMergeTestFile(t, rootA, "only-a.txt", "alpha")
	writeMergeTestFile(t, rootB, "only-b.txt", "beta")
	idxA := buildScannedIndex(t, filepath.Join(dir, "a", "devices.json"), idA, rootA)
	idxB := buildScannedIndex(t, filepath.Join(dir, "b", "devices.json"), idB, rootB)
	if _, _, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB); errA != nil || errB != nil {
		t.Fatalf("并集合并失败: a=%v b=%v", errA, errB)
	}
	for _, root := range []string{rootA, rootB} {
		if readMergeTestFile(t, root, "only-a.txt") != "alpha" || readMergeTestFile(t, root, "only-b.txt") != "beta" {
			t.Fatalf("%s 并集文件内容异常", root)
		}
	}

	// A 删除 only-a.txt → 本地扫描落墓碑（版本计数递增），同步后双端条目墓碑且 B 文件被删除
	if err := os.Remove(filepath.Join(rootA, "only-a.txt")); err != nil {
		t.Fatal(err)
	}
	prefixA, _ := DevicePrefixFromNodeID(idA)
	scanned, err := ScanFolder(rootA, SyncScanOptions{DevicePrefix: prefixA, BlockSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	upd, err := idxA.UpdateFromScan(prefixA, scanned)
	if err != nil || upd.Deleted != 1 {
		t.Fatalf("A 删除扫描异常: %+v err=%v", upd, err)
	}
	if _, _, errA, errB := runSyncFilePair(t, testSyncFolderID, idxA, idxB, rootA, rootB); errA != nil || errB != nil {
		t.Fatalf("墓碑传播失败: a=%v b=%v", errA, errB)
	}
	for _, idx := range []*FolderIndex{idxA, idxB} {
		e, ok := idx.Get("only-a.txt")
		if !ok || !e.Deleted {
			t.Fatalf("墓碑未收敛: %+v ok=%v", e, ok)
		}
	}
	if _, err := os.Lstat(filepath.Join(rootB, "only-a.txt")); !os.IsNotExist(err) {
		t.Fatalf("B 本地文件应随墓碑删除: err=%v", err)
	}
	if readMergeTestFile(t, rootB, "only-b.txt") != "beta" {
		t.Fatal("only-b.txt 不应受影响")
	}
}

// TestMergeSyncFolderLegacySyntheticVersions 无版本向量的旧条目也可确定性合并：
// 同内容一致；不同内容产生确定性冲突副本且结果与入参顺序无关。
func TestMergeSyncFolderLegacySyntheticVersions(t *testing.T) {
	fid := testSyncFolderID
	idA, idB := "0011223344556677", "8899aabbccddeeff"
	sameA := []SyncEntry{{Name: "same.txt", Size: 4, MtimeMS: 1, Seq: 1}}
	sameB := []SyncEntry{{Name: "same.txt", Size: 4, MtimeMS: 9, Seq: 1}}
	mid, merged, plan, err := mergeSyncFolder(fid, idA, 1, sameA, idB, 1, sameB)
	if err != nil {
		t.Fatal(err)
	}
	if len(merged) != 1 || len(plan.Conflicts) != 0 || mid == "" {
		t.Fatalf("同内容 legacy 条目不应冲突: merged=%+v plan=%+v id=%s", merged, plan, mid)
	}
	diffA := []SyncEntry{{Name: "d.txt", Size: 1, MtimeMS: 1, Seq: 1}}
	diffB := []SyncEntry{{Name: "d.txt", Size: 2, MtimeMS: 1, Seq: 1}}
	id1, m1, p1, err := mergeSyncFolder(fid, idA, 1, diffA, idB, 1, diffB)
	if err != nil {
		t.Fatal(err)
	}
	id2, m2, p2, err := mergeSyncFolder(fid, idB, 1, diffB, idA, 1, diffA)
	if err != nil {
		t.Fatal(err)
	}
	if id1 != id2 || !reflect.DeepEqual(m1, m2) || len(p1.Conflicts) != 1 || !reflect.DeepEqual(p1.Conflicts, p2.Conflicts) {
		t.Fatalf("合并非对称: id=%s/%s\nm1=%+v\nm2=%+v\np1=%+v\np2=%+v", id1, id2, m1, m2, p1, p2)
	}
	names := []string{m1[0].Name, m1[1].Name}
	sort.Strings(names)
	if !strings.HasPrefix(names[0], "d.txt") || !strings.Contains(names[0]+names[1], ".sync-conflict-") {
		t.Fatalf("冲突副本命名异常: %v", names)
	}
	// 合并对称性：反向本地计划应对称（一侧有 LocalCopies，另一侧无）
	if len(p1.LocalCopies)+len(p2.LocalCopies) != 1 {
		t.Fatalf("本地冲突复制计划应恰好一侧有: p1=%+v p2=%+v", p1, p2)
	}
	// 内容一致检查不需要: 这里只需确认冲突副本块表来自不同 size
	if p1.Conflicts[0].ConflictName == "d.txt" {
		t.Fatal("冲突副本名不应等于原名")
	}
}
