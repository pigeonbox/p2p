package client

import (
	"crypto/sha256"
	"encoding/hex"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

const (
	p4PrefixA = "1111222233334444"
	p4PrefixB = "aaaabbbbccccdddd"
	p4PrefixC = "9999888877776666"
)

func p4Ver(vs ...SyncVersion) []SyncVersion {
	out := make([]SyncVersion, len(vs))
	copy(out, vs)
	sort.Slice(out, func(i, j int) bool { return out[i].DevicePrefix < out[j].DevicePrefix })
	return out
}

func p4Entry(name, content string, deleted bool, seq uint64, vs ...SyncVersion) SyncEntry {
	if deleted {
		return SyncEntry{Name: name, Deleted: true, Seq: seq, Version: p4Ver(vs...)}
	}
	var blocks []SyncBlock
	if len(content) > 0 {
		sum := sha256.Sum256([]byte(content))
		blocks = []SyncBlock{{Offset: 0, Size: int64(len(content)), SHA256: hex.EncodeToString(sum[:])}}
	}
	return SyncEntry{Name: name, Size: int64(len(content)), MtimeMS: 1000, Seq: seq, Blocks: blocks, Version: p4Ver(vs...)}
}

func TestDevicePrefixAndScanFolder(t *testing.T) {
	nodeID := testNodeID("p4-scan")
	prefix, err := DevicePrefixFromNodeID(nodeID)
	if err != nil {
		t.Fatal(err)
	}
	if prefix != strings.ToLower(nodeID[:16]) || len(prefix) != 16 {
		t.Fatalf("device prefix 异常: %q", prefix)
	}
	if _, err := DevicePrefixFromNodeID("bad"); err == nil {
		t.Fatal("非法 node_id 应拒")
	}
	if _, err := ScanFolder(t.TempDir(), SyncScanOptions{DevicePrefix: "xyz"}); err == nil {
		t.Fatal("非法 prefix 应拒")
	}

	root := t.TempDir()
	files := map[string]string{
		"a.txt":           "alpha-content",
		"dir/b.bin":       strings.Repeat("B", 3000),
		"empty":           "",
		"dir/c.sync-part": "must-skip",
	}
	for name, content := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, "a.txt"), filepath.Join(root, "link.txt")); err != nil {
		t.Fatalf("创建 symlink: %v", err)
	}
	entries, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name)
	}
	wantNames := []string{"a.txt", "dir/b.bin", "empty"}
	if !reflect.DeepEqual(names, wantNames) {
		t.Fatalf("扫描条目不符: got=%v want=%v", names, wantNames)
	}
	for _, e := range entries {
		if len(e.Version) != 1 || e.Version[0].DevicePrefix != prefix || e.Version[0].Count != 1 {
			t.Fatalf("初始版本向量异常: %+v", e)
		}
		if e.Deleted {
			t.Fatalf("扫描不应有墓碑: %+v", e)
		}
	}
	if e := entries[1]; e.Size != 3000 || len(e.Blocks) != 3 || e.Blocks[0].Size != 1024 || e.Blocks[2].Size != 952 {
		t.Fatalf("块表不符: %+v", e.Blocks)
	}
	if !reflect.DeepEqual(entries[0].Blocks[0], func() SyncBlock {
		sum := sha256.Sum256([]byte("alpha-content"))
		return SyncBlock{Offset: 0, Size: 13, SHA256: hex.EncodeToString(sum[:])}
	}()) {
		t.Fatalf("a.txt 块 hash 不符: %+v", entries[0].Blocks[0])
	}
	// 根目录是文件/符号链接应拒
	if _, err := ScanFolder(filepath.Join(root, "a.txt"), SyncScanOptions{DevicePrefix: prefix}); err == nil {
		t.Fatal("非目录根应拒")
	}
}

func TestUpdateFromScanVersionsAndDeletes(t *testing.T) {
	root := t.TempDir()
	devPath := filepath.Join(t.TempDir(), "devices.json")
	prefix := p4PrefixA
	write := func(name, content string) {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("a.txt", "alpha")
	write("dir/b.bin", "beta-1")
	write("empty", "")
	idx := openTestIndex(t, devPath, testSyncFolderID)
	scan := func() []SyncEntry {
		es, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024})
		if err != nil {
			t.Fatal(err)
		}
		return es
	}
	res, err := idx.UpdateFromScan(prefix, scan())
	if err != nil {
		t.Fatal(err)
	}
	if res.Added != 3 || res.Updated != 0 || res.Deleted != 0 || res.Unchanged != 0 {
		t.Fatalf("首次扫描结果不符: %+v", res)
	}
	seq1 := idx.Seq()
	if e, _ := idx.Get("a.txt"); len(e.Version) != 1 || e.Version[0].Count != 1 || e.Seq == 0 {
		t.Fatalf("a.txt 首次版本/seq 异常: %+v", e)
	}
	// 重开持久化
	idx2 := openTestIndex(t, devPath, testSyncFolderID)
	if !reflect.DeepEqual(idx.Snapshot(), idx2.Snapshot()) {
		t.Fatal("扫描索引未持久化")
	}
	// 同内容重复扫描：幂等不涨版本/seq
	res, err = idx2.UpdateFromScan(prefix, scan())
	if err != nil {
		t.Fatal(err)
	}
	if res.Unchanged != 3 || idx2.Seq() != seq1 {
		t.Fatalf("重复扫描应幂等: res=%+v seq=%d want=%d", res, idx2.Seq(), seq1)
	}
	// 修改内容 → 版本 +1
	write("a.txt", "alpha-v2")
	res, err = idx2.UpdateFromScan(prefix, scan())
	if err != nil {
		t.Fatal(err)
	}
	if res.Updated != 1 || res.Unchanged != 2 {
		t.Fatalf("修改扫描结果不符: %+v", res)
	}
	if e, _ := idx2.Get("a.txt"); len(e.Version) != 1 || e.Version[0].Count != 2 {
		t.Fatalf("修改后版本应为 count=2: %+v", e)
	}
	// 删除 → 墓碑且版本 +1
	if err := os.Remove(filepath.Join(root, "dir", "b.bin")); err != nil {
		t.Fatal(err)
	}
	res, err = idx2.UpdateFromScan(prefix, scan())
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 1 {
		t.Fatalf("删除扫描结果不符: %+v", res)
	}
	if e, _ := idx2.Get("dir/b.bin"); !e.Deleted || e.Blocks != nil || len(e.Version) != 1 || e.Version[0].Count != 2 {
		t.Fatalf("墓碑形态异常: %+v", e)
	}
	// 重新创建同名文件 → 复活并继续递增版本
	write("dir/b.bin", "beta-reborn")
	res, err = idx2.UpdateFromScan(prefix, scan())
	if err != nil {
		t.Fatal(err)
	}
	if res.Updated != 1 {
		t.Fatalf("复活扫描结果不符: %+v", res)
	}
	if e, _ := idx2.Get("dir/b.bin"); e.Deleted || len(e.Version) != 1 || e.Version[0].Count != 3 {
		t.Fatalf("复活后版本应为 count=3: %+v", e)
	}
}

func TestCompareSyncVersions(t *testing.T) {
	cases := []struct {
		name string
		a, b []SyncVersion
		want VersionRelation
	}{
		{"equal", p4Ver(SyncVersion{p4PrefixA, 2}), p4Ver(SyncVersion{p4PrefixA, 2}), VersionEqual},
		{"newer same device", p4Ver(SyncVersion{p4PrefixA, 3}), p4Ver(SyncVersion{p4PrefixA, 2}), VersionNewer},
		{"older same device", p4Ver(SyncVersion{p4PrefixA, 1}), p4Ver(SyncVersion{p4PrefixA, 2}), VersionOlder},
		{"newer dominates both", p4Ver(SyncVersion{p4PrefixA, 2}, SyncVersion{p4PrefixB, 1}), p4Ver(SyncVersion{p4PrefixA, 1}, SyncVersion{p4PrefixB, 1}), VersionNewer},
		{"concurrent both modified", p4Ver(SyncVersion{p4PrefixA, 2}), p4Ver(SyncVersion{p4PrefixB, 1}), VersionConcurrent},
		{"offline cross modify", p4Ver(SyncVersion{p4PrefixA, 3}), p4Ver(SyncVersion{p4PrefixA, 1}, SyncVersion{p4PrefixB, 1}), VersionConcurrent},
		{"concurrent with shared baseline", p4Ver(SyncVersion{p4PrefixA, 2}, SyncVersion{p4PrefixC, 1}), p4Ver(SyncVersion{p4PrefixA, 1}, SyncVersion{p4PrefixB, 1}, SyncVersion{p4PrefixC, 1}), VersionConcurrent},
	}
	for _, tc := range cases {
		if got := CompareSyncVersions(tc.a, tc.b); got != tc.want {
			t.Errorf("%s: got=%v want=%v", tc.name, got, tc.want)
		}
	}
	// Increment 保留其他设备计数并排序
	inc := IncrementSyncVersion(p4Ver(SyncVersion{p4PrefixB, 2}, SyncVersion{p4PrefixA, 1}), p4PrefixA)
	if !reflect.DeepEqual(inc, p4Ver(SyncVersion{p4PrefixA, 2}, SyncVersion{p4PrefixB, 2})) {
		t.Fatalf("Increment 异常: %+v", inc)
	}
}

func TestMergeSyncEntriesConflictMatrix(t *testing.T) {
	a1 := p4Ver(SyncVersion{p4PrefixA, 1})
	a2 := p4Ver(SyncVersion{p4PrefixA, 2})
	a3 := p4Ver(SyncVersion{p4PrefixA, 3})
	b1 := p4Ver(SyncVersion{p4PrefixB, 1})
	ab1 := p4Ver(SyncVersion{p4PrefixA, 1}, SyncVersion{p4PrefixB, 1})

	t.Run("并发双方修改", func(t *testing.T) {
		ea := p4Entry("file.txt", "AAA", false, 5, SyncVersion{p4PrefixA, 1})
		eb := p4Entry("file.txt", "BBB", false, 7, SyncVersion{p4PrefixB, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{ea}, []SyncEntry{eb})
		if err != nil {
			t.Fatal(err)
		}
		if len(conflicts) != 1 || conflicts[0].BaseName != "file.txt" {
			t.Fatalf("冲突记录异常: %+v", conflicts)
		}
		// 确定性 winner：规范版本串大者（B: aaa... > 111...）
		if len(merged) != 2 {
			t.Fatalf("合并应 2 条（winner+冲突副本）: %+v", merged)
		}
		byName := map[string]SyncEntry{}
		for _, e := range merged {
			byName[e.Name] = e
		}
		win := byName["file.txt"]
		if win.Blocks[0].SHA256 != eb.Blocks[0].SHA256 {
			t.Fatalf("winner 应为 B: %+v", win)
		}
		confName := "file.txt.sync-conflict-" + p4PrefixA + "-1"
		if conflicts[0].ConflictName != confName {
			t.Fatalf("冲突副本名=%q want %q", conflicts[0].ConflictName, confName)
		}
		ce, ok := byName[confName]
		if !ok || ce.Blocks[0].SHA256 != ea.Blocks[0].SHA256 || ce.Seq != 8 {
			t.Fatalf("冲突副本条目异常: ok=%v ce=%+v", ok, ce)
		}
		// 对称性：交换入参结果逐字一致
		m2, c2, err := MergeSyncEntries([]SyncEntry{eb}, []SyncEntry{ea})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(merged, m2) || !reflect.DeepEqual(conflicts, c2) {
			t.Fatalf("合并结果应与入参顺序无关:\nA=%+v\nB=%+v", merged, m2)
		}
	})

	t.Run("离线窗口交叉改", func(t *testing.T) {
		ea := p4Entry("doc.md", "A3", false, 10, SyncVersion{p4PrefixA, 3})
		eb := p4Entry("doc.md", "B1", false, 8, SyncVersion{p4PrefixA, 1}, SyncVersion{p4PrefixB, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{ea}, []SyncEntry{eb})
		if err != nil {
			t.Fatal(err)
		}
		if len(conflicts) != 1 || len(merged) != 2 {
			t.Fatalf("离线交叉改应产生冲突副本: merged=%+v conflicts=%+v", merged, conflicts)
		}
		hashes := map[string]bool{}
		for _, e := range merged {
			if len(e.Blocks) > 0 {
				hashes[e.Blocks[0].SHA256] = true
			}
		}
		if !hashes[ea.Blocks[0].SHA256] || !hashes[eb.Blocks[0].SHA256] {
			t.Fatalf("冲突副本不丢数据校验失败: %+v", merged)
		}
	})

	t.Run("顺序修改支配", func(t *testing.T) {
		ea := p4Entry("f.txt", "new", false, 2, SyncVersion{p4PrefixA, 2})
		eb := p4Entry("f.txt", "old", false, 1, SyncVersion{p4PrefixA, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{ea}, []SyncEntry{eb})
		if err != nil || len(conflicts) != 0 || len(merged) != 1 {
			t.Fatalf("顺序修改应无冲突: merged=%+v conflicts=%+v err=%v", merged, conflicts, err)
		}
		if merged[0].Blocks[0].SHA256 != ea.Blocks[0].SHA256 {
			t.Fatal("应由新版胜出")
		}
	})

	t.Run("删除-修改交叉保留修改", func(t *testing.T) {
		tomb := p4Entry("x.txt", "", true, 2, SyncVersion{p4PrefixA, 2})
		mod := p4Entry("x.txt", "B-data", false, 2, SyncVersion{p4PrefixA, 1}, SyncVersion{p4PrefixB, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{tomb}, []SyncEntry{mod})
		if err != nil || len(conflicts) != 0 || len(merged) != 1 {
			t.Fatalf("删除-修改应保留修改且无冲突副本: merged=%+v conflicts=%+v err=%v", merged, conflicts, err)
		}
		if merged[0].Deleted || merged[0].Blocks[0].SHA256 != mod.Blocks[0].SHA256 {
			t.Fatalf("修改应胜出并保留数据: %+v", merged[0])
		}
		m2, c2, err := MergeSyncEntries([]SyncEntry{mod}, []SyncEntry{tomb})
		if err != nil || !reflect.DeepEqual(merged, m2) || !reflect.DeepEqual(conflicts, c2) {
			t.Fatal("删除-修改合并应满足交换律")
		}
	})

	t.Run("并发删除", func(t *testing.T) {
		ta := p4Entry("d.txt", "", true, 2, SyncVersion{p4PrefixA, 1})
		tb := p4Entry("d.txt", "", true, 3, SyncVersion{p4PrefixB, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{ta}, []SyncEntry{tb})
		if err != nil || len(conflicts) != 0 || len(merged) != 1 || !merged[0].Deleted {
			t.Fatalf("并发删除应择一墓碑无冲突: merged=%+v conflicts=%+v err=%v", merged, conflicts, err)
		}
	})

	t.Run("同版本一致通过", func(t *testing.T) {
		ea := p4Entry("same.txt", "same", false, 1, SyncVersion{p4PrefixA, 1})
		eb := p4Entry("same.txt", "same", false, 1, SyncVersion{p4PrefixA, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{ea}, []SyncEntry{eb})
		if err != nil || len(conflicts) != 0 || len(merged) != 1 {
			t.Fatalf("同版本一致应通过: merged=%+v conflicts=%+v err=%v", merged, conflicts, err)
		}
	})

	t.Run("同版本不同内容报错", func(t *testing.T) {
		ea := p4Entry("bad.txt", "one", false, 1, SyncVersion{p4PrefixA, 1})
		eb := p4Entry("bad.txt", "two", false, 1, SyncVersion{p4PrefixA, 1})
		if _, _, err := MergeSyncEntries([]SyncEntry{ea}, []SyncEntry{eb}); err == nil {
			t.Fatal("同版本不同内容应显式报错")
		}
	})

	t.Run("冲突副本重名追加序号", func(t *testing.T) {
		ea := p4Entry("f", "A", false, 1, SyncVersion{p4PrefixA, 1})
		eb := p4Entry("f", "B", false, 1, SyncVersion{p4PrefixB, 1})
		// 预先占据首选冲突副本名
		occupied := p4Entry("f.sync-conflict-"+p4PrefixA+"-1", "occupied", false, 1, SyncVersion{p4PrefixA, 1})
		merged, conflicts, err := MergeSyncEntries([]SyncEntry{ea, occupied}, []SyncEntry{eb})
		if err != nil {
			t.Fatal(err)
		}
		if len(conflicts) != 1 || conflicts[0].ConflictName != "f.sync-conflict-"+p4PrefixA+"-1-2" {
			t.Fatalf("重名冲突副本名异常: %+v", conflicts)
		}
		if len(merged) != 3 {
			t.Fatalf("合并条目数异常: %d", len(merged))
		}
	})

	_ = a1
	_ = a2
	_ = a3
	_ = b1
	_ = ab1
}

// TestMergeSyncEntriesProperty 属性测试：随机条目集双端合并对称、冲突副本不丢数据、
// 输出 name 唯一且排序、冲突副本名合法。
func TestMergeSyncEntriesProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	prefixes := []string{p4PrefixA, p4PrefixB, p4PrefixC}
	contents := []string{"", "c0", "c1-content", "c22", "data-longer-payload"}
	randVersion := func() []SyncVersion {
		n := 1 + rng.Intn(2)
		used := map[string]bool{}
		var vs []SyncVersion
		for i := 0; i < n; i++ {
			p := prefixes[rng.Intn(len(prefixes))]
			if used[p] {
				continue
			}
			used[p] = true
			vs = append(vs, SyncVersion{DevicePrefix: p, Count: uint64(1 + rng.Intn(4))})
		}
		return p4Ver(vs...)
	}
	for iter := 0; iter < 200; iter++ {
		names := []string{"a.txt", "dir/b.bin", "c", "d.md"}
		var A, B []SyncEntry
		for i, name := range names {
			switch rng.Intn(5) {
			case 0: // only A
				A = append(A, p4Entry(name, contents[rng.Intn(len(contents))], false, uint64(i+1), randVersion()...))
			case 1: // only B
				B = append(B, p4Entry(name, contents[rng.Intn(len(contents))], false, uint64(i+1), randVersion()...))
			case 2: // both same version/content
				c := contents[rng.Intn(len(contents))]
				v := randVersion()
				A = append(A, p4Entry(name, c, false, uint64(i+1), v...))
				B = append(B, p4Entry(name, c, false, uint64(i+1), v...))
			case 3: // concurrent modify
				A = append(A, p4Entry(name, contents[rng.Intn(len(contents))], false, uint64(i+1), SyncVersion{prefixes[0], 1}))
				B = append(B, p4Entry(name, contents[rng.Intn(len(contents))], false, uint64(i+1), SyncVersion{prefixes[1], 1}))
			case 4: // delete vs modify
				if rng.Intn(2) == 0 {
					A = append(A, p4Entry(name, "", true, uint64(i+1), SyncVersion{prefixes[0], 2}))
					B = append(B, p4Entry(name, contents[rng.Intn(len(contents))], false, uint64(i+1), SyncVersion{prefixes[0], 1}, SyncVersion{prefixes[1], 1}))
				} else {
					A = append(A, p4Entry(name, contents[rng.Intn(len(contents))], false, uint64(i+1), SyncVersion{prefixes[0], 1}, SyncVersion{prefixes[1], 1}))
					B = append(B, p4Entry(name, "", true, uint64(i+1), SyncVersion{prefixes[0], 2}))
				}
			}
		}
		m1, c1, err := MergeSyncEntries(A, B)
		if err != nil {
			t.Fatalf("iter %d merge(A,B): %v", iter, err)
		}
		m2, c2, err := MergeSyncEntries(B, A)
		if err != nil {
			t.Fatalf("iter %d merge(B,A): %v", iter, err)
		}
		if !reflect.DeepEqual(m1, m2) || !reflect.DeepEqual(c1, c2) {
			t.Fatalf("iter %d 合并不对称", iter)
		}
		seen := map[string]bool{}
		outHashes := map[string]bool{}
		for i, e := range m1 {
			if seen[e.Name] {
				t.Fatalf("iter %d 输出重名: %s", iter, e.Name)
			}
			if i > 0 && m1[i-1].Name >= e.Name {
				t.Fatalf("iter %d 输出未按 name 排序", iter)
			}
			seen[e.Name] = true
			if !e.Deleted {
				for _, b := range e.Blocks {
					outHashes[b.SHA256] = true
				}
			}
		}
		for _, in := range [][]SyncEntry{A, B} {
			for _, e := range in {
				if e.Deleted {
					continue
				}
				for _, b := range e.Blocks {
					if !outHashes[b.SHA256] {
						t.Fatalf("iter %d 数据丢失: %s block %s", iter, e.Name, b.SHA256)
					}
				}
			}
		}
	}
}
