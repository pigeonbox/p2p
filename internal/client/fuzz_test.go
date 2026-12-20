package client

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// Round 3（测试纵深）：fuzz/属性种子测试——随机输入下协议解析/名称校验/
// 合并对称性/审计校验不 panic 且保持确定性不变量（CI 运行种子语料；可用
// `go test -fuzz=Fuzz...` 做更长模糊）。

func FuzzValidateSyncEntryName(f *testing.F) {
	for _, s := range []string{"a.txt", "dir/b.bin", "../evil", "/abs", "a\\b", "a\x00b", "", "中文/文件.txt"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, name string) {
		err := validateSyncEntryName(name)
		if err == nil {
			if name == "" || len(name) > maxSyncEntryNameLen {
				t.Fatalf("非法长度被接受: %q", name)
			}
			// 通过校验的名称须可逆/幂等：再次校验仍通过
			if err2 := validateSyncEntryName(name); err2 != nil {
				t.Fatalf("校验非幂等: %q -> %v", name, err2)
			}
		}
	})
}

func FuzzParseSyncConfig(f *testing.F) {
	f.Add([]byte(`{"folder_id":"00112233445566778899aabbccddeeff","index_id":"0011223344556677","max_seq":3}`))
	f.Add([]byte(`{"folder_id":"bad"}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`[]`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		cfg, err := parseSyncConfig(raw, testSyncFolderID)
		if err == nil {
			if cfg.FolderID != testSyncFolderID {
				t.Fatalf("folder_id 未归一: %q", cfg.FolderID)
			}
			if len(cfg.IndexID) != syncIndexIDHexLen {
				t.Fatalf("index_id 未归一: %q", cfg.IndexID)
			}
		}
	})
}

func FuzzMergeSyncFolderSymmetric(f *testing.F) {
	f.Add("a.txt", int64(1), uint64(1), "a.txt", int64(2), uint64(1))
	f.Add("dir/a.txt", int64(10), uint64(2), "dir/b.txt", int64(20), uint64(1))
	f.Add("x", int64(0), uint64(1), "x", int64(0), uint64(1))
	f.Fuzz(func(t *testing.T, nameA string, sizeA int64, cntA uint64, nameB string, sizeB int64, cntB uint64) {
		if len(nameA) > 64 || len(nameB) > 64 || sizeA < 0 || sizeB < 0 || sizeA > 1<<20 || sizeB > 1<<20 {
			t.Skip()
		}
		if cntA == 0 {
			cntA = 1
		}
		if cntB == 0 {
			cntB = 1
		}
		if cntA > 1<<20 || cntB > 1<<20 {
			t.Skip()
		}
		mk := func(name string, size int64, prefix string, cnt uint64) []SyncEntry {
			if name == "" {
				return nil
			}
			return []SyncEntry{{
				Name: name, Size: size, MtimeMS: 1, Seq: 1,
				Version: []SyncVersion{{DevicePrefix: prefix, Count: cnt}},
			}}
		}
		a := mk(nameA, sizeA, "1111222233334444", cntA)
		b := mk(nameB, sizeB, "aaaabbbbccccdddd", cntB)
		id1, m1, c1, e1 := mergeSyncFolder(testSyncFolderID, "0011223344556677", 1, a, "8899aabbccddeeff", 1, b)
		id2, m2, c2, e2 := mergeSyncFolder(testSyncFolderID, "8899aabbccddeeff", 1, b, "0011223344556677", 1, a)
		if (e1 == nil) != (e2 == nil) {
			t.Fatalf("双向合并错误不一致: %v vs %v", e1, e2)
		}
		if e1 != nil {
			return
		}
		if id1 != id2 || !reflect.DeepEqual(m1, m2) || !reflect.DeepEqual(c1.Conflicts, c2.Conflicts) {
			t.Fatalf("合并非对称:\nid %s/%s\nm1=%+v\nm2=%+v\nc1=%+v\nc2=%+v", id1, id2, m1, m2, c1, c2)
		}
		if len(c1.LocalCopies)+len(c2.LocalCopies) != len(c1.Conflicts) {
			t.Fatalf("冲突副本本地复制计划应对称分属一端: c1=%+v c2=%+v", c1, c2)
		}
		// 合并后条目 Seq 必须 1..N 且 name 唯一、Name 合法
		seen := map[string]bool{}
		for i, e := range m1 {
			if e.Seq != uint64(i+1) {
				t.Fatalf("Seq 未规范化: %+v", e)
			}
			if seen[e.Name] {
				t.Fatalf("合并重复 name: %s", e.Name)
			}
			seen[e.Name] = true
			if err := validateSyncEntryName(e.Name); err != nil {
				t.Fatalf("合并输出名非法: %v", err)
			}
		}
	})
}

func FuzzAuditVerifyArbitrary(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("{broken\n"))
	f.Add([]byte(`{"time":"2026-12-20T00:00:00Z","event":"x"}` + "\n"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		dir := t.TempDir()
		path := filepath.Join(dir, "audit.log")
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Skip()
		}
		_, _ = VerifyAuditFile(path)
		_ = ReadAuditTail(path, 20)
	})
}

func FuzzFolderDigestStable(f *testing.F) {
	f.Add("a.txt", int64(1))
	f.Add("dir/b.bin", int64(4096))
	f.Fuzz(func(t *testing.T, name string, size int64) {
		if validateSyncEntryName(name) != nil || size < 0 || size > 1<<20 {
			t.Skip()
		}
		dir := t.TempDir()
		idx, err := OpenFolderIndex(filepath.Join(dir, "devices.json"), testSyncFolderID)
		if err != nil {
			t.Fatal(err)
		}
		if err := idx.PutBatch([]SyncEntry{{Name: name, Size: size, MtimeMS: 12345}}); err != nil {
			t.Fatal(err)
		}
		d1, d2 := idx.Digest(), idx.Digest()
		if len(d1) != 64 || d1 != d2 {
			t.Fatalf("摘要不稳定: %q vs %q", d1, d2)
		}
	})
}
