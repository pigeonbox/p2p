package client

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestScanFolderIgnoreRules .p2pignore gitignore-lite 规则：basename/锚定/目录剪枝/
// glob；.p2pignore 自身不入扫描；非法规则/符号链接 fail-closed。
func TestScanFolderIgnoreRules(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		".p2pignore":        "# comment\n\n*.tmp\ncache/\n/root-only.txt\nlogs/*.log\n",
		"keep.txt":          "keep",
		"skip.tmp":          "tmp",
		"sub/deep.tmp":      "tmp",
		"cache/a.txt":       "cache",
		"sub/cache/b.txt":   "nested cache",
		"root-only.txt":     "root",
		"sub/root-only.txt": "sub root",
		"logs/a.log":        "log",
		"logs/nested/b.log": "nested log",
		"sub/logs/x.log":    "sub log",
	}
	for name, body := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	prefix, err := DevicePrefixFromNodeID(testSyncNodeID('a'))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024})
	if err != nil {
		t.Fatalf("ScanFolder: %v", err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name)
	}
	want := []string{"keep.txt", "logs/nested/b.log", "sub/logs/x.log", "sub/root-only.txt"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("忽略后扫描条目不符:\n got=%v\nwant=%v", got, want)
	}

	// 非法 glob fail-closed
	badRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(badRoot, ".p2pignore"), []byte("[bad\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ScanFolder(badRoot, SyncScanOptions{DevicePrefix: prefix}); err == nil || !strings.Contains(err.Error(), "规则非法") {
		t.Fatalf("非法 glob 应报错: %v", err)
	}
	// 符号链接 .p2pignore fail-closed
	linkRoot := t.TempDir()
	if err := os.Symlink(filepath.Join(root, ".p2pignore"), filepath.Join(linkRoot, ".p2pignore")); err != nil {
		t.Fatal(err)
	}
	if _, err := ScanFolder(linkRoot, SyncScanOptions{DevicePrefix: prefix}); err == nil || !strings.Contains(err.Error(), "符号链接") {
		t.Fatalf("符号链接 .p2pignore 应报错: %v", err)
	}
}

// TestScanFolderIgnoreTombstone 被新忽略的既有共享文件在下次扫描更新索引时
// 转为墓碑（不再共享/传播删除），且 .p2pignore 自身不进入索引。
func TestScanFolderIgnoreTombstone(t *testing.T) {
	root := t.TempDir()
	for name, body := range map[string]string{"keep.txt": "k", "old.tmp": "tmp"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	prefix, err := DevicePrefixFromNodeID(testSyncNodeID('b'))
	if err != nil {
		t.Fatal(err)
	}
	idx := openTestIndex(t, filepath.Join(t.TempDir(), "devices.json"), testSyncFolderID)
	scanned, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := idx.UpdateFromScan(prefix, scanned); err != nil {
		t.Fatal(err)
	}
	if _, ok := idx.Get("old.tmp"); !ok {
		t.Fatal("首次扫描应包含 old.tmp")
	}
	if err := os.WriteFile(filepath.Join(root, ".p2pignore"), []byte("*.tmp\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	scanned2, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	res, err := idx.UpdateFromScan(prefix, scanned2)
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 1 || res.Unchanged != 1 {
		t.Fatalf("忽略既有文件应墓碑 1/未变 1: %+v", res)
	}
	e, ok := idx.Get("old.tmp")
	if !ok || !e.Deleted {
		t.Fatalf("old.tmp 应为墓碑: %+v", e)
	}
	if _, ok := idx.Get(".p2pignore"); ok {
		t.Fatal(".p2pignore 不应进入索引")
	}
	if _, okt := idx.Get("keep.txt"); !okt {
		t.Fatal("keep.txt 应保留")
	}
}

// TestSummarizeSyncFolderIndex 只读摘要：缺失索引返回零值（不生成随机 index_id）；
// 有效索引统计条目/墓碑/冲突副本/seq/modified；损坏索引在 Error 返回原因。
func TestSummarizeSyncFolderIndex(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	sum := SummarizeSyncFolderIndex(devPath, testSyncFolderID)
	if sum.Error != "" || sum.IndexID != "" || sum.Entries != 0 || sum.Modified != "" {
		t.Fatalf("缺失索引应返回零值摘要: %+v", sum)
	}
	bad := SummarizeSyncFolderIndex(devPath, "not-a-folder-id")
	if bad.Error == "" {
		t.Fatal("非法 folder_id 应返回 Error")
	}
	idx := openTestIndex(t, devPath, testSyncFolderID)
	sumA := sha256.Sum256([]byte("abc"))
	sumB := sha256.Sum256([]byte("conflict"))
	if _, err := idx.UpsertWithBlocks("a.txt", 3, 1000, []SyncBlock{{Offset: 0, Size: 3, SHA256: hex.EncodeToString(sumA[:])}}); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.UpsertWithBlocks("a.txt.sync-conflict-00000001-1", 8, 1000, []SyncBlock{{Offset: 0, Size: 8, SHA256: hex.EncodeToString(sumB[:])}}); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Delete("a.txt"); err != nil {
		t.Fatal(err)
	}
	sum = SummarizeSyncFolderIndex(devPath, testSyncFolderID)
	if sum.Error != "" || sum.IndexID != idx.IndexID() || sum.Seq != idx.Seq() || sum.Entries != 1 || sum.Tombstones != 1 || sum.Conflicts != 1 || sum.Modified == "" {
		t.Fatalf("索引摘要不符: %+v", sum)
	}
	if err := os.WriteFile(SyncIndexPath(devPath, testSyncFolderID), []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	badSum := SummarizeSyncFolderIndex(devPath, testSyncFolderID)
	if badSum.Error == "" {
		t.Fatalf("损坏索引应返回 Error: %+v", badSum)
	}
}
