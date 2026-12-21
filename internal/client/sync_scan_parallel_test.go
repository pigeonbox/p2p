package client

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestScanFolderParallelDeterministic 多文件并发块哈希：不同 Workers（含默认）
// 输出与串行完全一致（条目顺序/块表/版本）；非法并发度拒绝。
func TestScanFolderParallelDeterministic(t *testing.T) {
	root := t.TempDir()
	for i := 0; i < 17; i++ {
		name := filepath.Join(root, "dir", strings.Repeat("f", i+1)+".bin")
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		size := i * 137
		if i == 0 {
			size = 0
		}
		if err := os.WriteFile(name, bytes.Repeat([]byte{byte(i)}, size), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "top.txt"), []byte("top"), 0o644); err != nil {
		t.Fatal(err)
	}
	prefix, err := DevicePrefixFromNodeID(testSyncNodeID('a'))
	if err != nil {
		t.Fatal(err)
	}
	base, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(base) != 18 {
		t.Fatalf("条目数异常: %d", len(base))
	}
	for _, w := range []int{0, 2, 4, 8, 16, 64} {
		got, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, BlockSize: 1024, Workers: w})
		if err != nil {
			t.Fatalf("Workers=%d 扫描失败: %v", w, err)
		}
		if !reflect.DeepEqual(got, base) {
			t.Fatalf("Workers=%d 结果与串行不一致", w)
		}
	}
	if _, err := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix, Workers: -1}); err == nil || !strings.Contains(err.Error(), "并发度") {
		t.Fatalf("负并发度应拒绝: %v", err)
	}
}
