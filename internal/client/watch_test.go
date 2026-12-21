package client

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func waitWatchTrigger(t *testing.T, ch <-chan struct{}, timeout time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("%s 内未收到目录变更通知", timeout)
	}
}

func TestWatchFolderTriggersOnChangeAndSubdir(t *testing.T) {
	root := t.TempDir()
	w, err := WatchFolder(root, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitWatchTrigger(t, w.Changes, 3*time.Second)

	// 新建子目录 + 文件：自动补 watch 并触发
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "b.txt"), []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitWatchTrigger(t, w.Changes, 3*time.Second)

	// 内部 .sync-part 事件不触发
	for len(w.Changes) > 0 {
		<-w.Changes
	}
	if err := os.WriteFile(filepath.Join(root, "c.sync-part"), []byte("z"), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case <-w.Changes:
		t.Fatal(".sync-part 不应触发变更通知")
	case <-time.After(250 * time.Millisecond):
	}

	// 符号链接根拒绝；Close 幂等
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	if _, err := WatchFolder(link, 50*time.Millisecond); err == nil || !strings.Contains(err.Error(), "符号链接") {
		t.Fatalf("符号链接根应拒绝: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestWatchFolderMovedDirIntoRoot 从外部 rename 移入根目录的子目录应自动补递归
// watch（Create|Rename），随后该子目录内新建文件也能触发变更通知。
func TestWatchFolderMovedDirIntoRoot(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(outside, "pre.txt"), []byte("pre"), 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := WatchFolder(root, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.Rename(outside, filepath.Join(root, "moved")); err != nil {
		t.Fatal(err)
	}
	waitWatchTrigger(t, w.Changes, 3*time.Second)
	// 清空残留通知，再在移入目录内写新文件：只有补上递归 watch 才会触发。
	for len(w.Changes) > 0 {
		<-w.Changes
	}
	if err := os.WriteFile(filepath.Join(root, "moved", "new.txt"), []byte("new"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitWatchTrigger(t, w.Changes, 3*time.Second)
}
