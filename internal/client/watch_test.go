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
