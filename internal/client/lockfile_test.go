package client

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLocalFileLockExclusiveReleaseAndStale(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.lock")
	l1, err := acquireLocalFileLock(path, 2*time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := acquireLocalFileLock(path, 80*time.Millisecond, time.Second); err == nil ||
		!strings.Contains(err.Error(), "等待超时") {
		t.Fatalf("持有期间第二持有者应等待超时, got %v", err)
	}
	l1.release()
	l1.release() // 幂等
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("释放后锁文件应删除: %v", err)
	}
	l2, err := acquireLocalFileLock(path, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	l2.release()

	// 陈旧锁（无心跳 mtime 过期）可被原子回收
	if err := os.WriteFile(path, []byte("999999 deadbeef\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	l3, err := acquireLocalFileLock(path, time.Second, 5*time.Second)
	if err != nil {
		t.Fatalf("陈旧锁应可回收: %v", err)
	}
	l3.release()
}

func TestSyncWithPeerHonorsPeerLock(t *testing.T) {
	oldWait := syncPeerLockWait
	syncPeerLockWait = 80 * time.Millisecond
	defer func() { syncPeerLockWait = oldWait }()

	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	c, err := New(Options{Registry: "http://127.0.0.1:1", NodeKeyPath: filepath.Join(dir, "node.key"), DevicesPath: devPath, Quiet: true})
	if err != nil {
		t.Fatal(err)
	}
	idx, err := OpenFolderIndex(devPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	peer := testNodeID("peerlock")
	lock, err := acquireLocalFileLock(SyncPeerLockPath(devPath, peer), time.Second, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.SyncWithPeer(peer, testSyncFolderID, idx, root)
	if err == nil || !strings.Contains(err.Error(), "互斥锁") {
		t.Fatalf("同对端锁被占用时应拒绝并报互斥锁错误, got %v", err)
	}
	lock.release()
}
