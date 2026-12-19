package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestDaemonReconnectAndLeaseRenewal：注册中心前两次失败 → 退避重试 → 成功后
// 周期续租；ctx 取消时优雅退出（并 best-effort 注销）。
func TestDaemonReconnectAndLeaseRenewal(t *testing.T) {
	var mu sync.Mutex
	attempts, successes, deletes := 0, 0, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/nodes/register":
			mu.Lock()
			attempts++
			n := attempts
			mu.Unlock()
			if n <= 2 {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
			mu.Lock()
			successes++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete:
			mu.Lock()
			deletes++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	opt := Options{Registry: srv.URL, NodeKeyPath: filepath.Join(dir, "node.key"), Quiet: true}
	var evMu sync.Mutex
	var events []DaemonEvent
	d, err := NewDaemon(opt, DaemonOptions{
		Heartbeat:   15 * time.Millisecond,
		BackoffBase: 5 * time.Millisecond,
		BackoffMax:  30 * time.Millisecond,
		LeaseTTL:    time.Minute,
		OnEvent: func(ev DaemonEvent) {
			evMu.Lock()
			events = append(events, ev)
			evMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if d.Heartbeats() >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if hb := d.Heartbeats(); hb < 3 {
		cancel()
		t.Fatalf("心跳/续租未达 3 次（got %d）", hb)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run 应正常返回: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run 未在取消后退出")
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts < 5 { // 2 失败 + ≥3 成功
		t.Fatalf("注册尝试次数 %d < 5（含退避重试）", attempts)
	}
	if successes < 3 {
		t.Fatalf("成功续租次数 %d < 3", successes)
	}
	if deletes == 0 {
		t.Fatal("取消时应 best-effort 注销租约")
	}
	audit, _ := os.ReadFile(DefaultAuditLogPath(ResolveDeviceStorePath(opt.NodeKeyPath)))
	if !strings.Contains(string(audit), "daemon_reconnected") || !strings.Contains(string(audit), "daemon_stopped") {
		t.Fatalf("审计缺少重连/停止事件: %s", audit)
	}
	// OnEvent 生命周期事件：starting → reconnecting* → reconnected → stopped
	evMu.Lock()
	got := append([]DaemonEvent(nil), events...)
	evMu.Unlock()
	seen := map[string]bool{}
	for _, ev := range got {
		seen[ev.Event] = true
		if ev.NodeID == "" || ev.ShortID == "" {
			t.Fatalf("事件缺 node/short id: %+v", ev)
		}
	}
	for _, want := range []string{"daemon_starting", "daemon_reconnecting", "daemon_reconnected", "daemon_stopped"} {
		if !seen[want] {
			t.Fatalf("OnEvent 缺事件 %q（got=%v）", want, got)
		}
	}
}

// TestDaemonRevocationHeartbeat：设备表被撤销后，下一个心跳周期内快照反映撤销
// （P1 验收：撤销设备后 1 个心跳周期内被拒；TOCTOU 原子写读）。
func TestDaemonRevocationHeartbeat(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	id := testNodeID("peer-daemon")
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Trust(id, "peer", make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	opt := Options{Registry: srv.URL, NodeKeyPath: filepath.Join(dir, "node.key"), DevicesPath: devPath, Quiet: true}
	d, err := NewDaemon(opt, DaemonOptions{
		Heartbeat:   20 * time.Millisecond,
		BackoffBase: 5 * time.Millisecond,
		BackoffMax:  20 * time.Millisecond,
		LeaseTTL:    time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !d.IsTrusted(id) || d.IsRevoked(id) {
		t.Fatal("初始快照不符")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && d.Heartbeats() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	// 文件级撤销（与 CLI 同路径：另开 store 写原子替换）
	st2, err := OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.Revoke(id, "lost"); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if d.IsRevoked(id) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !d.IsRevoked(id) || d.IsTrusted(id) {
		t.Fatalf("撤销未在 1 心跳周期内反映: revoked=%v trusted=%v", d.IsRevoked(id), d.IsTrusted(id))
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run 退出返回错误: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run 未退出")
	}
}
