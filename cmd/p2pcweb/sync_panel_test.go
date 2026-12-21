package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

func TestSyncPanelPlanAPICRUD(t *testing.T) {
	s, ts, devPath, _ := newDevicesAPIServer(t)
	_ = s
	peerID := strings.Repeat("b", 64)
	dst, err := client.OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Trust(peerID, "NAS", bytes.Repeat([]byte{7}, 32)); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	folderID := strings.Repeat("ab", 16)

	// 非法/未信任/不存在目录负对照
	if resp, _ := apiDo(t, "POST", ts.URL+"/api/sync/plan/add", "tk", map[string]any{
		"peer_node_id": strings.Repeat("c", 64), "folder_id": folderID, "root": root, "interval": "30s",
	}); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("未信任 peer 应 400, got %d", resp.StatusCode)
	}
	if resp, _ := apiDo(t, "POST", ts.URL+"/api/sync/plan/add", "tk", map[string]any{
		"peer_node_id": peerID, "folder_id": folderID, "root": filepath.Join(root, "missing"), "interval": "30s",
	}); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("不存在目录应 400, got %d", resp.StatusCode)
	}

	resp, body := apiDo(t, "POST", ts.URL+"/api/sync/plan/add", "tk", map[string]any{
		"peer_node_id": peerID, "folder_id": folderID, "root": root, "interval": "15s", "watch": true,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("add plan: %d %s", resp.StatusCode, body)
	}
	var addDoc struct {
		Plan syncPlanView `json:"plan"`
		Path string       `json:"path"`
	}
	if err := json.Unmarshal(body, &addDoc); err != nil {
		t.Fatalf("add JSON: %v\n%s", err, body)
	}
	wantRoot, _ := filepath.Abs(root)
	if addDoc.Path != client.SyncPlanPath(devPath) || addDoc.Plan.FolderID != folderID ||
		addDoc.Plan.PeerNodeID != peerID || addDoc.Plan.Root != wantRoot ||
		addDoc.Plan.Interval != "15s" || !addDoc.Plan.Watch || addDoc.Plan.PeerState != client.DeviceStateTrusted {
		t.Fatalf("add 输出异常: %+v", addDoc)
	}
	// 重复添加应 400
	if resp, _ := apiDo(t, "POST", ts.URL+"/api/sync/plan/add", "tk", map[string]any{
		"peer_node_id": peerID, "folder_id": folderID, "root": root, "interval": "15s",
	}); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("重复计划应 400, got %d", resp.StatusCode)
	}

	resp, body = apiDo(t, "GET", ts.URL+"/api/sync", "tk", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET sync: %d %s", resp.StatusCode, body)
	}
	var listDoc struct {
		Path                   string         `json:"path"`
		Plans                  []syncPlanView `json:"plans"`
		Peers                  []syncPeerView `json:"peers"`
		Running                bool           `json:"running"`
		SyncSubprotocolVersion int            `json:"sync_subprotocol_version"`
	}
	if err := json.Unmarshal(body, &listDoc); err != nil {
		t.Fatal(err)
	}
	if len(listDoc.Plans) != 1 || listDoc.Plans[0].FolderID != folderID || len(listDoc.Peers) != 1 ||
		listDoc.Peers[0].NodeID != peerID || listDoc.Running ||
		listDoc.SyncSubprotocolVersion != client.SyncSubprotocolVersion {
		t.Fatalf("GET sync 输出异常: %+v", listDoc)
	}

	resp, body = apiDo(t, "POST", ts.URL+"/api/sync/plan/remove", "tk", map[string]string{"folder_id": folderID})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"removed":true`) {
		t.Fatalf("remove plan: %d %s", resp.StatusCode, body)
	}
	resp, _ = apiDo(t, "POST", ts.URL+"/api/sync/plan/remove", "tk", map[string]string{"folder_id": folderID})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("重复 remove 应 404, got %d", resp.StatusCode)
	}
	// 无计划时 run 应 400
	if resp, _ := apiDo(t, "POST", ts.URL+"/api/sync/run", "tk", map[string]string{}); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("空计划 run 应 400, got %d", resp.StatusCode)
	}
}

// TestSyncPanelRunEndToEnd 网页面板立即同步：A（p2pc-web）触发 → 真实 PAKE/
// 中继 → sv2 合并 + 块交换 → B 落盘文件，SSE 推送 sync_scan/sync_done。
func TestSyncPanelRunEndToEnd(t *testing.T) {
	f := newP2PFixture(t)
	dir := t.TempDir()
	aKey := filepath.Join(dir, "a.key")
	aDev := filepath.Join(dir, "a-devices.json")
	bKey := filepath.Join(dir, "b.key")
	bDev := filepath.Join(dir, "b-devices.json")
	aID, err := client.LocalNodeID(aKey)
	if err != nil {
		t.Fatal(err)
	}
	bID, err := client.LocalNodeID(bKey)
	if err != nil {
		t.Fatal(err)
	}
	linkKey := bytes.Repeat([]byte{9}, 32)
	stA, err := client.OpenDeviceStore(aDev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stA.Trust(bID, "设备B", linkKey); err != nil {
		t.Fatal(err)
	}
	stB, err := client.OpenDeviceStore(bDev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stB.Trust(aID, "设备A", linkKey); err != nil {
		t.Fatal(err)
	}
	rootA, rootB := filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")
	for _, r := range []string{rootA, rootB} {
		if err := os.MkdirAll(r, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(rootA, "panel.txt"), []byte("from-web-panel"), 0o644); err != nil {
		t.Fatal(err)
	}
	folderID := strings.Repeat("cd", 16)
	cfg := newCfgStoreAt(filepath.Join(dir, "cfg.json"))
	if err := cfg.set(Config{Registry: f.base}); err != nil {
		t.Fatal(err)
	}
	s := &Server{
		token: "tk", loopback: false, maxUpload: 1 << 20, outDir: t.TempDir(),
		relay: f.relay, noPunch: true, cfg: cfg, mgr: NewManager(), shares: newShareTable(),
		devicesPath: aDev, nodeKeyPath: aKey,
	}
	s.pairs, _ = newPairStore(pairCodeTTL)
	s.sessions = newSessionStore()
	ts := httptest.NewServer(s.routes())
	defer ts.Close()
	events := s.mgr.Subscribe()

	// 添加计划（A 侧）
	resp, body := apiDo(t, "POST", ts.URL+"/api/sync/plan/add", "tk", map[string]any{
		"peer_node_id": bID, "folder_id": folderID, "root": rootA, "interval": "30s",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("add plan: %d %s", resp.StatusCode, body)
	}
	// B 侧客户端并发参与（真实网络）
	cb, err := client.New(client.Options{
		Registry: f.base, NodeKeyPath: bKey, DevicesPath: bDev,
		RelayAddr: f.relay, DisablePunch: true, DisableUpgrade: true, Quiet: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	idxB, err := client.OpenFolderIndex(bDev, folderID)
	if err != nil {
		t.Fatal(err)
	}
	bDone := make(chan error, 1)
	go func() {
		_, berr := cb.SyncFolderCycle(aID, folderID, idxB, rootB, nil)
		bDone <- berr
	}()

	resp, body = apiDo(t, "POST", ts.URL+"/api/sync/run", "tk", map[string]string{
		"folder_id": folderID, "registry": f.base,
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("run: %d %s", resp.StatusCode, body)
	}

	select {
	case berr := <-bDone:
		if berr != nil {
			t.Fatalf("B 侧同步失败: %v", berr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("B 侧同步 30s 未完成")
	}

	sawScan, sawDone := false, false
	deadline := time.After(15 * time.Second)
	for !sawDone {
		select {
		case ev := <-events:
			switch ev.Type {
			case "sync_scan":
				if ev.FolderID == folderID && ev.Added == 1 {
					sawScan = true
				}
			case "sync_done":
				// A 是提供方：事件统计的是本端拉取/提供字节（本端 FilesUpdated=0，提供 11 字节）
				if ev.FolderID == folderID && ev.BytesServed == int64(len("from-web-panel")) {
					sawDone = true
				}
			case "sync_error":
				t.Fatalf("同步事件报错: %+v", ev)
			}
		case <-deadline:
			t.Fatalf("15s 未收到 sync_done 事件（saw_scan=%v）", sawScan)
		}
	}
	if !sawScan {
		t.Fatal("未收到 sync_scan 事件")
	}
	got, err := os.ReadFile(filepath.Join(rootB, "panel.txt"))
	if err != nil || string(got) != "from-web-panel" {
		t.Fatalf("B 落盘不符: %q err=%v", got, err)
	}
	// 运行状态复位 + 索引摘要可见（entries=1）
	waitDeadline := time.Now().Add(3 * time.Second)
	for {
		resp, body = apiDo(t, "GET", ts.URL+"/api/sync", "tk", nil)
		var doc struct {
			Running bool           `json:"running"`
			Plans   []syncPlanView `json:"plans"`
		}
		if jerr := json.Unmarshal(body, &doc); jerr == nil && !doc.Running && len(doc.Plans) == 1 {
			if doc.Plans[0].Index.Entries != 1 || doc.Plans[0].Index.IndexID == "" {
				t.Fatalf("索引摘要未更新: %+v", doc.Plans[0].Index)
			}
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("run 状态未复位/索引摘要缺失: %d %s", resp.StatusCode, body)
		}
		time.Sleep(30 * time.Millisecond)
	}

	// 后台自动同步守护：开启后立即按计划跑一轮（A 新增文件 → B 拉取）；
	// 关闭后状态复位且持久化到配置。
	if err := os.WriteFile(filepath.Join(rootA, "daemon.txt"), []byte("auto-daemon"), 0o644); err != nil {
		t.Fatal(err)
	}
	bDone2 := make(chan error, 1)
	go func() {
		_, berr := cb.SyncFolderCycle(aID, folderID, idxB, rootB, nil)
		bDone2 <- berr
	}()
	resp, body = apiDo(t, "POST", ts.URL+"/api/sync/daemon", "tk", map[string]bool{"enabled": true})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"running":true`) {
		t.Fatalf("enable daemon: %d %s", resp.StatusCode, body)
	}
	select {
	case berr := <-bDone2:
		if berr != nil {
			t.Fatalf("B 侧 daemon 同步失败: %v", berr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("B 侧 daemon 同步 30s 未完成")
	}
	daemonDone := false
	deadline = time.After(15 * time.Second)
	for !daemonDone {
		select {
		case ev := <-events:
			if ev.Type == "sync_done" && ev.FolderID == folderID && ev.BytesServed == int64(len("auto-daemon")) {
				daemonDone = true
			}
			if ev.Type == "sync_error" && ev.FolderID == folderID {
				t.Fatalf("daemon 同步事件报错: %+v", ev)
			}
		case <-deadline:
			t.Fatal("15s 未收到 daemon sync_done 事件")
		}
	}
	if got, err := os.ReadFile(filepath.Join(rootB, "daemon.txt")); err != nil || string(got) != "auto-daemon" {
		t.Fatalf("B 落盘 daemon 文件不符: %q err=%v", got, err)
	}
	resp, body = apiDo(t, "POST", ts.URL+"/api/sync/daemon", "tk", map[string]bool{"enabled": false})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"running":false`) {
		t.Fatalf("disable daemon: %d %s", resp.StatusCode, body)
	}
	if fresh := newCfgStoreAt(filepath.Join(dir, "cfg.json")).get(); fresh.SyncDaemon {
		t.Fatalf("关闭后 sync_daemon 应持久化为 false: %+v", fresh)
	}
}
