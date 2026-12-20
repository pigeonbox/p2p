package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"crypto/sha256"

	"github.com/pigeonbox/p2p/internal/client"
)

func freeUDPPort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("取空闲 UDP 端口: %v", err)
	}
	port := c.LocalAddr().(*net.UDPAddr).Port
	_ = c.Close()
	return port
}

func newDevicesAPIServer(t *testing.T) (*Server, *httptest.Server, string, string) {
	t.Helper()
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	keyPath := filepath.Join(dir, "node.key")
	if _, err := client.LocalNodeID(keyPath); err != nil {
		t.Fatalf("创建测试节点身份: %v", err)
	}
	s := &Server{
		token:       "tk",
		loopback:    false,
		maxUpload:   1 << 20,
		outDir:      dir,
		cfg:         newCfgStoreAt(filepath.Join(dir, "cfg.json")),
		mgr:         NewManager(),
		shares:      newShareTable(),
		devicesPath: devPath,
		nodeKeyPath: keyPath,
		presence:    newPresenceService(keyPath, freeUDPPort(t), 40*time.Millisecond, 400*time.Millisecond),
	}
	t.Cleanup(s.presence.Stop)
	ts := httptest.NewServer(s.routes())
	t.Cleanup(ts.Close)
	return s, ts, devPath, keyPath
}

func apiDo(t *testing.T, method, rawURL, token string, body any) (*http.Response, []byte) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, rawURL, rd)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-P2PCWEB", token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

// TestDevicesAPICRUDAndAudit 我的设备 API：列表（无 link_key 泄漏）+ 撤销墓碑 +
// 移除 + 审计 + 非法/不存在/损坏 fail-closed。
func TestDevicesAPICRUDAndAudit(t *testing.T) {
	s, ts, devPath, keyPath := newDevicesAPIServer(t)
	idA := testNodeIDHex("A")
	idB := testNodeIDHex("B")
	link := bytes.Repeat([]byte{7}, 32)
	st, err := client.OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Trust(idA, "NAS 客厅", link); err != nil {
		t.Fatal(err)
	}
	if err := client.AppendAudit(client.DefaultAuditLogPath(devPath), client.AuditEvent{
		Event: "device_trusted", NodeID: idA, Detail: "short_id=" + client.ShortNodeID(idA),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Revoke(idB, "旧手机"); err != nil {
		t.Fatal(err)
	}

	// 列表：两台设备、自身短 ID、审计、presence 关闭、不泄漏 link_key 值
	resp, body := apiDo(t, "GET", ts.URL+"/api/devices", "tk", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("GET devices: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), hex.EncodeToString(link)) {
		t.Fatal("设备列表泄漏 link_key 原文")
	}
	var list struct {
		Devices     []deviceView              `json:"devices"`
		Path        string                    `json:"path"`
		NodeID      string                    `json:"node_id"`
		ShortID     string                    `json:"short_id"`
		Audit       []client.AuditEvent       `json:"audit"`
		AuditVerify *client.AuditVerifyResult `json:"audit_verify"`
		Presence    struct {
			Enabled bool         `json:"enabled"`
			Port    int          `json:"port"`
			Nearby  []nearbyView `json:"nearby"`
		} `json:"presence"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Devices) != 2 || list.Path != devPath {
		t.Fatalf("列表异常: n=%d path=%q", len(list.Devices), list.Path)
	}
	if list.Devices[0].NodeID != idA || !list.Devices[0].HasLinkKey || list.Devices[0].Name != "NAS 客厅" {
		t.Fatalf("设备 A 视图异常: %+v", list.Devices[0])
	}
	if list.Devices[1].NodeID != idB || list.Devices[1].State != client.DeviceStateRevoked || list.Devices[1].HasLinkKey {
		t.Fatalf("设备 B 视图异常: %+v", list.Devices[1])
	}
	if selfID, ok := client.ReadLocalNodeID(keyPath); !ok || list.NodeID != selfID || list.ShortID != client.ShortNodeID(selfID) {
		t.Fatalf("本机身份不符: got=(%q,%q) want=(%q,%q)", list.NodeID, list.ShortID, selfID, client.ShortNodeID(selfID))
	}
	if list.Presence.Enabled || list.Presence.Nearby == nil {
		t.Fatalf("presence 缺省应关闭且 nearby 为 []: %+v", list.Presence)
	}
	if len(list.Audit) < 1 || list.Audit[0].Event != "device_trusted" {
		t.Fatalf("审计事件缺失: %+v", list.Audit)
	}
	if list.AuditVerify == nil || !list.AuditVerify.OK || list.AuditVerify.Checked < 1 {
		t.Fatalf("审计链校验缺失/失败: %+v", list.AuditVerify)
	}

	// 撤销 A（原因留空/控制字符消毒由 store 口径处理）
	resp, body = apiDo(t, "POST", ts.URL+"/api/devices/revoke", "tk", map[string]string{"node_id": idA, "reason": " 丢失\n手机 "})
	if resp.StatusCode != 200 {
		t.Fatalf("revoke: %d %s", resp.StatusCode, body)
	}
	var rev struct {
		Device deviceView `json:"device"`
	}
	if err := json.Unmarshal(body, &rev); err != nil {
		t.Fatal(err)
	}
	if rev.Device.State != client.DeviceStateRevoked || rev.Device.HasLinkKey || rev.Device.RevokeReason != "丢失 手机" {
		t.Fatalf("撤销视图异常: %+v", rev.Device)
	}
	// 磁盘落盘校验：已撤销 + 链路密钥清空 + 审计追加
	st2, err := client.OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	rec, ok := st2.Get(idA)
	if !ok || rec.State != client.DeviceStateRevoked || rec.LinkKey != "" {
		t.Fatalf("撤销未持久化/未清 link_key: %+v", rec)
	}
	auditRaw, _ := os.ReadFile(client.DefaultAuditLogPath(devPath))
	if !strings.Contains(string(auditRaw), `"event":"device_revoked"`) {
		t.Fatalf("审计未写 device_revoked: %s", auditRaw)
	}

	// 移除 A → 记录消失（再次移除 404）
	resp, body = apiDo(t, "POST", ts.URL+"/api/devices/remove", "tk", map[string]string{"node_id": idA})
	if resp.StatusCode != 200 {
		t.Fatalf("remove: %d %s", resp.StatusCode, body)
	}
	st3, _ := client.OpenDeviceStore(devPath)
	if _, ok := st3.Get(idA); ok {
		t.Fatal("移除后设备仍在表")
	}
	resp, _ = apiDo(t, "POST", ts.URL+"/api/devices/remove", "tk", map[string]string{"node_id": idA})
	if resp.StatusCode != 404 {
		t.Fatalf("再次移除应 404, got %d", resp.StatusCode)
	}

	// 非法 node_id → 400
	resp, _ = apiDo(t, "POST", ts.URL+"/api/devices/revoke", "tk", map[string]string{"node_id": "deadbeef"})
	if resp.StatusCode != 400 {
		t.Fatalf("非法 node_id 应 400, got %d", resp.StatusCode)
	}

	// 设备表损坏 → fail-closed 500
	if err := os.WriteFile(devPath, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	resp, body = apiDo(t, "GET", ts.URL+"/api/devices", "tk", nil)
	if resp.StatusCode != 500 || !strings.Contains(string(body), "设备表读取失败") {
		t.Fatalf("损坏设备表应 500 可读错误: %d %s", resp.StatusCode, body)
	}
	_ = s
}

// TestDevicesPresenceTogglePersists opt-in 近场发现：默认关，POST 开启/关闭并落配置。
func TestDevicesPresenceTogglePersists(t *testing.T) {
	s, ts, _, _ := newDevicesAPIServer(t)
	resp, body := apiDo(t, "POST", ts.URL+"/api/presence", "tk", map[string]bool{"enabled": true})
	if resp.StatusCode != 200 {
		t.Fatalf("开启 presence: %d %s", resp.StatusCode, body)
	}
	var out struct {
		Enabled bool `json:"enabled"`
		Port    int  `json:"port"`
	}
	_ = json.Unmarshal(body, &out)
	if !out.Enabled || out.Port != s.presence.Port() {
		t.Fatalf("开启响应异常: %+v", out)
	}
	if !s.cfg.get().Presence {
		t.Fatal("presence 未写入配置")
	}
	raw, _ := os.ReadFile(s.cfg.p)
	if !strings.Contains(string(raw), `"presence": true`) {
		t.Fatalf("配置文件未持久化 presence: %s", raw)
	}
	resp, body = apiDo(t, "GET", ts.URL+"/api/devices", "tk", nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"enabled":true`) {
		t.Fatalf("设备页应反映 presence 已开启: %d %s", resp.StatusCode, body)
	}
	resp, body = apiDo(t, "POST", ts.URL+"/api/presence", "tk", map[string]bool{"enabled": false})
	if resp.StatusCode != 200 {
		t.Fatalf("关闭 presence: %d %s", resp.StatusCode, body)
	}
	_ = json.Unmarshal(body, &out)
	if out.Enabled || s.presence.Enabled() || s.cfg.get().Presence {
		t.Fatalf("关闭后状态异常: enabled=%v cfg=%v", out.Enabled, s.cfg.get().Presence)
	}
}

func testNodeIDHex(label string) string {
	sum := sha256.Sum256([]byte("web-test-node:" + label))
	return hex.EncodeToString(sum[:])
}
