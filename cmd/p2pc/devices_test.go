package main

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

func TestFindDevice(t *testing.T) {
	dir := t.TempDir()
	st, err := client.OpenDeviceStore(filepath.Join(dir, "devices.json"))
	if err != nil {
		t.Fatal(err)
	}
	idA := strings.Repeat("a", 64)
	idB := strings.Repeat("b", 64)
	if _, err := st.Trust(idA, "NAS", make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	// 完整 node_id
	rec, err := findDevice(st, idA)
	if err != nil || rec.NodeID != idA {
		t.Fatalf("完整 id 查询失败: rec=%+v err=%v", rec, err)
	}
	// 前缀
	rec, err = findDevice(st, "aaaaaa")
	if err != nil || rec.NodeID != idA {
		t.Fatalf("前缀查询失败: rec=%+v err=%v", rec, err)
	}
	// 短 ID（A4 口径）
	rec, err = findDevice(st, client.ShortNodeID(idA))
	if err != nil || rec.NodeID != idA {
		t.Fatalf("短 ID 查询失败: rec=%+v err=%v", rec, err)
	}
	// 未登记的完整 node_id：返回合成记录（revoke 可落墓碑）
	rec, err = findDevice(st, idB)
	if err != nil || rec.NodeID != idB {
		t.Fatalf("未登记完整 id 应可定位: rec=%+v err=%v", rec, err)
	}
	// 无命中 / 空参数
	if _, err := findDevice(st, "zzzz"); err == nil {
		t.Fatal("无命中前缀应报错")
	}
	if _, err := findDevice(st, ""); err == nil {
		t.Fatal("空参数应报错")
	}
}

// TestDevicesAuditCmd devices audit --json 输出最近审计事件（人类/机器共用口径）。
func TestDevicesAuditCmd(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	auditPath := client.DefaultAuditLogPath(devPath)
	id := strings.Repeat("a", 64)
	for i, ev := range []string{"device_trusted", "device_revoked", "device_removed"} {
		if err := client.AppendAudit(auditPath, client.AuditEvent{
			Time: time.Date(2026, 12, 19, 1, 2, i, 0, time.UTC), Event: ev, NodeID: id, Detail: "test",
		}); err != nil {
			t.Fatal(err)
		}
	}
	out := captureStdout(t, func() {
		devicesCmd([]string{"audit", "--devices", devPath, "--limit", "2", "--json"})
	})
	var doc struct {
		Path   string              `json:"path"`
		Events []client.AuditEvent `json:"events"`
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatalf("devices audit --json 非 JSON: %v\n%s", err, out)
	}
	if doc.Path != auditPath || len(doc.Events) != 2 || doc.Events[0].Event != "device_revoked" || doc.Events[1].Event != "device_removed" {
		t.Fatalf("audit 输出异常: %+v", doc)
	}
	human := captureStdout(t, func() {
		devicesCmd([]string{"audit", "--devices", devPath, "--limit", "2"})
	})
	if !strings.Contains(human, "device_revoked") || !strings.Contains(human, "device_removed") {
		t.Fatalf("audit 人读输出异常: %s", human)
	}
	vout := captureStdout(t, func() {
		devicesCmd([]string{"audit", "--devices", devPath, "--limit", "2", "--verify", "--json"})
	})
	var vdoc struct {
		Verify *client.AuditVerifyResult `json:"verify"`
	}
	if err := json.Unmarshal([]byte(vout), &vdoc); err != nil {
		t.Fatalf("audit --verify --json 非 JSON: %v\n%s", err, vout)
	}
	if vdoc.Verify == nil || !vdoc.Verify.OK || vdoc.Verify.Checked != 3 {
		t.Fatalf("audit --verify 结果异常: %+v", vdoc.Verify)
	}
	if jsonOut {
		t.Fatal("devicesCmd 返回后应恢复 jsonOut=false")
	}
}

// TestDevicesListSelfIdentity devices list --json/人读均输出本机短 ID（便于配对核对）。
func TestDevicesListSelfIdentity(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	keyPath := filepath.Join(dir, "node.key")
	selfID, err := client.LocalNodeID(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	out := captureStdout(t, func() {
		devicesCmd([]string{"list", "--devices", devPath, "--key", keyPath, "--json"})
	})
	var doc struct {
		SelfNodeID  string       `json:"self_node_id"`
		SelfShortID string       `json:"self_short_id"`
		Devices     []deviceJSON `json:"devices"`
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatalf("devices list --json 非 JSON: %v\n%s", err, out)
	}
	if doc.SelfNodeID != selfID || doc.SelfShortID != client.ShortNodeID(selfID) {
		t.Fatalf("本机身份字段不符: %+v", doc)
	}
	human := captureStdout(t, func() {
		devicesCmd([]string{"list", "--devices", devPath, "--key", keyPath})
	})
	if !strings.Contains(human, "本机短 ID: "+client.ShortNodeID(selfID)) {
		t.Fatalf("人读 list 缺本机短 ID: %s", human)
	}
}
