package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pigeonbox/p2p/internal/client"
)

func TestCapabilitiesJSON(t *testing.T) {
	out := captureStdout(t, func() { capabilitiesCmd([]string{"--json"}) })
	var doc map[string]any
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatalf("capabilities --json 非合法 JSON: %v\n%s", err, out)
	}
	if doc["schema"] != "p2pc.capabilities/v1" || doc["name"] != "p2pc" {
		t.Fatalf("schema/name 不符: %v %v", doc["schema"], doc["name"])
	}
	if int(doc["wire_version"].(float64)) != client.WireProtocolVersion() {
		t.Fatalf("wire_version 不符: %v != %d", doc["wire_version"], client.WireProtocolVersion())
	}
	if int(doc["sync_subprotocol_version"].(float64)) != client.SyncSubprotocolVersion {
		t.Fatalf("sync_subprotocol_version 不符: %v", doc["sync_subprotocol_version"])
	}
	cmds, _ := doc["commands"].([]any)
	if len(cmds) == 0 {
		t.Fatal("commands 为空")
	}
	seen := map[string]bool{}
	for _, c := range cmds {
		m, _ := c.(map[string]any)
		if name, _ := m["name"].(string); name != "" {
			seen[name] = true
		}
	}
	for _, want := range []string{"send", "recv", "devices", "sync", "sync-folder", "sync-plan", "doctor", "capabilities", "version"} {
		if !seen[want] {
			t.Fatalf("commands 缺 %q", want)
		}
	}
	events, _ := doc["json_events"].([]any)
	evSet := map[string]bool{}
	for _, e := range events {
		if s, ok := e.(string); ok {
			evSet[s] = true
		}
	}
	for _, want := range []string{"code", "peer", "progress", "trust", "text", "daemon_started", "daemon_stopped", "sync_scan", "sync_error", "sync_stopped", "done", "error"} {
		if !evSet[want] {
			t.Fatalf("json_events 缺 %q", want)
		}
	}
	errEvt, _ := doc["error_event"].(map[string]any)
	codes, _ := errEvt["codes"].([]any)
	codeSet := map[string]bool{}
	for _, c := range codes {
		if s, ok := c.(string); ok {
			codeSet[s] = true
		}
	}
	for _, want := range []string{"version_mismatch", "device_revoked", "peer_not_trusted", "timeout", "command_failed"} {
		if !codeSet[want] {
			t.Fatalf("error_event.codes 缺 %q", want)
		}
	}
	exitCodes, _ := doc["exit_codes"].(map[string]any)
	if exitCodes["0"] == nil || exitCodes["1"] == nil || exitCodes["2"] == nil {
		t.Fatalf("exit_codes 缺 0/1/2: %v", exitCodes)
	}
	envs, _ := doc["env"].([]any)
	envSet := map[string]bool{}
	for _, e := range envs {
		m, _ := e.(map[string]any)
		if n, _ := m["name"].(string); n != "" {
			envSet[n] = true
		}
	}
	if !envSet["PB_P2P_CODE"] || !envSet["PB_P2P_PROXY"] || !envSet["PB_P2P_DEVICES_FILE"] {
		t.Fatalf("env 清单缺关键项: %v", envSet)
	}
}

func TestCapabilitiesAndVersionHuman(t *testing.T) {
	out := captureStdout(t, func() { capabilitiesCmd(nil) })
	for _, want := range []string{"wire v", "sync subprotocol sv", "capabilities --json", "docs/AI-USAGE.md"} {
		if !strings.Contains(out, want) {
			t.Fatalf("capabilities 人读输出缺 %q:\n%s", want, out)
		}
	}
	vout := captureStdout(t, func() { versionCmd([]string{"--json"}) })
	var vi map[string]any
	if err := json.Unmarshal([]byte(vout), &vi); err != nil {
		t.Fatalf("version --json 非法: %v", err)
	}
	if vi["name"] != "p2pc" || int(vi["wire_version"].(float64)) != client.WireProtocolVersion() {
		t.Fatalf("version --json 字段异常: %v", vi)
	}
	if txt := captureStdout(t, func() { versionCmd(nil) }); !strings.HasPrefix(txt, "p2pc ") {
		t.Fatalf("version 文本输出漂移: %q", txt)
	}
}
