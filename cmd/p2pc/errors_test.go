package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestClassifyError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code string
		hint string // 须包含片段（空=不检查）
	}{
		{"version", errors.New("传输协议版本不兼容: 本端 v6,对端 v5——请升级较旧的一端"), "version_mismatch", "双端"},
		{"revoked", errors.New("设备已撤销，拒绝会话: abcd"), "device_revoked", "devices remove"},
		{"peer_not_trusted", errors.New("对端设备未信任: abcd"), "peer_not_trusted", "devices list"},
		{"pair_code", errors.New("配对码 4823 不存在或已失效"), "pair_code_invalid", "重新亮码"},
		{"peer_not_found", errors.New("解析: 全部注册中心均无该口令"), "peer_not_found", "注册中心"},
		{"proxy", errors.New("PB_P2P_PROXY 语法非法: foo"), "proxy_invalid", "socks5://"},
		{"text", errors.New("文本消息超限: 70000 字节 > 65536"), "text_message_invalid", "64KiB"},
		{"device_store", errors.New("设备表读取失败: json 损坏"), "device_store_error", "devices list"},
		{"no_files", errors.New("没有可发送的文件"), "no_files", "exclude"},
		{"timeout", context.DeadlineExceeded, "timeout", "doctor"},
		{"unknown", errors.New("whatever"), "command_failed", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyError(tc.err)
			if got.Code != tc.code {
				t.Fatalf("code=%q want %q", got.Code, tc.code)
			}
			if tc.hint != "" && !strings.Contains(got.Hint, tc.hint) {
				t.Fatalf("hint=%q 缺 %q", got.Hint, tc.hint)
			}
			if tc.hint == "" && got.Hint != "" {
				t.Fatalf("未知错误 hint 应为空: %q", got.Hint)
			}
		})
	}
}

// TestEmitErrorEventJSON error 事件带稳定 code/hint 且保留 msg/files 字段。
func TestEmitErrorEventJSON(t *testing.T) {
	jsonOut = true
	t.Cleanup(func() { jsonOut = false })
	out := captureStdout(t, func() {
		emitErrorEvent(errors.New("设备已撤销，拒绝会话: abcd"), map[string]any{"files": 2})
	})
	var m map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &m); err != nil {
		t.Fatalf("error 事件非 JSON: %v %q", err, out)
	}
	if m["event"] != "error" || m["code"] != "device_revoked" {
		t.Fatalf("error 事件字段异常: %v", m)
	}
	if !strings.Contains(m["msg"].(string), "设备已撤销") || !strings.Contains(m["hint"].(string), "devices remove") {
		t.Fatalf("msg/hint 异常: %v", m)
	}
	if int(m["files"].(float64)) != 2 {
		t.Fatalf("额外字段 files 丢失: %v", m)
	}
}
