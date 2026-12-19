package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func TestJSONProgressEvent(t *testing.T) {
	jsonOut = true
	t.Cleanup(func() { jsonOut = false })
	h := &jsonProgressHandler{next: slog.NewTextHandler(io.Discard, nil)}
	logger := slog.New(h)
	out := captureStdout(t, func() {
		logger.Info("传输进度", "got", int64(2<<20), "total", int64(5<<20))
	})
	var m map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &m); err != nil {
		t.Fatalf("progress 非 JSON: %v %q", err, out)
	}
	if m["event"] != "progress" || int64(m["got"].(float64)) != 2<<20 || int64(m["total"].(float64)) != 5<<20 {
		t.Fatalf("progress 事件字段异常: %v", m)
	}
	// 非进度日志不应写 stdout
	if out2 := captureStdout(t, func() { logger.Info("其它日志", "k", "v") }); out2 != "" {
		t.Fatalf("其它日志不应进 stdout: %q", out2)
	}
}
