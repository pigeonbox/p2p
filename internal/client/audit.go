package client

// 审计日志读取（CLI devices audit 与 p2pc-web 我的设备页共用单一口径）。
// 只读尾部窗口（最多 128KiB），返回最后 limit 条合法 JSONL 事件；文件缺失/
// 损坏行按空/跳过处理（审计只作展示，不阻塞设备表 fail-closed 口径）。

import (
	"encoding/json"
	"io"
	"os"
	"strings"
)

// ReadAuditTail 读取审计日志尾部并返回最后 limit 条合法事件。
func ReadAuditTail(auditPath string, limit int) []AuditEvent {
	out := []AuditEvent{}
	if limit <= 0 || strings.TrimSpace(auditPath) == "" {
		return out
	}
	f, err := os.Open(auditPath)
	if err != nil {
		return out
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return out
	}
	const maxWindow = 128 << 10
	off := int64(0)
	if fi.Size() > maxWindow {
		off = fi.Size() - maxWindow
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return out
	}
	b, err := io.ReadAll(io.LimitReader(f, maxWindow))
	if err != nil {
		return out
	}
	lines := strings.Split(string(b), "\n")
	start := 0
	if off > 0 && len(lines) > 0 {
		start = 1 // 窗口起点可能截在行中间，丢首行
	}
	events := make([]AuditEvent, 0, limit)
	for _, ln := range lines[start:] {
		ln = strings.TrimSpace(ln)
		if ln == "" {
			continue
		}
		var ev AuditEvent
		if err := json.Unmarshal([]byte(ln), &ev); err != nil {
			continue
		}
		events = append(events, ev)
	}
	if len(events) > limit {
		events = events[len(events)-limit:]
	}
	return events
}
