package client

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReadAuditTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if got := ReadAuditTail(path, 10); len(got) != 0 || got == nil {
		t.Fatalf("缺失文件应返回空切片: %#v", got)
	}
	if got := ReadAuditTail("", 10); len(got) != 0 {
		t.Fatalf("空路径应返回空: %#v", got)
	}
	if got := ReadAuditTail(path, 0); len(got) != 0 {
		t.Fatalf("limit<=0 应返回空: %#v", got)
	}
	for i, ev := range []string{"device_trusted", "device_revoked", "device_removed"} {
		if err := AppendAudit(path, AuditEvent{
			Time:  time.Date(2026, 12, 19, 0, 0, i, 0, time.UTC),
			Event: ev, NodeID: testNodeID("audit"), Detail: "d",
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 混入损坏行必须被跳过
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("{broken\n")
	_ = f.Close()
	all := ReadAuditTail(path, 10)
	if len(all) != 3 || all[0].Event != "device_trusted" || all[2].Event != "device_removed" {
		t.Fatalf("审计读取异常: %+v", all)
	}
	last2 := ReadAuditTail(path, 2)
	if len(last2) != 2 || last2[0].Event != "device_revoked" || last2[1].Event != "device_removed" {
		t.Fatalf("limit 截尾异常: %+v", last2)
	}
	// 超过 128KiB 窗口：仍返回尾部 limit 条合法事件
	bigPath := filepath.Join(dir, "big.log")
	for i := 0; i < 2000; i++ {
		if err := AppendAudit(bigPath, AuditEvent{
			Time:  time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
			Event: "device_trusted", NodeID: testNodeID("big"), Detail: strings.Repeat("x", 100),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := ReadAuditTail(bigPath, 5); len(got) != 5 {
		t.Fatalf("大文件尾部读取应 5 条, got %d", len(got))
	}
}
