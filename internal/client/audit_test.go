package client

import (
	"bytes"
	"encoding/json"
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

func TestAuditHashChainAndVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	for i, ev := range []string{"device_trusted", "device_revoked", "device_removed"} {
		if err := AppendAudit(path, AuditEvent{
			Time:  time.Date(2026, 12, 20, 0, 0, i, 123456789, time.FixedZone("CST", 8*3600)),
			Event: ev, NodeID: testNodeID("chain"), Detail: "d",
		}); err != nil {
			t.Fatal(err)
		}
	}
	events := ReadAuditTail(path, 10)
	if len(events) != 3 {
		t.Fatalf("应 3 条, got %d", len(events))
	}
	genesis := strings.Repeat("0", 64)
	if events[0].PrevHash != genesis || events[0].Hash == "" {
		t.Fatalf("首条应衔接创世锚: %+v", events[0])
	}
	if events[1].PrevHash != events[0].Hash || events[2].PrevHash != events[1].Hash {
		t.Fatalf("哈希链衔接不符:\n%+v\n%+v\n%+v", events[0], events[1], events[2])
	}
	// 时间归一为 UTC + 微秒（与 auditchain.NormalizeTs 一致）
	if events[0].Time.Location() != time.UTC || events[0].Time.Nanosecond()%1000 != 0 {
		t.Fatalf("时间未归一 UTC/微秒: %v", events[0].Time)
	}
	vr, err := VerifyAuditFile(path)
	if err != nil || !vr.OK || vr.Checked != 3 || vr.Legacy != 0 {
		t.Fatalf("链校验应通过: vr=%+v err=%v", vr, err)
	}
}

func TestVerifyAuditDetectsTamperDeleteAndCorruptTail(t *testing.T) {
	dir := t.TempDir()
	base := []AuditEvent{
		{Time: time.Date(2026, 12, 20, 0, 0, 1, 0, time.UTC), Event: "device_trusted", NodeID: testNodeID("tamper"), Detail: "a"},
		{Time: time.Date(2026, 12, 20, 0, 0, 2, 0, time.UTC), Event: "device_revoked", NodeID: testNodeID("tamper"), Detail: "b"},
		{Time: time.Date(2026, 12, 20, 0, 0, 3, 0, time.UTC), Event: "device_removed", NodeID: testNodeID("tamper"), Detail: "c"},
	}
	write := func(path string, evs []AuditEvent) {
		t.Helper()
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		for _, ev := range evs {
			b, _ := json.Marshal(ev)
			_, _ = f.Write(append(b, '\n'))
		}
	}
	rawLines := func(path string) []AuditEvent {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var out []AuditEvent
		for _, ln := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			var ev AuditEvent
			if err := json.Unmarshal([]byte(ln), &ev); err != nil {
				t.Fatal(err)
			}
			out = append(out, ev)
		}
		return out
	}

	// 正常链
	path := filepath.Join(dir, "ok.log")
	for _, ev := range base {
		if err := AppendAudit(path, ev); err != nil {
			t.Fatal(err)
		}
	}
	hashed := rawLines(path)

	// 篡改中间行内容（不改 hash）
	tampered := append([]AuditEvent(nil), hashed...)
	tampered[1].Detail = "tampered"
	tp := filepath.Join(dir, "tampered.log")
	write(tp, tampered)
	vr, err := VerifyAuditFile(tp)
	if err != nil || vr.OK || vr.FirstBrokenID == "" || !strings.Contains(vr.Reason, "哈希") {
		t.Fatalf("篡改应被检出: vr=%+v err=%v", vr, err)
	}

	// 删除中间行（前后链接断裂）
	deleted := []AuditEvent{hashed[0], hashed[2]}
	dp := filepath.Join(dir, "deleted.log")
	write(dp, deleted)
	vr, err = VerifyAuditFile(dp)
	if err != nil || vr.OK || !strings.Contains(vr.Reason, "衔接") {
		t.Fatalf("删行断链应被检出: vr=%+v err=%v", vr, err)
	}

	// 尾部哈希不自洽 → 拒绝续链（fail-closed）
	tailTampered := append([]AuditEvent(nil), hashed...)
	tailTampered[2].Detail = "tampered-tail"
	ttp := filepath.Join(dir, "tail-tampered.log")
	write(ttp, tailTampered)
	if err := AppendAudit(ttp, AuditEvent{Event: "device_trusted", Detail: "x"}); err == nil ||
		!strings.Contains(err.Error(), "尾部哈希") {
		t.Fatalf("损坏尾部应拒绝续链, got %v", err)
	}

	// 尾部损坏 JSON → 拒绝续链
	cp := filepath.Join(dir, "corrupt.log")
	if err := os.WriteFile(cp, []byte("{broken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := AppendAudit(cp, AuditEvent{Event: "device_trusted"}); err == nil {
		t.Fatal("损坏尾部 JSON 应拒绝续链")
	}
}

func TestVerifyAuditLegacyPrefix(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.log")
	legacy := AuditEvent{
		Time:  time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
		Event: "device_trusted", NodeID: testNodeID("legacy"), Detail: "old",
	}
	b, _ := json.Marshal(legacy)
	if err := os.WriteFile(path, append(b, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := AppendAudit(path, AuditEvent{Event: "device_revoked", NodeID: testNodeID("legacy"), Detail: "new"}); err != nil {
		t.Fatal(err)
	}
	evs := ReadAuditTail(path, 10)
	if len(evs) != 2 || evs[1].PrevHash != strings.Repeat("0", 64) || evs[1].Hash == "" {
		t.Fatalf("legacy 前缀后新链应从创世锚起: %+v", evs)
	}
	vr, err := VerifyAuditFile(path)
	if err != nil || !vr.OK || vr.Checked != 1 || vr.Legacy != 1 {
		t.Fatalf("legacy 前缀校验异常: vr=%+v err=%v", vr, err)
	}
	// 链开始后追加未入链行 → 破损
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"time":"2026-12-20T00:00:00Z","event":"device_trusted"}` + "\n")
	_ = f.Close()
	if vr, err := VerifyAuditFile(path); err != nil || vr.OK || !strings.Contains(vr.Reason, "未入链") {
		t.Fatalf("链后未入链行应检出: vr=%+v err=%v", vr, err)
	}
}

// TestAppendAuditSelfHealsTornTailNUL #170：存储层尾部撕裂（soak 实测形态：
// 末条完整行后延展 ~461B NUL、无结尾换行）——AppendAudit 续链前自动移存截断，
// 撕裂字节留证 audit.log.torn-*，链正常续上且 verify 恢复全绿。
func TestAppendAuditSelfHealsTornTailNUL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	base := []AuditEvent{
		{Time: time.Date(2026, 12, 24, 19, 0, 1, 0, time.UTC), Event: "device_trusted", NodeID: testNodeID("torn"), Detail: "a"},
		{Time: time.Date(2026, 12, 24, 19, 0, 2, 0, time.UTC), Event: "sync_completed", NodeID: testNodeID("torn"), Detail: "b"},
	}
	for _, ev := range base {
		if err := AppendAudit(path, ev); err != nil {
			t.Fatal(err)
		}
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(bytes.Repeat([]byte{0}, 461)); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// verify 先分级 torn_tail（不误报篡改）
	vr, err := VerifyAuditFile(path)
	if err != nil || vr.OK || vr.Status != AuditStatusTornTail || vr.Checked != 2 || vr.FirstBrokenID != "line:3" {
		t.Fatalf("撕裂应判 torn_tail: vr=%+v err=%v", vr, err)
	}
	if !strings.Contains(vr.Reason, "尾部撕裂") {
		t.Fatalf("torn_tail reason 应点名撕裂: %q", vr.Reason)
	}

	// AppendAudit 自愈续链
	if err := AppendAudit(path, AuditEvent{Time: time.Date(2026, 12, 24, 19, 0, 3, 0, time.UTC), Event: "sync_failed", NodeID: testNodeID("torn"), Detail: "c"}); err != nil {
		t.Fatalf("撕裂后追加应自愈续链: %v", err)
	}
	torns, _ := filepath.Glob(path + ".torn-*")
	if len(torns) != 1 {
		t.Fatalf("撕裂字节应移存 torn-*: %v", torns)
	}
	tb, err := os.ReadFile(torns[0])
	if err != nil || len(tb) != 461 {
		t.Fatalf("移存撕裂字节不符: n=%d err=%v", len(tb), err)
	}
	evs := ReadAuditTail(path, 10)
	if len(evs) != 3 || evs[2].Event != "sync_failed" {
		t.Fatalf("自愈后续链异常: %+v", evs)
	}
	if vr, err := VerifyAuditFile(path); err != nil || !vr.OK || vr.Status != AuditStatusOK || vr.Checked != 3 {
		t.Fatalf("自愈后 verify 应全绿: vr=%+v err=%v", vr, err)
	}
}

// TestAppendAuditSelfHealsPartialJSONTornTail：撕裂形态为半行 JSON（无结尾换行）。
func TestAppendAuditSelfHealsPartialJSONTornTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := AppendAudit(path, AuditEvent{Time: time.Date(2026, 12, 24, 19, 0, 1, 0, time.UTC), Event: "device_trusted", NodeID: testNodeID("torn"), Detail: "a"}); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"time":"2026-12-24T19:01:00Z","event":"sync_fa`)
	_ = f.Close()

	if vr, err := VerifyAuditFile(path); err != nil || vr.Status != AuditStatusTornTail {
		t.Fatalf("半行 JSON 应判 torn_tail: vr=%+v err=%v", vr, err)
	}
	if err := AppendAudit(path, AuditEvent{Time: time.Date(2026, 12, 24, 19, 0, 2, 0, time.UTC), Event: "sync_failed", NodeID: testNodeID("torn"), Detail: "b"}); err != nil {
		t.Fatalf("半行撕裂后追加应自愈: %v", err)
	}
	if vr, err := VerifyAuditFile(path); err != nil || !vr.OK || vr.Checked != 2 {
		t.Fatalf("自愈后 verify 应全绿: vr=%+v err=%v", vr, err)
	}
}

// TestAppendAuditRefusesTornOnlyFile：整文件无任何完整行（未知形态）保守 fail-closed。
func TestAppendAuditRefusesTornOnlyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, bytes.Repeat([]byte{0}, 100), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := AppendAudit(path, AuditEvent{Event: "device_trusted"}); err == nil ||
		!strings.Contains(err.Error(), "拒绝自动修复") {
		t.Fatalf("全文件无完整行应 fail-closed: %v", err)
	}
}

// TestVerifyAuditGradesBrokenChainMiddle：完整行之间的 JSON 非法判 broken_chain
// （疑似篡改，绝不自愈），即使文件另有尾部撕裂——撕裂分级不得掩盖链破坏。
func TestVerifyAuditGradesBrokenChainMiddle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	for i := 1; i <= 3; i++ {
		if err := AppendAudit(path, AuditEvent{Time: time.Date(2026, 12, 24, 19, 0, i, 0, time.UTC), Event: "device_trusted", NodeID: testNodeID("torn"), Detail: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.SplitN(strings.TrimSpace(string(raw)), "\n", 3)
	corrupted := lines[0] + "\n" + "{garbage\n" + lines[2] + "\n" + strings.Repeat("\x00", 50)
	if err := os.WriteFile(path, []byte(corrupted), 0o600); err != nil {
		t.Fatal(err)
	}
	vr, err := VerifyAuditFile(path)
	if err != nil || vr.OK || vr.Status != AuditStatusBrokenChain || vr.FirstBrokenID != "line:2" {
		t.Fatalf("完整行间破坏应判 broken_chain: vr=%+v err=%v", vr, err)
	}
	// AppendAudit 对尾部撕裂自愈，但绝不触碰完整行间的破坏：续链后 verify 仍 broken_chain
	if err := AppendAudit(path, AuditEvent{Time: time.Date(2026, 12, 24, 19, 0, 9, 0, time.UTC), Event: "sync_failed", NodeID: testNodeID("torn"), Detail: "y"}); err != nil {
		t.Fatalf("尾部撕裂自愈后应可续链: %v", err)
	}
	if vr, err := VerifyAuditFile(path); err != nil || vr.OK || vr.Status != AuditStatusBrokenChain {
		t.Fatalf("链中破坏不得被自愈掩盖: vr=%+v err=%v", vr, err)
	}
}
