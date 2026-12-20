package client

// 审计日志读取/写入/哈希链校验（CLI devices audit 与 p2pc-web 我的设备页共用）。
//
// audit.log 为 append-only JSONL（0600，不含口令/会话密钥/文件内容）；
// 自 oekit/pkg/auditchain 引入哈希链：每条记录带 prev_hash/hash（canonical
// 字段序固定，sha256 链接，创世锚 GenesisHash），篡改/删行/断链可由
// VerifyAuditFile 检出。旧的无哈希前缀行保留为 legacy 前缀（其后新行从
// 创世锚起链）；链开始后出现未入链行或损坏行一律判破损。
// ReadAuditTail 只读尾部窗口（最多 128KiB），损坏行按跳过处理（仅展示面）。

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oekit/pkg/auditchain"
)

// AuditEvent 审计日志单行（JSONL）。不含口令/会话密钥/文件内容。
type AuditEvent struct {
	Time     time.Time `json:"time"`
	Event    string    `json:"event"`
	NodeID   string    `json:"node_id,omitempty"`
	Detail   string    `json:"detail,omitempty"`
	PrevHash string    `json:"prev_hash,omitempty"`
	Hash     string    `json:"hash,omitempty"`
}

var (
	auditAppendMu sync.Mutex
	auditChain    = mustAuditChain()
)

func mustAuditChain() *auditchain.Chain[AuditEvent] {
	c, err := auditchain.NewChain(func(ev AuditEvent) []string {
		return []string{
			ev.Time.UTC().Format(time.RFC3339Nano),
			sanitizeAuditCanonical(ev.Event),
			ev.NodeID,
			sanitizeAuditCanonical(ev.Detail),
			ev.PrevHash,
		}
	})
	if err != nil {
		panic(err)
	}
	return c
}

func sanitizeAuditCanonical(s string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '\x1f', '\n', '\r':
			return ' '
		}
		return r
	}, s)
}

// lastAuditHash 读审计日志尾部最后一个有效事件哈希作为下一条 prev_hash：
// 文件缺失/空/尾部仍是旧的无哈希行 → GenesisHash；尾部行损坏/哈希不自洽
// 一律 fail-closed（拒绝在不可信尾部继续续链）。
func lastAuditHash(auditPath string) (string, error) {
	f, err := os.Open(auditPath)
	if err != nil {
		if os.IsNotExist(err) {
			return auditchain.GenesisHash, nil
		}
		return "", fmt.Errorf("打开审计日志: %w", err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("审计日志状态: %w", err)
	}
	if fi.Size() == 0 {
		return auditchain.GenesisHash, nil
	}
	const tailWindow = 128 << 10
	off := int64(0)
	if fi.Size() > tailWindow {
		off = fi.Size() - tailWindow
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return "", fmt.Errorf("审计日志定位: %w", err)
	}
	b, err := io.ReadAll(io.LimitReader(f, tailWindow))
	if err != nil {
		return "", fmt.Errorf("审计日志读取: %w", err)
	}
	lines := strings.Split(string(b), "\n")
	start := 0
	if off > 0 && len(lines) > 0 {
		start = 1 // 窗口起点可能截在行中间，丢首行
	}
	var lastLine string
	for i := len(lines) - 1; i >= start; i-- {
		if strings.TrimSpace(lines[i]) != "" {
			lastLine = lines[i]
			break
		}
	}
	if lastLine == "" {
		return auditchain.GenesisHash, nil
	}
	var ev AuditEvent
	if err := json.Unmarshal([]byte(lastLine), &ev); err != nil {
		return "", fmt.Errorf("审计日志尾部行损坏: %w", err)
	}
	if ev.Hash == "" {
		return auditchain.GenesisHash, nil
	}
	if want := auditChain.HashRow(ev); ev.Hash != want {
		return "", fmt.Errorf("审计日志尾部哈希不匹配（文件可能被篡改或损坏）")
	}
	return ev.Hash, nil
}

// AppendAudit 追加一条审计事件（0600，O_APPEND，单行 JSON + 哈希链）。
func AppendAudit(auditPath string, ev AuditEvent) error {
	if strings.TrimSpace(auditPath) == "" {
		return fmt.Errorf("审计日志路径为空")
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	ev.Time = auditchain.NormalizeTs(ev.Time)
	if ev.Event == "" {
		return fmt.Errorf("审计事件缺少 event")
	}
	if ev.NodeID != "" {
		if id, err := normalizeNodeID(ev.NodeID); err == nil {
			ev.NodeID = id
		}
	}
	if err := os.MkdirAll(filepath.Dir(auditPath), 0o700); err != nil {
		return fmt.Errorf("创建审计目录: %w", err)
	}
	auditAppendMu.Lock()
	defer auditAppendMu.Unlock()
	// F5：跨进程追加互斥（本地文件锁），防止多进程并发写导致哈希链分叉。
	lock, lerr := acquireLocalFileLock(auditPath+".lock", 5*time.Second, 30*time.Second)
	if lerr != nil {
		return fmt.Errorf("审计日志写锁: %w", lerr)
	}
	defer lock.release()
	prev, err := lastAuditHash(auditPath)
	if err != nil {
		return err
	}
	ev.PrevHash = prev
	ev.Hash = ""
	ev.Hash = auditChain.HashRow(ev)
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(auditPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return nil
}

// AuditVerifyResult 审计日志哈希链校验结果（CLI/网页共用）。
type AuditVerifyResult struct {
	OK            bool   `json:"ok"`
	Checked       int64  `json:"checked"`
	Legacy        int64  `json:"legacy,omitempty"`
	FirstBrokenID string `json:"first_broken_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// VerifyAuditFile 校验审计日志哈希链完整性：跳过无哈希的 legacy 前缀
// （计入 Legacy），从其后的首条哈希记录起按创世锚逐行重算 + 前后链接核对；
// 链开始后出现未入链行/损坏行/断链即判破损（首个断点即停）。
func VerifyAuditFile(auditPath string) (AuditVerifyResult, error) {
	res := AuditVerifyResult{OK: true}
	if strings.TrimSpace(auditPath) == "" {
		return res, fmt.Errorf("审计日志路径为空")
	}
	f, err := os.Open(auditPath)
	if err != nil {
		if os.IsNotExist(err) {
			return res, nil
		}
		return res, fmt.Errorf("打开审计日志: %w", err)
	}
	defer func() { _ = f.Close() }()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	var records []auditchain.Record
	chainStarted := false
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev AuditEvent
		if jerr := json.Unmarshal([]byte(line), &ev); jerr != nil {
			res.OK = false
			res.Checked = int64(len(records))
			res.FirstBrokenID = "line:" + strconv.Itoa(lineNo)
			res.Reason = "记录 JSON 非法"
			return res, nil
		}
		if ev.Hash == "" {
			if !chainStarted {
				res.Legacy++
				continue
			}
			res.OK = false
			res.Checked = int64(len(records) + 1)
			res.FirstBrokenID = "line:" + strconv.Itoa(lineNo)
			res.Reason = "哈希链开始后出现未入链记录"
			return res, nil
		}
		chainStarted = true
		records = append(records, auditchain.Record{
			ID:        "line:" + strconv.Itoa(lineNo),
			Canonical: auditChain.Canonicalize(ev),
			PrevHash:  ev.PrevHash,
			Hash:      ev.Hash,
		})
	}
	if err := sc.Err(); err != nil {
		return res, fmt.Errorf("扫描审计日志: %w", err)
	}
	vr, err := auditchain.Verify(auditchain.SliceSource(records))
	if err != nil {
		return res, err
	}
	res.OK = vr.OK
	res.Checked = vr.Checked
	res.FirstBrokenID = vr.FirstBrokenID
	res.Reason = vr.Reason
	return res, nil
}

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
