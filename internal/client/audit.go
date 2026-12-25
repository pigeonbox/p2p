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
	"log/slog"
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

// repairAuditTornTail 续链前自愈「尾部撕裂」（#170）：存储层尾部数据页丢失会
// 在最后一条完整行之后留下无结尾换行的残段（soak 实测 ~461B NUL 延展形态，
// rpi+local-path PVC；AppendAudit 的 O_APPEND+双锁不可能产生该形态）。
// JSONL 纪律是单次 write(line+'\n')——无结尾 '\n' 即该字节从未作为记录提交、
// 不在哈希链内，截断不影响链完整性；撕裂字节原样移存
// audit.log.torn-<UTC时间戳>（0600）留证后截断到最后一完整行。
// 尾窗内无任何换行（撕裂 > 窗口或整文件无一行提交）属未知形态，保守 fail-closed。
// 调用方必须持有 auditAppendMu + audit.log.lock（与追加同锁，防并发撕裂误判）。
func repairAuditTornTail(auditPath string) (repaired bool, tornBytes int64, err error) {
	f, err := os.OpenFile(auditPath, os.O_RDWR, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return false, 0, nil
		}
		return false, 0, fmt.Errorf("打开审计日志: %w", err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return false, 0, fmt.Errorf("审计日志状态: %w", err)
	}
	if fi.Size() == 0 {
		return false, 0, nil
	}
	const tailWindow = 128 << 10
	off := int64(0)
	if fi.Size() > tailWindow {
		off = fi.Size() - tailWindow
	}
	b := make([]byte, fi.Size()-off)
	if _, err := f.ReadAt(b, off); err != nil {
		return false, 0, fmt.Errorf("审计日志读取: %w", err)
	}
	lastNL := -1
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == '\n' {
			lastNL = i
			break
		}
	}
	if lastNL < 0 {
		return false, 0, fmt.Errorf("审计日志尾部 %d 字节内无任何完整行，拒绝自动修复（请人工核查 %s）", len(b), auditPath)
	}
	fragStart := off + int64(lastNL) + 1
	frag := fi.Size() - fragStart
	if frag <= 0 {
		return false, 0, nil // 文件以换行结尾：无撕裂
	}
	torn := make([]byte, frag)
	if _, err := f.ReadAt(torn, fragStart); err != nil {
		return false, 0, fmt.Errorf("撕裂尾部读取: %w", err)
	}
	tornPath := auditPath + ".torn-" + time.Now().UTC().Format("20060102T150405.000000000")
	if err := os.WriteFile(tornPath, torn, 0o600); err != nil {
		return false, 0, fmt.Errorf("撕裂尾部移存: %w", err)
	}
	if err := f.Truncate(fragStart); err != nil {
		return false, 0, fmt.Errorf("撕裂尾部截断: %w", err)
	}
	return true, frag, nil
}

// AppendAudit 追加一条审计事件（0600，O_APPEND，单行 JSON + 哈希链）。
// 续链前先自愈尾部撕裂（#170）：撕裂行从未提交哈希，移存留证后截断续链；
// 完整行之间的哈希断链/删行仍 fail-closed（疑似篡改，绝不自动「修复」）。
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
	if repaired, frag, rerr := repairAuditTornTail(auditPath); rerr != nil {
		return fmt.Errorf("审计尾部自检: %w", rerr)
	} else if repaired {
		slog.Warn("审计日志尾部撕裂已自愈（撕裂字节移存，续链恢复）",
			"path", auditPath, "torn_bytes", frag)
	}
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
// Status 分级（#170）：ok=全链完整；torn_tail=尾部撕裂（无结尾换行的未提交残段，
// 可自愈——AppendAudit 续链前会自动移存截断）；broken_chain=完整行间 JSON 非法/
// 未入链/哈希断链（疑似篡改，必须人工介入，绝不自愈）。
type AuditVerifyResult struct {
	OK            bool   `json:"ok"`
	Status        string `json:"status"` // ok | torn_tail | broken_chain
	Checked       int64  `json:"checked"`
	Legacy        int64  `json:"legacy,omitempty"`
	FirstBrokenID string `json:"first_broken_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// 审计分级常量（AuditVerifyResult.Status）。
const (
	AuditStatusOK          = "ok"
	AuditStatusTornTail    = "torn_tail"
	AuditStatusBrokenChain = "broken_chain"
)

// auditTornTailOffset 返回尾部撕裂残段的起始偏移（最后一个 '\n' 之后）、残段
// 字节数与是否存在：JSONL 纪律下合法文件必以 '\n' 结尾，否则末段为未提交残段
// （#170）。尾窗内找不到任何换行时返回错误（未知形态，交人工）。
func auditTornTailOffset(f *os.File) (fragStart, tornBytes int64, hasTorn bool, err error) {
	fi, err := f.Stat()
	if err != nil {
		return 0, 0, false, fmt.Errorf("审计日志状态: %w", err)
	}
	if fi.Size() == 0 {
		return 0, 0, false, nil
	}
	const tailWindow = 128 << 10
	off := int64(0)
	if fi.Size() > tailWindow {
		off = fi.Size() - tailWindow
	}
	b := make([]byte, fi.Size()-off)
	if _, err := f.ReadAt(b, off); err != nil {
		return 0, 0, false, fmt.Errorf("审计日志读取: %w", err)
	}
	lastNL := -1
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == '\n' {
			lastNL = i
			break
		}
	}
	if lastNL < 0 {
		return 0, 0, false, fmt.Errorf("审计日志尾部 %d 字节内无任何完整行，无法分级（请人工核查）", len(b))
	}
	fragStart = off + int64(lastNL) + 1
	return fragStart, fi.Size() - fragStart, fragStart < fi.Size(), nil
}

// VerifyAuditFile 校验审计日志哈希链完整性：跳过无哈希的 legacy 前缀
// （计入 Legacy），从其后的首条哈希记录起按创世锚逐行重算 + 前后链接核对；
// 链开始后出现未入链行/损坏行/断链即判破损（首个断点即停）。
// 分级（#170）：文件末尾无结尾换行的残段属「尾部撕裂」（未提交、不在链内，
// AppendAudit 续链前会自动移存截断）——完整行链完好而仅有残段时判 torn_tail；
// 完整行之间 JSON 非法/未入链/断链一律 broken_chain（疑似篡改，绝不自愈）。
func VerifyAuditFile(auditPath string) (AuditVerifyResult, error) {
	res := AuditVerifyResult{OK: true, Status: AuditStatusOK}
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
	fragStart, tornBytes, hasTorn, ferr := auditTornTailOffset(f)
	if ferr != nil {
		return res, ferr
	}

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	if hasTorn {
		// 只校验已提交的完整行；残段不参与链（与 AppendAudit 自愈口径一致：
		// 残段即使碰巧是完整 JSON 也属未提交，续链时会被移存截断）。
		sc = bufio.NewScanner(io.LimitReader(f, fragStart))
		sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	}
	fail := func(checked int64, lineNo int, reason string) (AuditVerifyResult, error) {
		res.OK = false
		res.Checked = checked
		res.FirstBrokenID = "line:" + strconv.Itoa(lineNo)
		res.Reason = reason
		res.Status = AuditStatusBrokenChain
		return res, nil
	}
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
			return fail(int64(len(records)), lineNo, "记录 JSON 非法")
		}
		if ev.Hash == "" {
			if !chainStarted {
				res.Legacy++
				continue
			}
			return fail(int64(len(records)+1), lineNo, "哈希链开始后出现未入链记录")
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
	res.Checked = vr.Checked
	res.FirstBrokenID = vr.FirstBrokenID
	res.Reason = vr.Reason
	res.OK = vr.OK
	res.Status = AuditStatusOK
	if !vr.OK {
		res.OK = false
		res.Status = AuditStatusBrokenChain
		return res, nil
	}
	if hasTorn {
		res.OK = false
		res.Status = AuditStatusTornTail
		res.Checked = int64(len(records))
		res.FirstBrokenID = "line:" + strconv.FormatInt(int64(lineNo)+1, 10)
		res.Reason = fmt.Sprintf("尾部撕裂：末尾 %d 字节未提交残段（AppendAudit 将自动移存截断续链）", tornBytes)
	}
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
