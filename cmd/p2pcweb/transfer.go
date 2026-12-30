package main

// 传输编排：父进程把阻塞式 internal/client 跑在 re-exec 的隐藏子模式里
//（--transfer-child），kill 子进程即取消——与桌面端 p2pc sidecar 语义一致，
// 客户端核心（Send/Receive 无 ctx 取消）零改动。同一时刻至多一个传输。

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oagentkit/runtime/progress"
	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/procx"
	"github.com/oekit/pkg/sse"

	"github.com/pigeonbox/p2p/internal/client"
	"github.com/pigeonbox/p2p/internal/logx"
)

// ErrBusy 已有传输进行中。
var ErrBusy = errors.New("已有直传任务进行中，请等待完成或先取消")

// 子进程结果标记行（父进程按行扫描）。
const (
	doneMarker     = "P2PCWEB-DONE"     // 后可跟接收落盘路径
	errorMarker    = "P2PCWEB-ERROR"    // 后为错误信息
	progressMarker = "P2PCWEB-PROGRESS" // 后为 got=/total= 字节进度（不走日志面）
	// 配对码事件行(2026-10-18 spec)：secret 只活在子进程内,父进程/网页只见
	// 4 位配对码与敲门人身份;网页裁决经 stdin 单行协议(y/n)回流子进程。
	pairCodeMarker    = "P2PCWEB-PAIR-CODE"    // 后为 <code> <ttl秒>
	pairRequestMarker = "P2PCWEB-PAIR-REQUEST" // 后为 <node_id> <name(空白已压>)>
	pairStateMarker   = "P2PCWEB-PAIR-STATE"   // 后为 pending|denied|expired
	trustedMarker     = "P2PCWEB-TRUSTED"      // 后为已信任对端 node_id（--trust 成功）
)

// Event SSE 推送事件。
type Event struct {
	Type  string   `json:"type"`            // state | code | pair_code | pair_request | pair_state | trusted | progress | log | exit
	Line  string   `json:"line,omitempty"`  // log：日志行；pair_state：pending|denied|expired
	Code  string   `json:"code,omitempty"`  // code/pair_code：口令或 4 位配对码
	Busy  bool     `json:"busy,omitempty"`  // state：是否有传输进行中
	Role  string   `json:"role,omitempty"`  // state：send | recv | send-pair | recv-pair
	Exit  int      `json:"exit"`            // exit：子进程退出码（0=成功;勿加 omitempty,否则成功态被省略致前端误判失败）
	Paths []string `json:"paths,omitempty"` // exit：接收落盘路径清单（多文件）
	Err   string   `json:"err,omitempty"`   // exit：失败原因
	Got   int64    `json:"got"`             // progress：已传字节
	Total int64    `json:"total"`           // progress：总字节（0=未知,界面转圈）
	TTL   int64    `json:"ttl,omitempty"`   // pair_code：配对码剩余秒数
	From  string   `json:"from,omitempty"`  // pair_request：敲门方 node_id；trusted：已信任对端 node_id
	Name  string   `json:"name,omitempty"`  // pair_request：敲门方显示名
	Files []string `json:"files,omitempty"` // inbox_saved：投递落盘文件名清单
	// ShortID pair_request/trusted：短 ID+校验位（p2p#90；client.ShortNodeID 下发，
	// 与敲门方 CLI 自显同串——JS 只展示不重算，保证两端逐字一致）。
	ShortID string `json:"short_id,omitempty"`

	// 目录同步事件（sync_scan / sync_done / sync_error）字段。
	FolderID          string `json:"folder_id,omitempty"`
	PeerShortID       string `json:"peer_short_id,omitempty"`
	Added             int    `json:"added,omitempty"`
	Updated           int    `json:"updated,omitempty"`
	Deleted           int    `json:"deleted,omitempty"`
	Unchanged         int    `json:"unchanged,omitempty"`
	FilesUpdated      int    `json:"files_updated,omitempty"`
	FilesSkipped      int    `json:"files_skipped,omitempty"`
	Conflicts         int    `json:"conflicts,omitempty"`
	BytesReceived     int64  `json:"bytes_received,omitempty"`
	BytesServed       int64  `json:"bytes_served,omitempty"`
	WireBytesReceived int64  `json:"wire_bytes_received,omitempty"`
	WireBytesServed   int64  `json:"wire_bytes_served,omitempty"`
	Streams           int    `json:"streams,omitempty"`
}

// Manager 单会话传输管理器。
type Manager struct {
	mu          sync.Mutex
	cmd         *exec.Cmd
	stdin       io.WriteCloser // 配对子进程裁决管道(非配对模式为 nil)
	running     bool
	pairPending bool   // 是否有未决 PAIR-REQUEST 待网页裁决（p2p#81）
	role        string // send | recv | send-pair | recv-pair
	code        string
	logLevel    string   // 传输子进程日志级别(透传 --log-level;空=不传,子进程走缺省/env)
	donePaths   []string // 全部落盘路径
	cleanup     func()

	// bus 事件总线（oagentkit/runtime/progress，2026-12-09 收编手搓实现）：
	// 泛型发布订阅，每订阅者 64 缓冲、满则丢弃、发布永不阻塞——与原手搓
	// map+select 语义逐字一致，且 Dropped() 让「慢消费者丢行」从不可见变可观测。
	// unsubs 记录每条订阅通道的退订函数（progress.Bus.Subscribe 的 ctx 取消态
	// 退订不够用：本处订阅恒用 Background，退订必须显式调 cancel）。
	bus    *progress.Bus[Event]
	unsubs map[<-chan Event]func()

	subMu sync.Mutex // 只保护 unsubs 的增删；Bus 自身并发安全

	// SSE 游标与回放窗口（oekit/pkg/sse）：事件 ID 从 1 单调递增；断线重连
	// 带 Last-Event-ID 时补发窗口内漏帧；首连/陈旧游标返回当前状态快照。
	// 实时面 Hub 对慢消费者断流（客户端带游标重连补窗），与业务订阅总线分离。
	sseOnce    sync.Once
	sseHub     *sse.Hub
	eventMu    sync.Mutex
	nextID     uint64
	lastID     uint64
	replayQ    []sse.Event
	replaySize int
}

const (
	sseReplayCapacity  = 256
	sseReplayMaxBytes  = 1 << 20 // F6：回放窗口总字节上限（防大日志帧占内存）
	sseHeartbeatPeriod = 15 * time.Second
)

func NewManager() *Manager {
	return &Manager{
		bus:     progress.NewBus[Event](),
		unsubs:  make(map[<-chan Event]func()),
		sseHub:  sse.NewHub(sse.WithSubscriberBuffer(64)),
		replayQ: make([]sse.Event, 0, sseReplayCapacity),
	}
}

func (m *Manager) Busy() bool   { m.mu.Lock(); defer m.mu.Unlock(); return m.running }
func (m *Manager) Role() string { m.mu.Lock(); defer m.mu.Unlock(); return m.role }
func (m *Manager) Code() string { m.mu.Lock(); defer m.mu.Unlock(); return m.code }

// Dropped 事件总线的累计丢弃数（慢消费者导致的 Event 丢失量，SSE 面可观测）。
func (m *Manager) Dropped() int64 { return m.bus.Dropped() }

// Subscribe 订阅事件流。通道缓冲 64，慢消费者丢行不阻塞传输。
func (m *Manager) Subscribe() <-chan Event {
	ch, cancel := m.bus.Subscribe(context.Background())
	m.subMu.Lock()
	m.unsubs[ch] = cancel
	m.subMu.Unlock()
	return ch
}

func (m *Manager) Unsubscribe(ch <-chan Event) {
	m.subMu.Lock()
	if cancel, ok := m.unsubs[ch]; ok {
		cancel()
		delete(m.unsubs, ch)
	}
	m.subMu.Unlock()
}

func (m *Manager) broadcast(ev Event) {
	if m.bus != nil {
		m.bus.Publish(ev)
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	m.eventMu.Lock()
	m.nextID++
	id := m.nextID
	m.lastID = id
	se := sse.Event{ID: id, Data: string(data)}
	m.replayQ = append(m.replayQ, se)
	m.replaySize += len(se.Data)
	for len(m.replayQ) > 1 && (len(m.replayQ) > sseReplayCapacity || m.replaySize > sseReplayMaxBytes) {
		m.replaySize -= len(m.replayQ[0].Data)
		m.replayQ = m.replayQ[1:]
	}
	m.eventMu.Unlock()
	m.ensureSSEHub().Emit(se)
}

func (m *Manager) ensureSSEHub() *sse.Hub {
	m.sseOnce.Do(func() {
		if m.sseHub == nil {
			m.sseHub = sse.NewHub(sse.WithSubscriberBuffer(64))
		}
	})
	return m.sseHub
}

// snapshotSSEEvent 生成当前状态快照（首连/游标重置用），消耗一个事件 ID
// 以保持与实时帧同一单调游标空间。
func (m *Manager) snapshotSSEEvent() sse.Event {
	ev := Event{Type: "state", Code: m.Code(), Busy: m.Busy(), Role: m.Role()}
	data, merr := json.Marshal(ev)
	if merr != nil {
		data = []byte(`{"type":"state"}`)
	}
	m.eventMu.Lock()
	m.nextID++
	id := m.nextID
	m.lastID = id
	m.eventMu.Unlock()
	return sse.Event{ID: id, Data: string(data)}
}

// replaySSEEvents 游标回放：after==0（首连）返回当前状态快照；否则返回
// 回放窗口内 ID > after 的漏帧（按 ID 升序）。
func (m *Manager) replaySSEEvents(_ context.Context, after uint64) []sse.Event {
	if after == 0 {
		return []sse.Event{m.snapshotSSEEvent()}
	}
	m.eventMu.Lock()
	defer m.eventMu.Unlock()
	if after >= m.lastID {
		return nil
	}
	out := make([]sse.Event, 0, len(m.replayQ))
	for _, ev := range m.replayQ {
		if ev.ID > after {
			out = append(out, ev)
		}
	}
	return out
}

// LastEventID 当前已分配的最大 SSE 事件 ID（用于服务重启后识别陈旧游标）。
func (m *Manager) LastEventID() uint64 {
	m.eventMu.Lock()
	defer m.eventMu.Unlock()
	return m.lastID
}

// SSEResponder 基于 oekit/pkg/sse 的应答器：Hub 实时面 + 游标回放窗口 +
// 15s 心跳注释帧；慢消费者被断流后由客户端带 Last-Event-ID 重连补漏。
func (m *Manager) SSEResponder() *sse.Responder {
	return sse.NewResponder(m.ensureSSEHub(), m.replaySSEEvents,
		sse.WithHeartbeat(sseHeartbeatPeriod),
		sse.WithHeartbeatComment(": ping"),
	)
}

// Start 拉起传输子进程。kind=send|recv；cleanup 在进程退出后执行（临时文件清理）。
// relay 非空/禁打洞透传子模式（服务端默认推导中继；测试注入 fixture 中继保确定性）。
func (m *Manager) Start(kind, registry, code, path, outDir, relay string, noPunch, trust bool, cleanup func()) error {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return ErrBusy
	}
	self, err := os.Executable()
	if err != nil {
		m.mu.Unlock()
		return fmt.Errorf("定位自身可执行文件: %w", err)
	}
	// 统一 --k=v 形式：便于 go test 二进制以 TestMain 分发子模式（见 e2e_test.go）
	// ⚠️ 口令**不走 argv**：argv 在 Linux 上对同机任意账号可读（/proc/<pid>/cmdline
	// 默认全员可读），而口令是唯一 bearer 凭据（同机低权账号读到即可抢先接入
	// 信道取走文件）。口令经 PB_P2P_CODE 环境变量传给子进程（env 仅进程属主
	// 可读），子进程侧由 resolveChildCode 解析（2026-10-26 审计 P1）。
	args := []string{"--transfer-child=" + kind, "--registry=" + registry}
	if m.logLevel != "" {
		args = append(args, "--log-level="+m.logLevel)
	}
	if kind == "send" || kind == "send-pair" {
		args = append(args, "--path="+path)
	} else {
		args = append(args, "--out="+outDir)
	}
	if relay != "" {
		args = append(args, "--relay="+relay)
	}
	if noPunch {
		args = append(args, "--no-punch")
	}
	if trust {
		args = append(args, "--trust")
	}
	cmd := exec.Command(self, args...)
	// 子进程环境按 oekit/pkg/procx 白名单最小化（不继承父进程全量 env：
	// 宿主是常驻服务，可能携带云凭据/内部 token 等与本传输无关的敏感变量）。
	// 保留 p2pc/传输运行所需变量（HOME/TMP/代理/CA/语言等由 ChildEnv 基础
	// 白名单提供；XDG_CACHE_HOME 影响默认 node.key 位置，PB_P2P_* 按名放行）；
	// 口令经字面注入 PB_P2P_CODE，不落 argv。
	cmd.Env = procx.ChildEnv([]string{
		"PB_P2P_CODE=" + code,
		"XDG_CACHE_HOME",
		"PB_P2P_DEVICES_FILE",
		"PB_P2P_REGISTRIES",
		"PB_P2P_PROXY",
		"PB_P2P_BEACON_ENABLED",
		"PB_P2P_BEACON_PORT",
		"PB_P2P_LOG_LEVEL",
	})
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		m.mu.Unlock()
		return err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		m.mu.Unlock()
		return err
	}
	// 配对模式需 stdin 裁决回流(网页批准/拒绝);常规模式子进程不读 stdin,
	// 管道闲置无害,统一建管简化分支。
	stdin, err := cmd.StdinPipe()
	if err != nil {
		m.mu.Unlock()
		return err
	}
	if err := cmd.Start(); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("启动传输: %w", err)
	}
	isPair := kind == "send-pair" || kind == "recv-pair" || kind == "recv-pair-creator"
	startCode := code
	if isPair {
		startCode = "" // 配对码由子进程铸出后经 PAIR-CODE 标记行回传
	}
	m.cmd, m.stdin, m.running, m.pairPending, m.role, m.code, m.donePaths, m.cleanup =
		cmd, stdin, true, false, kind, startCode, nil, cleanup
	m.mu.Unlock()

	if !isPair {
		m.broadcast(Event{Type: "code", Code: code})
	}
	// 三协程 GoSafeLabeled:panic 走全局 panic handler 带标签,不静默打死 p2pcweb
	async.GoSafeLabeled("p2pcweb-pipe-stdout", func() { m.pipe(stdout) })
	async.GoSafeLabeled("p2pcweb-pipe-stderr", func() { m.pipe(stderr) })
	async.GoSafeLabeled("p2pcweb-wait", func() { m.wait() })
	return nil
}

// Cancel 终止当前传输。返回是否确有进程被终止。
func (m *Manager) Cancel() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.running || m.cmd == nil || m.cmd.Process == nil {
		return false
	}
	_ = m.cmd.Process.Kill()
	return true
}

// pipe 子进程输出 → 日志事件；标记行单独处理：DONE 记录接收落盘路径，
// PROGRESS 转结构化进度事件（字节计数走事件通道,不进日志面刷屏），
// PAIR-* 转配对事件（配对码/敲门人/状态）。
func (m *Manager) pipe(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, doneMarker) {
			paths := parseDonePaths(line)
			m.mu.Lock()
			m.donePaths = paths
			m.mu.Unlock()
			continue
		}
		if got, total, ok := parseProgressLine(line); ok {
			m.broadcast(Event{Type: "progress", Got: got, Total: total})
			continue
		}
		if code, ttl, ok := parsePairCodeLine(line); ok {
			m.setPairCode(code, ttl)
			continue
		}
		if from, name, ok := parsePairRequestLine(line); ok {
			m.mu.Lock()
			m.pairPending = true
			m.mu.Unlock()
			// short_id（p2p#90）：服务端算好下发——算法单源 client.ShortNodeID，
			// 网页与敲门方 CLI 屏显同串；旧前端缺字段时 JS 回退 slice(0,8)。
			m.broadcast(Event{Type: "pair_request", From: from, Name: name, ShortID: client.ShortNodeID(from)})
			continue
		}
		if state, ok := parsePairStateLine(line); ok {
			if state == "denied" || state == "expired" {
				m.mu.Lock()
				m.pairPending = false
				m.mu.Unlock()
			}
			m.broadcast(Event{Type: "pair_state", Line: state})
			continue
		}
		if nodeID, ok := parseTrustedLine(line); ok {
			m.broadcast(Event{Type: "trusted", From: nodeID, ShortID: client.ShortNodeID(nodeID)})
			continue
		}
		m.broadcast(Event{Type: "log", Line: line})
	}
}

// setPairCode PAIR-CODE 标记行落码并广播（4 位配对码;secret 不出子进程）。
func (m *Manager) setPairCode(code string, ttl int64) {
	m.mu.Lock()
	m.code = code
	m.mu.Unlock()
	m.broadcast(Event{Type: "pair_code", Code: code, TTL: ttl})
}

// ApprovePair 转发网页裁决到配对子进程（stdin 单行协议:y/n）。
// 仅当存在未决 PAIR-REQUEST 时放行并消费待裁决状态，防止双击或无请求时向管道写入
// 多余裁决行错配到下一个敲门请求（p2p#81）。
func (m *Manager) ApprovePair(accept bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.running || m.stdin == nil || !m.pairPending {
		return errors.New("当前无待裁决的配对请求")
	}
	m.pairPending = false
	ans := "n\n"
	if accept {
		ans = "y\n"
	}
	_, err := io.WriteString(m.stdin, ans)
	return err
}

// parsePairCodeLine PAIR-CODE 标记行 → (code, ttl秒)。第三段缺失时 ttl=0
// （前端不显示倒计时,仅降级体验）。
func parsePairCodeLine(line string) (code string, ttl int64, ok bool) {
	if !strings.HasPrefix(line, pairCodeMarker) {
		return "", 0, false
	}
	f := strings.Fields(strings.TrimPrefix(line, pairCodeMarker))
	if len(f) < 1 {
		return "", 0, false
	}
	if len(f) >= 2 {
		if n, err := strconv.ParseInt(f[1], 10, 64); err == nil && n > 0 {
			ttl = n
		}
	}
	return f[0], ttl, true
}

// parsePairRequestLine PAIR-REQUEST 标记行 → (node_id, name)。显示名压掉
// 空白(单行协议按字段切分;名字仅展示用)。
func parsePairRequestLine(line string) (from, name string, ok bool) {
	f := strings.Fields(strings.TrimPrefix(line, pairRequestMarker))
	if len(f) < 1 || !strings.HasPrefix(line, pairRequestMarker) {
		return "", "", false
	}
	if len(f) >= 2 {
		name = f[1]
	}
	return f[0], name, true
}

// parseTrustedLine TRUSTED 标记行 → 已信任对端 node_id。
func parseTrustedLine(line string) (string, bool) {
	if !strings.HasPrefix(line, trustedMarker) {
		return "", false
	}
	f := strings.Fields(strings.TrimPrefix(line, trustedMarker))
	if len(f) < 1 || !client.IsValidNodeID(f[0]) {
		return "", false
	}
	return strings.ToLower(f[0]), true
}

// parsePairStateLine PAIR-STATE 标记行 → pending|denied|expired。
func parsePairStateLine(line string) (string, bool) {
	if !strings.HasPrefix(line, pairStateMarker) {
		return "", false
	}
	st := strings.TrimSpace(strings.TrimPrefix(line, pairStateMarker))
	switch st {
	case "pending", "denied", "expired":
		return st, true
	}
	return "", false
}

// parseDonePaths DONE 标记行 → 落盘路径清单。多文件以 \x1f 连接（路径可含
// 空格，控制字节不会出现在文件名）。
func parseDonePaths(line string) []string {
	v := strings.TrimSpace(strings.TrimPrefix(line, doneMarker))
	if v == "" {
		return nil
	}
	return strings.Split(v, "\x1f")
}

// parseProgressLine 解析子进程进度标记行「P2PCWEB-PROGRESS got=N total=M」。
func parseProgressLine(line string) (got, total int64, ok bool) {
	if !strings.HasPrefix(line, progressMarker) {
		return 0, 0, false
	}
	for _, f := range strings.Fields(strings.TrimPrefix(line, progressMarker)) {
		k, v, found := strings.Cut(f, "=")
		if !found {
			continue
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			continue
		}
		switch k {
		case "got":
			got, ok = n, true
		case "total":
			total = n
		}
	}
	return got, total, ok
}

func (m *Manager) wait() {
	err := m.cmd.Wait()
	m.mu.Lock()
	cleanup := m.cleanup
	paths := m.donePaths
	m.running, m.pairPending, m.role, m.code, m.donePaths, m.cleanup = false, false, "", "", nil, nil
	if m.stdin != nil {
		_ = m.stdin.Close() // Wait 后子进程已退出,管道收尾(幂等)
		m.stdin = nil
	}
	m.mu.Unlock()

	exitCode := 0
	msg := ""
	if err != nil {
		exitCode = 1
		msg = err.Error()
		// 非 kill 的失败（对端未接入/网络等）补一行可读原因；kill=用户取消，
		// 界面按取消态处理，不再刷 "signal: killed" 噪音
		if !strings.Contains(msg, "kill") {
			m.broadcast(Event{Type: "log", Line: "✗ " + msg})
		}
	}
	if cleanup != nil {
		cleanup()
	}
	m.broadcast(Event{Type: "exit", Exit: exitCode, Paths: paths, Err: msg})
}

// resolveChildCode 子进程口令来源：--code 旗标（人工调试用）优先，其次
// PB_P2P_CODE env（父进程 Manager 走的硬化通道——argv 不留码）。
func resolveChildCode(flagCode string) string {
	if c := strings.TrimSpace(flagCode); c != "" {
		return c
	}
	return strings.TrimSpace(os.Getenv("PB_P2P_CODE"))
}

// runTransferChild 隐藏子模式：跑阻塞式 client，日志经 prettyHandler 转
// 人类可读行（去 time=/level= 噪音）供父进程捕获转发界面，进度走独立标记
// 行，结尾输出 DONE/ERROR 标记行。返回进程退出码。
// 日志级别由 --log-level 旗标传入(父进程校验后透传;缺省 info/env)。
func runTransferChild(o *options) int {
	lv, err := logx.Parse(o.logLevel)
	if err != nil {
		return childFail(err) // 理论不可达:main 已在分发前校验
	}
	slog.SetDefault(slog.New(&prettyHandler{w: os.Stdout, level: lv}))
	o.code = resolveChildCode(o.code)
	c, err := client.New(client.Options{Registry: o.registry, RelayAddr: o.relay, DisablePunch: o.noPunch})
	if err != nil {
		return childFail(err)
	}
	switch o.child {
	case "send":
		if _, err := c.Send([]string{o.path}, strings.ToUpper(o.code)); err != nil {
			return childFail(err)
		}
		if err := childTrustPeer(c, o.trust, ""); err != nil {
			return childFail(err)
		}
		fmt.Println(doneMarker)
	case "recv":
		files, err := c.Receive(strings.ToUpper(strings.TrimSpace(o.code)), o.outDir)
		if err != nil {
			return childFail(err)
		}
		if len(files) == 0 {
			return childFail(fmt.Errorf("未收到文件"))
		}
		if err := childTrustPeer(c, o.trust, ""); err != nil {
			return childFail(err)
		}
		fmt.Println(doneMarker + " " + strings.Join(files, "\x1f"))
	case "send-pair":
		// 配对码发送：铸码/敲门事件走标记行,网页裁决经 stdin 单行回流。
		// secret 全程只在本进程内——stdout 只出 4 位配对码。
		rd := bufio.NewReader(os.Stdin)
		peerName := ""
		if _, err := c.SendPaired([]string{o.path}, client.PairCallbacks{
			OnCode: func(code string, ttl time.Duration) {
				fmt.Printf("%s %s %d\n", pairCodeMarker, code, int64(ttl/time.Second))
			},
			OnRequest: func(req client.PairRequestView) bool {
				fmt.Printf("%s %s %s\n", pairRequestMarker, req.NodeID, compactMarkerArg(req.Name))
				line, rerr := rd.ReadString('\n')
				if rerr != nil {
					return false // stdin 断(父进程退出/kill)=放弃
				}
				if strings.TrimSpace(line) == "y" {
					peerName = req.Name
					return true
				}
				return false
			},
			OnDenied: func(client.PairRequestView) {
				fmt.Printf("%s denied\n", pairStateMarker)
			},
			OnExpired: func() {
				fmt.Printf("%s expired\n", pairStateMarker)
			},
		}); err != nil {
			return childFail(err)
		}
		if err := childTrustPeer(c, o.trust, peerName); err != nil {
			return childFail(err)
		}
		fmt.Println(doneMarker)
	case "recv-pair":
		files, err := c.ReceivePaired(strings.ToUpper(strings.TrimSpace(o.code)), o.outDir, client.PairCallbacks{
			OnPending: func() {
				fmt.Printf("%s pending\n", pairStateMarker)
			},
		})
		if err != nil {
			return childFail(err)
		}
		if len(files) == 0 {
			return childFail(fmt.Errorf("未收到文件"))
		}
		if err := childTrustPeer(c, o.trust, ""); err != nil {
			return childFail(err)
		}
		fmt.Println(doneMarker + " " + strings.Join(files, "\x1f"))
	case "recv-pair-creator":
		// 反向亮码收件:本端铸 4 位码等待对方敲码推送,接受门在本端(stdin 裁决)。
		// 全程复用单个 bufio.Reader（与 send-pair 一致，p2p#81），避免单请求新建 reader
		// 吞掉预读缓冲导致后续裁决错位。
		rd := bufio.NewReader(os.Stdin)
		peerName := ""
		files, err := c.ReceivePairedAsCreator(o.outDir, client.PairCallbacks{
			OnCode: func(code string, ttl time.Duration) {
				fmt.Printf("%s %s %d\n", pairCodeMarker, code, int64(ttl/time.Second))
			},
			OnRequest: func(req client.PairRequestView) bool {
				fmt.Printf("%s %s %s\n", pairRequestMarker, req.NodeID, compactMarkerArg(req.Name))
				line, rerr := rd.ReadString('\n')
				if rerr != nil {
					return false // stdin 断(父进程退出/kill)=放弃
				}
				if strings.TrimSpace(line) == "y" {
					peerName = req.Name
					return true
				}
				return false
			},
			OnDenied: func(client.PairRequestView) {
				fmt.Printf("%s denied\n", pairStateMarker)
			},
			OnExpired: func() {
				fmt.Printf("%s expired\n", pairStateMarker)
			},
		})
		if err != nil {
			return childFail(err)
		}
		if len(files) == 0 {
			return childFail(fmt.Errorf("未收到文件"))
		}
		if err := childTrustPeer(c, o.trust, peerName); err != nil {
			return childFail(err)
		}
		fmt.Println(doneMarker + " " + strings.Join(files, "\x1f"))
	default:
		return childFail(fmt.Errorf("未知传输子模式 %q", o.child))
	}
	return 0
}

// childTrustPeer --trust 落地：会话成功后把对端 node_id/链路密钥写入设备表
// 并回调 TRUSTED 标记行（网页「我的设备」刷新 + toast）。
func childTrustPeer(c *client.Client, enabled bool, name string) error {
	if !enabled {
		return nil
	}
	rec, err := client.TrustPeerFromSession(c, "", name)
	if err != nil {
		return err
	}
	fmt.Printf("%s %s\n", trustedMarker, rec.NodeID)
	return nil
}

// compactMarkerArg 显示名压成单字段（空白折叠为 _;PAIR-REQUEST 单行协议按
// 字段切分,名字仅展示用）。
func compactMarkerArg(name string) string {
	return strings.Join(strings.Fields(name), "_")
}

// prettyHandler 子进程日志整形：普通记录输出「· 消息  k=v」，警告/错误加
// ⚠/✗ 前缀；「传输进度」记录不进日志面，改写为进度标记行由父进程结构化
// 消费（界面渲染进度条而非滚日志）。
// level 控制启用的最低级别(零值 = LevelInfo,与历史缺省一致)。
type prettyHandler struct {
	w     io.Writer
	mu    sync.Mutex
	level slog.Level
}

func (h *prettyHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }

func (h *prettyHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	if r.Message == "传输进度" {
		var got, total int64
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "got":
				got = a.Value.Int64()
			case "total":
				total = a.Value.Int64()
			}
			return true
		})
		fmt.Fprintf(&b, "%s got=%d total=%d\n", progressMarker, got, total)
	} else {
		switch {
		case r.Level >= slog.LevelError:
			b.WriteString("✗ ")
		case r.Level >= slog.LevelWarn:
			b.WriteString("⚠ ")
		case r.Level < slog.LevelInfo:
			b.WriteString("∴ ") // debug:排障细节,与信息行区分
		default:
			b.WriteString("· ")
		}
		b.WriteString(r.Message)
		r.Attrs(func(a slog.Attr) bool {
			b.WriteString("  " + a.Key + "=" + a.Value.String())
			return true
		})
		b.WriteByte('\n')
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := io.WriteString(h.w, b.String())
	return err
}

func (h *prettyHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *prettyHandler) WithGroup(string) slog.Handler      { return h }

func childFail(err error) int {
	fmt.Printf("%s %v\n", errorMarker, err)
	return 1
}
