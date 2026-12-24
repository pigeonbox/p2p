package main

// 本地服务：回环 HTTP + 内嵌网页 UI + SSE 日志流 + 传输编排 API。
// 安全面：默认仅绑 127.0.0.1；全路由要求启动时生成的随机令牌（恒时比较），
// 回环部署下校验 Host 头防 DNS rebinding；无 CORS 头（同源才可读）。

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/timewheel"
	"github.com/oekit/core/version"
	"github.com/oekit/pkg/pathx"
	"github.com/oekit/pkg/sse"
	"github.com/oekit/pkg/stringx"
	"github.com/pigeonbox/p2p/internal/client"
)

//go:embed web/index.html web/qrcode.js web/inbox.html
var webFS embed.FS

// Server 网页模式服务。
type Server struct {
	token     string
	loopback  bool
	bindHost  string // 实际监听主机（0.0.0.0/::/具体 IP；LAN 接入 URL 推导用）
	port      string
	maxUpload int64
	outDir    string
	relay     string // 透传子模式的中继地址（空=按注册中心 host 推导；测试注入用）
	noPunch   bool   // 透传子模式禁用打洞（默认 false；测试确定性用）
	cfg       *cfgStore
	mgr       *Manager
	shares    *shareTable
	inbox     *inboxTable                 // 浏览器收件链接（一次性投递到接收目录）
	diskFree  func(string) (int64, error) // 可选注入：上传前剩余空间探测（测试）
	pairs     *pairStore                  // 一次性配对码（p2p#58；可多次铸造供 LAN 登录二维码）
	sessions  *sessionStore               // 配对/令牌换来的会话 Cookie（p2p#58）

	// R2 呈现面（Layer B P1）：设备表路径/本机密钥路径（空=走 client 缺省；
	// 测试注入 temp 路径）/ 可选近场 presence 服务。
	devicesPath string
	nodeKeyPath string
	presence    *presenceService

	// P5 目录同步面板：后台单飞同步任务状态（sync.go）。
	syncMu      sync.Mutex
	syncRunning bool

	// 后台同步计划守护（sync.go）：daemon 模式按 plans.json 周期/watch 运行。
	daemonMu      sync.Mutex
	daemonCancel  context.CancelFunc
	daemonRunning bool
}

const (
	// pairCodeTTL 一次性配对码有效期：短到即使被旁观/截屏也难以复用。
	pairCodeTTL = 60 * time.Second
	// sessionTTL 服务端会话上限；Cookie 本身是浏览器会话级（无 Max-Age）。
	sessionTTL    = 12 * time.Hour
	sessionCookie = "p2pcweb_session"
	pairCodeQuery = "c"
)

// maxActivePairCodes 同时在席的一次性码上限（启动码 + LAN 登录二维码铸造）。
// 每个码仍是一次性、60s TTL；上限防无界增长，超限驱逐最早过期的码。
const maxActivePairCodes = 8

// pairStore 一次性配对码：TTL、用后即焚（p2p#58）。
// 2026-12-16 R1.2：支持多码并存（LAN 轻接入给手机铸造登录码），每个码独立
// 一次性；换到的只是会话 Cookie，长期访问令牌始终不出现在 URL/日志里。
type pairStore struct {
	mu    sync.Mutex
	ttl   time.Duration
	now   func() time.Time // 测试时钟注入；nil=time.Now
	codes map[string]time.Time
	code  string // 最近一次铸造的码（启动展示；有效性以 codes 表为准）
}

func newPairStore(ttl time.Duration) (*pairStore, error) {
	if ttl <= 0 {
		ttl = pairCodeTTL
	}
	p := &pairStore{ttl: ttl, codes: make(map[string]time.Time)}
	if _, _, err := p.mint(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *pairStore) clock() time.Time {
	if p != nil && p.now != nil {
		return p.now()
	}
	return time.Now()
}

// mint 铸造一枚新的一次性码（TTL 固定；过期清场；满额驱逐最早过期者）。
func (p *pairStore) mint() (string, time.Duration, error) {
	code, err := newToken()
	if err != nil {
		return "", 0, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.codes == nil {
		p.codes = make(map[string]time.Time)
	}
	now := p.clock()
	for c, exp := range p.codes {
		if !now.Before(exp) {
			delete(p.codes, c)
		}
	}
	if len(p.codes) >= maxActivePairCodes {
		var oldest string
		var oldestExp time.Time
		for c, exp := range p.codes {
			if oldest == "" || exp.Before(oldestExp) {
				oldest, oldestExp = c, exp
			}
		}
		delete(p.codes, oldest)
	}
	p.codes[code] = now.Add(p.ttl)
	p.code = code
	return code, p.ttl, nil
}

// consume 恒时比较配对码；成功即焚。过期/复用/错误码一律 false。
func (p *pairStore) consume(code string) bool {
	if p == nil || code == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.clock()
	for c, exp := range p.codes {
		if !now.Before(exp) {
			delete(p.codes, c)
		}
	}
	match := ""
	for c := range p.codes {
		if secureEqual(c, code) {
			match = c
		}
	}
	if match == "" {
		return false
	}
	delete(p.codes, match)
	return true
}

// sessionStore 服务端会话表：配对成功签发随机 sid，写入 HttpOnly
// SameSite=Strict Cookie；浏览器此后自动携带，前端无需把令牌放进 URL。
type sessionStore struct {
	mu    sync.Mutex
	items map[string]time.Time // sid → 过期时间
}

func newSessionStore() *sessionStore {
	return &sessionStore{items: map[string]time.Time{}}
}

func (t *sessionStore) add(sid string, exp time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	for k, e := range t.items {
		if now.After(e) {
			delete(t.items, k)
		}
	}
	t.items[sid] = exp
}

func (t *sessionStore) valid(sid string) bool {
	if t == nil || sid == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	exp, ok := t.items[sid]
	if !ok {
		return false
	}
	if time.Now().After(exp) {
		delete(t.items, sid)
		return false
	}
	return true
}

// shareTable 浏览器直下分享:一次性令牌链接,15 分钟过期,上限 4 个在席。
// 独立于主令牌门禁(对端浏览器拿不到 p2pcweb 令牌);链接即凭据,仅限
// 可信网络分享。多文件/目录以 zip 流式响应(边打边发,不落盘)。
type shareTable struct {
	mu    sync.Mutex
	items map[string]*share // id → share
}

type share struct {
	id      string
	token   string
	name    string
	path    string // 单文件路径或组目录
	isDir   bool
	expires time.Time
	cleanup func() // 可选：取消分享时清理临时目录
}

const (
	shareTTL       = 15 * time.Minute
	shareMaxActive = 4
)

// tmpCleanupWheel 临时目录延迟清理时间轮（进程级单例）。
//
// 收编 oekit/concurrency/timewheel（2026-11-03）：原形态是「每上传一次派一个
// goroutine Sleep(shareTTL+1min) 后 RemoveAll」⇒ 长睡眠 goroutine 随上传数线性
// 堆积（TTL 窗口内每上传一个就攒一个）；时间轮=O(1) 后台事件循环 + 一次性条目
// 到期自动出表（advance 内 delete(tw.timers,key)，无键泄漏）。等价性核对：
//   - panic 防护不变：timewheel 到期触发走 async.RunSafe 包任务，与原
//     GoSafeLabeled 同级（panic 不炸轮，任务标签聚合口径略异）；
//   - key 取 tmpDir（os.MkdirTemp 产物，唯一）⇒ 无同键顶替/误删他分享；
//   - 1s×360 格=单轮 6min，16min 延迟由圈数表达（circle 字段），精度 ±1s
//     对「TTL+1min 兜底清扫」无感；
//   - 不注册 Close：与原孤儿 goroutine 同语义——进程退出即弃，未触发的清理
//     留给 OS 临时目录回收（wheel Close 后未触发任务丢弃，语义一致）。
var tmpCleanupWheel = timewheel.NewTimingWheel(time.Second, 360)

func newShareTable() *shareTable { return &shareTable{items: map[string]*share{}} }

func (t *shareTable) add(name, path string, isDir bool) (*share, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// 过期清扫
	now := time.Now()
	for id, sh := range t.items {
		if now.After(sh.expires) {
			delete(t.items, id)
		}
	}
	if len(t.items) >= shareMaxActive {
		return nil, errors.New("在席分享已达上限(4),请先取消旧的")
	}
	id, err := newToken()
	if err != nil {
		return nil, err
	}
	tok, err := newToken()
	if err != nil {
		return nil, err
	}
	sh := &share{id: id, token: tok, name: name, path: path, isDir: isDir, expires: now.Add(shareTTL)}
	t.items[id] = sh
	return sh, nil
}

func (t *shareTable) get(id, token string) *share {
	t.mu.Lock()
	defer t.mu.Unlock()
	sh := t.items[id]
	if sh == nil || !secureEqual(token, sh.token) || time.Now().After(sh.expires) {
		return nil
	}
	return sh
}

func (t *shareTable) drop(id string) bool {
	_, ok := t.dropWithCleanup(id)
	return ok
}

// setCleanup 为分享绑定取消/过期时的临时目录清理回调（handleShare 用）。
func (t *shareTable) setCleanup(id string, fn func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if sh := t.items[id]; sh != nil {
		sh.cleanup = fn
	}
}

// dropWithCleanup 删除分享并在锁外执行其清理回调（取消时立即删临时目录，
// 不等 TTL+1min 时间轮）。
func (t *shareTable) dropWithCleanup(id string) (*share, bool) {
	t.mu.Lock()
	sh, ok := t.items[id]
	if ok {
		delete(t.items, id)
	}
	t.mu.Unlock()
	if !ok {
		return nil, false
	}
	if sh.cleanup != nil {
		sh.cleanup()
	}
	return sh, true
}

func (t *shareTable) list() []share {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]share, 0, len(t.items))
	now := time.Now()
	for id, sh := range t.items {
		if now.After(sh.expires) {
			delete(t.items, id)
			continue
		}
		out = append(out, *sh)
	}
	return out
}

// shareJSON 列表输出形态。share 字段未导出(不直接序列化,曾致列表输出 [{}]
// 界面整行空白);url 在此拼好(含一次性令牌),仅供持主令牌的本机界面消费。
type shareJSON struct {
	ID      string    `json:"id"`
	URL     string    `json:"url"`
	Name    string    `json:"name"`
	IsDir   bool      `json:"is_dir"`
	Expires time.Time `json:"expires"`
}

func toShareJSON(s share) shareJSON {
	return shareJSON{
		ID:      s.id,
		URL:     "/d/" + s.id + "?t=" + s.token,
		Name:    s.name,
		IsDir:   s.isDir,
		Expires: s.expires,
	}
}

// newToken 32 字符 hex 令牌(16 字节随机;oekit/pkg/stringx.RandomToken 单源,
// 安全令牌不降级——熵源失败显式上抛)。
func newToken() (string, error) {
	return stringx.RandomToken(16, stringx.TokenHex)
}

// secureEqual 恒时比较(先双侧 SHA-256 定长化,消除长度侧信道;与
// internal/server 同款)。
func secureEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// guard 令牌 + Host 校验。
//
// 凭据形态（p2p#58）：X-P2PCWEB 头（前端 sessionStorage）或
// HttpOnly 会话 Cookie（一次性配对码 / 页面内令牌表单换得）。**URL query
// 里的长期令牌（?t=）已彻底不再接受**——它会把凭据写进浏览器历史、截图、
// 反代 access log。首屏文档未认证时返回输入令牌/配对码的登录页，而不是
// 把令牌塞回 URL。
func (s *Server) guard(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 基础安全响应头：不回传 Referer（可能含一次性码/分享令牌）、禁嗅探。
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if s.loopback && !s.sameLoopbackHost(r.Host) {
			// 防 DNS rebinding：回环部署下 Host 必须是本机回环名 + 本服务端口
			http.Error(w, "403：Host 校验失败", http.StatusForbidden)
			return
		}
		// 一次性配对码入口：只对首屏 GET / 生效，兑换后 303 到干净 URL。
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			if code := r.URL.Query().Get(pairCodeQuery); code != "" {
				if s.pairs.consume(code) {
					s.issueSession(w)
					http.Redirect(w, r, "/", http.StatusSeeOther)
					return
				}
				http.Error(w, "403：配对码无效、已用过或已过期（60 秒内有效）", http.StatusForbidden)
				return
			}
		}
		tok := r.Header.Get("X-P2PCWEB")
		if !secureEqual(tok, s.token) && !s.sessionValid(r) {
			if r.Method == http.MethodGet && r.URL.Path == "/" {
				s.serveLogin(w)
				return
			}
			http.Error(w, "403：令牌无效，请从启动时打印的地址进入并输入配对码/令牌", http.StatusForbidden)
			return
		}
		fn(w, r)
	}
}

// sessionValid 浏览器带上的会话 Cookie 是否仍有效。
func (s *Server) sessionValid(r *http.Request) bool {
	if s.sessions == nil {
		return false
	}
	c, err := r.Cookie(sessionCookie)
	if err != nil {
		return false
	}
	return s.sessions.valid(c.Value)
}

// issueSession 签发新的服务端会话并写入 HttpOnly/SameSite=Strict Cookie。
// 回环 HTTP 部署不设 Secure（设了浏览器不会回传）；Cookie 无 Max-Age，
// 关浏览器即失效，服务端另有 sessionTTL 上限。
func (s *Server) issueSession(w http.ResponseWriter) {
	sid, err := newToken()
	if err != nil {
		http.Error(w, "内部错误：无法签发会话", http.StatusInternalServerError)
		return
	}
	if s.sessions == nil {
		s.sessions = newSessionStore()
	}
	s.sessions.add(sid, time.Now().Add(sessionTTL))
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookie,
		Value:    sid,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	})
}

// sameLoopbackHost Host 头须为回环主机名 + 本服务端口。
func (s *Server) sameLoopbackHost(hostPort string) bool {
	host, port, err := net.SplitHostPort(hostPort)
	if err != nil {
		return false
	}
	if port != s.port {
		return false
	}
	switch strings.ToLower(host) {
	case "127.0.0.1", "::1", "localhost":
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	// 令牌/配对码换会话 Cookie（p2p#58）：表单或 JSON 提交，凭据不进 URL。
	mux.HandleFunc("POST /pair", s.handlePair)
	mux.HandleFunc("GET /qrcode.js", s.guard(s.handleQRCodeJS))
	mux.HandleFunc("/", s.guard(s.handleIndex))
	mux.HandleFunc("/api/state", s.guard(s.handleState))
	mux.HandleFunc("/api/config", s.guard(s.handleConfig))
	mux.HandleFunc("/api/send", s.guard(s.handleSend))
	mux.HandleFunc("POST /api/pair/send", s.guard(s.handlePairSend))
	mux.HandleFunc("POST /api/pair/approve", s.guard(s.handlePairApprove))
	mux.HandleFunc("POST /api/pair/recv", s.guard(s.handlePairRecv))
	mux.HandleFunc("/api/recv", s.guard(s.handleRecv))
	mux.HandleFunc("POST /api/login-code", s.guard(s.handleLoginCode))
	mux.HandleFunc("/api/cancel", s.guard(s.handleCancel))
	mux.HandleFunc("/api/events", s.guard(s.handleEvents))
	mux.HandleFunc("POST /api/share", s.guard(s.handleShare))
	mux.HandleFunc("GET /api/devices", s.guard(s.handleDevicesList))
	mux.HandleFunc("GET /api/sync", s.guard(s.handleSyncList))
	mux.HandleFunc("POST /api/sync/plan/add", s.guard(s.handleSyncPlanAdd))
	mux.HandleFunc("POST /api/sync/plan/remove", s.guard(s.handleSyncPlanRemove))
	mux.HandleFunc("POST /api/sync/run", s.guard(s.handleSyncRun))
	mux.HandleFunc("POST /api/sync/daemon", s.guard(s.handleSyncDaemon))
	mux.HandleFunc("POST /api/devices/revoke", s.guard(s.handleDevicesRevoke))
	mux.HandleFunc("POST /api/devices/remove", s.guard(s.handleDevicesRemove))
	mux.HandleFunc("POST /api/presence", s.guard(s.handlePresence))
	mux.HandleFunc("GET /api/shares", s.guard(s.handleShareList))
	mux.HandleFunc("POST /api/share/cancel", s.guard(s.handleShareCancel))
	mux.HandleFunc("POST /api/deliver", s.guard(s.handleDeliver))
	mux.HandleFunc("GET /d/{id}", s.handleDownload) // 独立令牌门禁(对端浏览器无主令牌)
	mux.HandleFunc("POST /api/inbox", s.guard(s.handleInboxCreate))
	mux.HandleFunc("GET /api/inbox", s.guard(s.handleInboxList))
	mux.HandleFunc("POST /api/inbox/cancel", s.guard(s.handleInboxCancel))
	mux.HandleFunc("GET /u/{id}", s.serveInboxPage) // 独立令牌门禁（收件链接）
	mux.HandleFunc("POST /u/{id}", s.handleInboxUpload)
	return withWebSecurityHeaders(mux)
}

func (s *Server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	b, err := webFS.ReadFile("web/index.html")
	if err != nil {
		http.Error(w, "内置页面缺失", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b)
}

// handleQRCodeJS 提供内嵌的 QR 编码器（vendored qrcode-generator，MIT）：
// 页面二维码全部在浏览器本地生成，不访问外部服务（内网/断外网可用）。
func (s *Server) handleQRCodeJS(w http.ResponseWriter, _ *http.Request) {
	b, err := webFS.ReadFile("web/qrcode.js")
	if err != nil {
		http.Error(w, "内置二维码组件缺失", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "private, max-age=3600")
	_, _ = w.Write(b)
}

// handleLoginCode（R1.2 LAN 轻接入）：为已登录页面铸造一枚新的一次性码，
// 拼出手机可访问的 LAN URL（GET /?c=<code> 换 12h HttpOnly 会话 Cookie）。
// 默认回环监听时手机不可达 → 409 + 可操作提示；不自动改监听地址。
func (s *Server) handleLoginCode(w http.ResponseWriter, _ *http.Request) {
	bases := s.lanBaseURLs()
	if len(bases) == 0 {
		writeErr(w, http.StatusConflict, "当前仅监听回环（127.0.0.1），手机无法访问；请用 --addr 0.0.0.0:12348 或 --addr <本机局域网 IP>:12348 重启 p2pc-web")
		return
	}
	code, ttl, err := s.pairs.mint()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "生成登录码失败")
		return
	}
	url := pairAccessURL(bases[0], code)
	urls := make([]string, 0, len(bases))
	for _, base := range bases {
		urls = append(urls, pairAccessURL(base, code))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"url":         url,
		"urls":        urls,
		"code":        code,
		"ttl_seconds": int(ttl / time.Second),
	})
}

// handlePair 用访问令牌或一次性配对码换 HttpOnly 会话 Cookie。
// 支持表单（登录页）与 JSON（fnOS fragment #t= 兼容脚本）两种提交。
func (s *Server) handlePair(w http.ResponseWriter, r *http.Request) {
	if s.loopback && !s.sameLoopbackHost(r.Host) {
		http.Error(w, "403：Host 校验失败", http.StatusForbidden)
		return
	}
	var cred string
	if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		var in struct{ Token string }
		if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil {
			http.Error(w, "400：请求体非法", http.StatusBadRequest)
			return
		}
		cred = strings.TrimSpace(in.Token)
	} else {
		_ = r.ParseForm()
		cred = strings.TrimSpace(r.FormValue("token"))
	}
	ok := secureEqual(cred, s.token)
	if !ok {
		ok = s.pairs.consume(cred)
	}
	if !ok {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, strings.Replace(loginPage, "<!--ERR-->", `<p class="err">配对码/令牌无效或已过期（配对码 60 秒内有效，仅一次）。</p>`, 1))
		return
	}
	s.issueSession(w)
	if strings.Contains(r.Header.Get("Accept"), "application/json") {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

// serveLogin 未认证的首屏文档：给一个令牌/配对码输入页，不把凭据放进 URL。
func (s *Server) serveLogin(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Frame-Options", "DENY")
	_, _ = io.WriteString(w, strings.Replace(loginPage, "<!--ERR-->", "", 1))
}

// loginPage 极简登录页。fnOS 等旧集成仍可用 fragment #t=<令牌>：
// fragment 不会进服务端/代理日志，页面脚本把它 POST 到 /pair 换 Cookie。
const loginPage = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>PigeonBeam 访问验证</title>
<style>
  :root { color-scheme: light dark; --pri:#5e6ad2; --bg:#f7f8fa; --card:#fff; --text:#24262e; --muted:#7a7f8e; --border:#dfe2ec; --err:#d64545; }
  @media (prefers-color-scheme: dark) { :root { --bg:#0f1013; --card:#1d2026; --text:#e8eaf0; --muted:#8a8f9c; --border:#33363f; } }
  * { box-sizing: border-box; }
  body { min-height:100vh; margin:0; display:flex; align-items:center; justify-content:center; padding:24px;
         font-family:-apple-system,"PingFang SC","Microsoft YaHei","Noto Sans CJK SC",sans-serif;
         background:linear-gradient(160deg,#eef1ff,var(--bg)); color:var(--text); }
  .card { width:380px; max-width:96vw; background:var(--card); border:1px solid var(--border); border-radius:14px; padding:26px; }
  h1 { font-size:19px; margin:0 0 6px; }
  p { color:var(--muted); font-size:13px; line-height:1.55; margin:0 0 16px; }
  label { display:block; font-size:13px; margin:0 0 6px; }
  input { width:100%; padding:10px 12px; border:1px solid var(--border); border-radius:8px; font-size:14px; background:transparent; color:var(--text); }
  button { width:100%; margin-top:14px; padding:10px 12px; border:0; border-radius:8px; background:var(--pri); color:#fff; font-size:14px; cursor:pointer; }
  .err { color:var(--err); font-size:13px; margin:12px 0 0; }
</style>
</head>
<body>
<main class="card">
  <h1>PigeonBeam 信鸽直传</h1>
  <p>本机直传面需要访问凭据。输入启动时打印的<b>一次性配对码</b>（60 秒内有效，用后即焚），或 <code>--token-file</code> 中的访问令牌。</p>
  <form method="post" action="/pair">
    <label for="token">配对码 / 访问令牌</label>
    <input id="token" name="token" type="password" autocomplete="off" autofocus required />
    <button type="submit">进入</button>
  </form>
  <!--ERR-->
</main>
<script>
  // 兼容 fnOS #t= 片段（fragment 不发送到服务端/代理日志）：读出后 POST 换 Cookie。
  (function () {
    var t = new URLSearchParams(location.hash.slice(1)).get('t');
    if (!t) return;
    fetch('/pair', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' }, body: JSON.stringify({ token: t }) })
      .then(function (r) { if (r.ok) { history.replaceState(null, '', location.pathname); location.reload(); } });
  })();
</script>
</body>
</html>
`

func (s *Server) handleState(w http.ResponseWriter, _ *http.Request) {
	cfg := s.cfg.get()
	lanURLs := s.lanBaseURLs() // LAN 轻接入基址（回环监听时为空切片）
	if lanURLs == nil {
		lanURLs = []string{}
	}
	shortID := ""
	if id, ok := client.ReadLocalNodeID(s.nodeKeyPath); ok {
		shortID = client.ShortNodeID(id)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"busy":             s.mgr.Busy(),
		"role":             s.mgr.Role(),
		"code":             s.mgr.Code(),
		"server_url":       cfg.ServerURL,
		"registry":         cfg.Registry,
		"has_box_key":      cfg.BoxAPIKey != "",
		"out_dir":          s.outDir,
		"version":          version.Version,
		"max_upload":       s.maxUpload,
		"lan_urls":         lanURLs,
		"short_id":         shortID,
		"presence_enabled": s.presence != nil && s.presence.Enabled(),
	})
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ServerURL string `json:"server_url"`
		Registry  string `json:"registry"`
		BoxAPIKey string `json:"box_api_key"`
	} // ⚠ tag 必须显式:snake_case 键与 Go 驼峰字段仅大小写折叠不兼容(曾致配置静默不落盘)
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	cfg := s.cfg.get()
	if in.ServerURL != "" {
		cfg.ServerURL = normalizeBaseURL(in.ServerURL)
	}
	if in.Registry != "" {
		cfg.Registry = normalizeBaseURL(in.Registry)
	}
	if k := strings.TrimSpace(in.BoxAPIKey); k != "" {
		cfg.BoxAPIKey = k // 留空=保持已存值(密钥不回传前端,界面只显示已存标记)
	}
	if err := s.cfg.set(cfg); err != nil {
		writeErr(w, http.StatusInternalServerError, "保存失败: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"ok": "1"})
}

// normalizeBaseURL 宽容归一：补 http://、去尾斜杠（与桌面端设置页一致）。
func normalizeBaseURL(raw string) string {
	t := strings.TrimSpace(raw)
	t = strings.Trim(t, `"'`)
	t = strings.TrimRight(t, "/")
	if t == "" {
		return ""
	}
	if strings.HasPrefix(t, "http://") || strings.HasPrefix(t, "https://") {
		return t
	}
	return "http://" + t
}

// handleSend 流式收上传 → 临时目录（保留原始文件名）→ 拉起发送。
func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	registry := normalizeBaseURL(r.URL.Query().Get("registry"))
	if registry == "" {
		writeErr(w, http.StatusBadRequest, "请填写直传注册中心地址")
		return
	}
	if s.mgr.Busy() {
		writeErr(w, http.StatusConflict, ErrBusy.Error())
		return
	}
	dest, cleanup, ok := s.stageUpload(w, r)
	if !ok {
		return
	}

	code, err := client.GenerateCode()
	if err != nil {
		cleanup()
		writeErr(w, http.StatusInternalServerError, "口令生成失败: "+err.Error())
		return
	}
	trust := r.URL.Query().Get("trust") == "1"
	if err := s.mgr.Start("send", registry, code, dest, "", s.relay, s.noPunch, trust, cleanup); err != nil {
		cleanup()
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"code": code})
}

// stageUpload 流式收 multipart 上传 → 临时目录（保留原始文件名）。单文件
// 直发（原名）；多文件归组到「PigeonBox 共享 <时间>」目录。返回归一化发送
// 目标与清理函数；校验失败时已写响应并返回 false。
func (s *Server) stageUpload(w http.ResponseWriter, r *http.Request) (string, func(), bool) {
	r.Body = http.MaxBytesReader(w, r.Body, s.maxUpload+(1<<20))
	mr, err := r.MultipartReader()
	if err != nil {
		writeErr(w, http.StatusBadRequest, "需要 multipart 文件表单")
		return "", nil, false
	}
	if err := s.ensureUploadSpace(s.uploadSpaceDir(), r.ContentLength); err != nil {
		writeErr(w, http.StatusInsufficientStorage, err.Error())
		return "", nil, false
	}
	tmpDir, err := s.newUploadTempDir("p2pcweb-upload-")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "临时目录创建失败: "+err.Error())
		return "", nil, false
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	var saved int
	var single string
	for {
		part, perr := mr.NextPart()
		if errors.Is(perr, io.EOF) {
			break
		}
		if perr != nil {
			cleanup()
			writeErr(w, http.StatusBadRequest, "表单解析失败")
			return "", nil, false
		}
		if part.FormName() != "file" {
			_ = part.Close()
			continue
		}
		if saved >= maxUploadFiles {
			_ = part.Close()
			cleanup()
			writeErr(w, http.StatusBadRequest, fmt.Sprintf("文件数超过上限 %d", maxUploadFiles))
			return "", nil, false
		}
		dest := filepath.Join(tmpDir, uniqueUploadName(tmpDir, sanitizeName(part.FileName())))
		f, ferr := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if ferr != nil {
			cleanup()
			writeErr(w, http.StatusInternalServerError, "临时文件创建失败: "+ferr.Error())
			return "", nil, false
		}
		n, cerr := io.Copy(f, part)
		fClose := f.Close()
		_ = part.Close()
		if cerr != nil || fClose != nil {
			cleanup()
			writeErr(w, http.StatusBadRequest, "上传读取失败")
			return "", nil, false
		}
		if n > s.maxUpload {
			cleanup()
			writeErr(w, http.StatusRequestEntityTooLarge,
				fmt.Sprintf("文件超过上限 %d 字节（--max-upload 可调）", s.maxUpload))
			return "", nil, false
		}
		if n == 0 {
			cleanup()
			writeErr(w, http.StatusBadRequest, "空文件: "+part.FileName())
			return "", nil, false
		}
		saved++
		single = dest
	}
	if saved == 0 {
		cleanup()
		writeErr(w, http.StatusBadRequest, "缺少 file 字段")
		return "", nil, false
	}
	dest := single
	if saved > 1 {
		group := filepath.Join(tmpDir, "PigeonBox 共享 "+time.Now().Format("01-02 15:04"))
		if err := os.Mkdir(group, 0o700); err != nil {
			cleanup()
			writeErr(w, http.StatusInternalServerError, "组目录创建失败: "+err.Error())
			return "", nil, false
		}
		entries, _ := os.ReadDir(tmpDir)
		for _, en := range entries {
			if en.IsDir() {
				continue
			}
			if err := os.Rename(filepath.Join(tmpDir, en.Name()), filepath.Join(group, en.Name())); err != nil {
				cleanup()
				writeErr(w, http.StatusInternalServerError, "归组失败: "+err.Error())
				return "", nil, false
			}
		}
		dest = group
	}
	return dest, cleanup, true
}

// handlePairSend 配对码发送：上传暂存与 handleSend 同构（stageUpload 共用），
// 但不预铸口令——子进程 SendPaired 铸 4 位配对码经 PAIR-CODE 标记行回传，
// secret 全程不出子进程。
func (s *Server) handlePairSend(w http.ResponseWriter, r *http.Request) {
	registry := normalizeBaseURL(r.URL.Query().Get("registry"))
	if registry == "" {
		writeErr(w, http.StatusBadRequest, "请填写直传注册中心地址")
		return
	}
	if s.mgr.Busy() {
		writeErr(w, http.StatusConflict, ErrBusy.Error())
		return
	}
	dest, cleanup, ok := s.stageUpload(w, r)
	if !ok {
		return
	}
	trust := r.URL.Query().Get("trust") == "1"
	if err := s.mgr.Start("send-pair", registry, "", dest, "", s.relay, s.noPunch, trust, cleanup); err != nil {
		cleanup()
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"ok": "1"})
}

// handlePairRecv 反向亮码收件（2026-10-19 易用性）:本端铸 4 位码等待对方
// 敲码推送（AirDrop 式「我要收」）。registry 走入参或已存配置。
func (s *Server) handlePairRecv(w http.ResponseWriter, r *http.Request) {
	registry := normalizeBaseURL(r.URL.Query().Get("registry"))
	if registry == "" {
		cfg := s.cfg.get()
		registry = normalizeBaseURL(cfg.Registry)
	}
	if registry == "" {
		writeErr(w, http.StatusBadRequest, "请填写直传注册中心地址")
		return
	}
	if s.mgr.Busy() {
		writeErr(w, http.StatusConflict, ErrBusy.Error())
		return
	}
	trust := r.URL.Query().Get("trust") == "1"
	if err := s.mgr.Start("recv-pair-creator", registry, "", "", s.outDir, s.relay, s.noPunch, trust, nil); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"ok": "1"})
}

// handlePairApprove 网页接受门裁决 → 转发到配对子进程（stdin 单行协议）。
func (s *Server) handlePairApprove(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Accept bool `json:"accept"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	if err := s.mgr.ApprovePair(in.Accept); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"ok": "1"})
}

// multipartPart 已移除（直接用 *multipart.Part）。

func (s *Server) handleRecv(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Code     string `json:"code"`
		Registry string `json:"registry"`
		Trust    bool   `json:"trust"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	code := strings.ToUpper(strings.TrimSpace(in.Code))
	registry := normalizeBaseURL(in.Registry)
	if code == "" {
		writeErr(w, http.StatusBadRequest, "请输入口令")
		return
	}
	if registry == "" {
		writeErr(w, http.StatusBadRequest, "请填写直传注册中心地址")
		return
	}
	// 读改写：字面量重建会清掉未列出的字段(如 BoxAPIKey)
	cfg := s.cfg.get()
	cfg.Registry = registry
	_ = s.cfg.set(cfg)
	// 4-8 位纯数字 = 配对码:走 recv-pair 子模式(claim→兑换→传输一条龙,
	// pending 态经 PAIR-STATE 标记行回传);其余按口令直传。
	kind := "recv"
	if client.IsPairingCode(code) {
		kind = "recv-pair"
	}
	if err := s.mgr.Start(kind, registry, code, "", s.outDir, s.relay, s.noPunch, in.Trust, nil); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"ok": "1"})
}

// handleDeliver 投递到柜：把接收目录内的文件经公开 API 转存为文件柜分享
// （PigeonBeam↔PigeonBox 唯一桥,Box 侧零改动）。路径限定接收目录——
// 投递的语义是"刚收到的文件",不开放任意本地文件读取面。
func (s *Server) handleDeliver(w http.ResponseWriter, r *http.Request) {
	var in struct{ Path string }
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&in); err != nil || in.Path == "" {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	cfg := s.cfg.get()
	if cfg.ServerURL == "" || cfg.BoxAPIKey == "" {
		writeErr(w, http.StatusBadRequest, "请先在「文件柜」页配置服务器地址与 API Key")
		return
	}
	clean, err := filepath.Abs(filepath.Clean(in.Path))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "路径非法")
		return
	}
	base, err := filepath.Abs(s.outDir)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "接收目录解析失败: "+err.Error())
		return
	}
	if clean != base && !strings.HasPrefix(clean, base+string(filepath.Separator)) {
		writeErr(w, http.StatusForbidden, "仅允许投递接收目录内的文件")
		return
	}
	res, err := deliverToBox(cfg.ServerURL, cfg.BoxAPIKey, clean)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "投递失败: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// handleShare 创建浏览器直下分享(multipart 与 handleSend 同构,无需注册中心)。
func (s *Server) handleShare(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.maxUpload*4+(1<<20))
	mr, err := r.MultipartReader()
	if err != nil {
		writeErr(w, http.StatusBadRequest, "需要 multipart 文件表单")
		return
	}
	if serr := s.ensureUploadSpace(s.uploadSpaceDir(), r.ContentLength); serr != nil {
		writeErr(w, http.StatusInsufficientStorage, serr.Error())
		return
	}
	tmpDir, err := s.newUploadTempDir("p2pcweb-share-")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "临时目录创建失败: "+err.Error())
		return
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }
	var saved int
	var single string
	singleName := ""
	for {
		part, perr := mr.NextPart()
		if errors.Is(perr, io.EOF) {
			break
		}
		if perr != nil {
			cleanup()
			writeErr(w, http.StatusBadRequest, "表单解析失败")
			return
		}
		if part.FormName() != "file" {
			_ = part.Close()
			continue
		}
		if saved >= maxUploadFiles {
			_ = part.Close()
			cleanup()
			writeErr(w, http.StatusBadRequest, fmt.Sprintf("文件数超过上限 %d", maxUploadFiles))
			return
		}
		dest := filepath.Join(tmpDir, uniqueUploadName(tmpDir, sanitizeName(part.FileName())))
		f, ferr := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if ferr != nil {
			cleanup()
			writeErr(w, http.StatusInternalServerError, "临时文件创建失败: "+ferr.Error())
			return
		}
		n, cerr := io.Copy(f, part)
		fClose := f.Close()
		_ = part.Close()
		if cerr != nil || fClose != nil {
			cleanup()
			writeErr(w, http.StatusBadRequest, "上传读取失败")
			return
		}
		if n > s.maxUpload {
			cleanup()
			writeErr(w, http.StatusRequestEntityTooLarge,
				fmt.Sprintf("文件超过上限 %d 字节（--max-upload 可调）", s.maxUpload))
			return
		}
		if n == 0 {
			cleanup()
			writeErr(w, http.StatusBadRequest, "空文件: "+part.FileName())
			return
		}
		saved++
		single, singleName = dest, part.FileName()
	}
	if saved == 0 {
		cleanup()
		writeErr(w, http.StatusBadRequest, "缺少 file 字段")
		return
	}
	name := singleName
	path := single
	isDir := false
	if saved > 1 {
		name = "PigeonBox 共享 " + time.Now().Format("01-02 15:04") + ".zip"
		path = tmpDir
		isDir = true
	}
	sh, err := s.shares.add(name, path, isDir)
	if err != nil {
		cleanup()
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	// 取消时立即清理临时目录；TTL+1min 时间轮兜底过期清理。
	s.shares.setCleanup(sh.id, func() { _ = os.RemoveAll(tmpDir) })
	tmpCleanupWheel.SetTimer(tmpDir, func() { _ = os.RemoveAll(tmpDir) }, shareTTL+time.Minute)
	writeJSON(w, http.StatusOK, map[string]string{
		"id": sh.id, "url": "/d/" + sh.id + "?t=" + sh.token,
		"name": name, "expires": sh.expires.Format(time.RFC3339),
	})
}

func (s *Server) handleShareList(w http.ResponseWriter, _ *http.Request) {
	items := s.shares.list()
	out := make([]shareJSON, 0, len(items))
	for _, sh := range items {
		out = append(out, toShareJSON(sh))
	}
	writeJSON(w, http.StatusOK, map[string]any{"shares": out})
}

func (s *Server) handleShareCancel(w http.ResponseWriter, r *http.Request) {
	var in struct{ ID string }
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil || in.ID == "" {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	_, ok := s.shares.dropWithCleanup(in.ID)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": ok})
}

// handleDownload 浏览器直下端点:share 令牌门禁(恒时比较),单文件
// ServeContent(天然支持 Range 断点),目录 zip 流式(边压边发)。
// 单文件默认强制附件下载；?inline=1 仅对白名单媒体内联预览（HTML/SVG/XML/JS
// 永不内联）；?thumb=1&w= 对 jpeg/png/gif 输出标准库缩略图（其它白名单图片
// 回退原图内联）。
func (s *Server) handleDownload(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	sh := s.shares.get(id, r.URL.Query().Get("t"))
	if sh == nil {
		http.Error(w, "404：链接无效或已过期", http.StatusNotFound)
		return
	}
	if !sh.isDir {
		f, err := os.Open(sh.path)
		if err != nil {
			http.Error(w, "文件已不可用", http.StatusGone)
			return
		}
		defer func() { _ = f.Close() }()
		if q := r.URL.Query().Get("thumb"); q == "1" || q == "true" {
			if s.serveShareThumb(w, r, f, sh.name) {
				return
			}
		}
		if q := r.URL.Query().Get("inline"); q == "1" || q == "true" || q == "preview" {
			if setInlineMediaHeaders(w, sh.name) {
				_, _ = f.Seek(0, io.SeekStart)
				http.ServeContent(w, r, sh.name, time.Now(), f)
				return
			}
		}
		setAttachmentHeaders(w, sh.name)
		_, _ = f.Seek(0, io.SeekStart)
		http.ServeContent(w, r, sh.name, time.Now(), f)
		return
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", pathx.ContentDisposition("attachment", sh.name))
	zw := zip.NewWriter(w)
	defer func() { _ = zw.Close() }()
	_ = filepath.WalkDir(sh.path, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(sh.path, p)
		if rerr != nil {
			return nil
		}
		f, oerr := os.Open(p)
		if oerr != nil {
			return nil
		}
		defer func() { _ = f.Close() }()
		hdr := &zip.FileHeader{Name: filepath.ToSlash(rel), Method: zip.Deflate, Modified: time.Now()}
		fw, zerr := zw.CreateHeader(hdr)
		if zerr != nil {
			return zerr
		}
		_, _ = io.Copy(fw, f)
		return nil
	})
}

func (s *Server) handleCancel(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"cancelled": s.mgr.Cancel()})
}

// handleEvents SSE：经 oekit/pkg/sse Responder 推送事件（事件 ID + 游标回放
// + 心跳注释帧 + 慢消费者断流自愈）。
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	// 服务重启后客户端可能携带旧进程的 Last-Event-ID（大于当前最大 ID）：
	// 按首次连接处理（回状态快照），避免新事件被陈旧游标去重丢弃。
	if hdr := r.Header.Get("Last-Event-ID"); hdr != "" {
		if cur, ok := sse.ParseCursor(hdr); ok && cur > s.mgr.LastEventID() {
			r.Header.Del("Last-Event-ID")
		}
	}
	s.mgr.SSEResponder().ServeHTTP(w, r)
}
