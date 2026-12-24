package main

// 浏览器收件链接（Aellus 学习的安全版“手机上传到主机”）：登录后的主机
// 页面生成一次性收件链接；其它设备（手机/PC 浏览器）打开 /u/<id>?t=<token>
// 即可选择文件上传，文件直接保存到本机接收目录（outDir）。不开放主机浏览/
// 删除能力，不破坏默认回环+令牌门禁；链接 15 分钟有效、仅一次上传请求成功
// （失败不消耗，可重试），上传请求需带 X-P2PC-Inbox 头降低 CSRF 面。

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const inboxTTL = 15 * time.Minute
const inboxMaxActive = 4

type inboxTable struct {
	mu    sync.Mutex
	items map[string]*inboxLink
}

type inboxLink struct {
	id      string
	token   string
	name    string
	expires time.Time
	used    bool
}

func newInboxTable() *inboxTable { return &inboxTable{items: map[string]*inboxLink{}} }

func (t *inboxTable) pruneLocked(now time.Time) {
	for id, lk := range t.items {
		if now.After(lk.expires) || lk.used {
			delete(t.items, id)
		}
	}
}

func (t *inboxTable) add() (*inboxLink, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	t.pruneLocked(now)
	if len(t.items) >= inboxMaxActive {
		return nil, errors.New("在席收件链接已达上限(4)，请先取消旧的")
	}
	id, err := newToken()
	if err != nil {
		return nil, err
	}
	tok, err := newToken()
	if err != nil {
		return nil, err
	}
	lk := &inboxLink{id: id, token: tok, name: "收件链接", expires: now.Add(inboxTTL)}
	t.items[id] = lk
	return lk, nil
}

// valid 检查链接是否仍可用（不消耗）。
func (t *inboxTable) valid(id, token string) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	lk := t.items[id]
	if lk == nil || lk.used || time.Now().After(lk.expires) || !secureEqual(token, lk.token) {
		return false
	}
	return true
}

// take 原子占用链接（防并发双消费）；失败返回 false。
func (t *inboxTable) take(id, token string) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	lk := t.items[id]
	if lk == nil || lk.used || time.Now().After(lk.expires) || !secureEqual(token, lk.token) {
		return false
	}
	lk.used = true
	return true
}

// release 上传失败时归还链接（TTL 内可重试）；成功则 drop 删除。
func (t *inboxTable) release(id string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if lk := t.items[id]; lk != nil && time.Now().Before(lk.expires) {
		lk.used = false
	}
}

func (t *inboxTable) drop(id string) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.items[id]; !ok {
		return false
	}
	delete(t.items, id)
	return true
}

func (t *inboxTable) list() []inboxLink {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	out := make([]inboxLink, 0, len(t.items))
	for id, lk := range t.items {
		if now.After(lk.expires) || lk.used {
			delete(t.items, id)
			continue
		}
		out = append(out, *lk)
	}
	return out
}

func (s *Server) requireInbox(w http.ResponseWriter) bool {
	if s.inbox == nil {
		writeErr(w, http.StatusServiceUnavailable, "收件链接功能未初始化")
		return false
	}
	return true
}

func (s *Server) handleInboxCreate(w http.ResponseWriter, _ *http.Request) {
	if !s.requireInbox(w) {
		return
	}
	lk, err := s.inbox.add()
	if err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id": lk.id, "url": "/u/" + lk.id + "?t=" + lk.token,
		"name": lk.name, "expires": lk.expires,
	})
}

func (s *Server) handleInboxList(w http.ResponseWriter, _ *http.Request) {
	if !s.requireInbox(w) {
		return
	}
	items := s.inbox.list()
	out := make([]map[string]any, 0, len(items))
	for _, lk := range items {
		out = append(out, map[string]any{
			"id": lk.id, "url": "/u/" + lk.id + "?t=" + lk.token,
			"name": lk.name, "expires": lk.expires,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"links": out})
}

func (s *Server) handleInboxCancel(w http.ResponseWriter, r *http.Request) {
	if !s.requireInbox(w) {
		return
	}
	var in struct{ ID string }
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil || strings.TrimSpace(in.ID) == "" {
		writeErr(w, http.StatusBadRequest, "请求体非法：缺少 id")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"cancelled": s.inbox.drop(in.ID)})
}

// serveInboxPage GET /u/{id}?t=：token 有效才返回上传页（无主机令牌也可写，
// 但只写不读，且一次性投递链接即凭据）。
func (s *Server) serveInboxPage(w http.ResponseWriter, r *http.Request) {
	if s.inbox == nil || !s.inbox.valid(r.PathValue("id"), r.URL.Query().Get("t")) {
		http.Error(w, "404：收件链接无效、已使用或已过期", http.StatusNotFound)
		return
	}
	b, err := webFS.ReadFile("web/inbox.html")
	if err != nil {
		http.Error(w, "内置页面缺失", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b)
}

// handleInboxUpload POST /u/{id}?t=：流式接收 multipart 文件到接收目录隐藏
// 暂存 → 唯一命名落 outDir。失败归还链接（可重试），成功消费链接并广播
// inbox_saved 事件。拒绝跨站简单请求（自定义头 + Sec-Fetch-Site 检查）。
func (s *Server) handleInboxUpload(w http.ResponseWriter, r *http.Request) {
	if s.inbox == nil {
		writeErr(w, http.StatusServiceUnavailable, "收件链接功能未初始化")
		return
	}
	if strings.TrimSpace(r.Header.Get("X-P2PC-Inbox")) == "" ||
		strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		writeErr(w, http.StatusForbidden, "缺少客户端标识头或跨站请求被拒绝")
		return
	}
	if serr := s.ensureUploadSpace(s.uploadSpaceDir(), r.ContentLength); serr != nil {
		writeErr(w, http.StatusInsufficientStorage, serr.Error())
		return
	}
	id := r.PathValue("id")
	token := r.URL.Query().Get("t")
	if !s.inbox.take(id, token) {
		writeErr(w, http.StatusNotFound, "收件链接无效、已使用或已过期")
		return
	}
	ok := false
	defer func() {
		if !ok {
			s.inbox.release(id)
		}
	}()
	if strings.TrimSpace(s.outDir) == "" {
		writeErr(w, http.StatusInternalServerError, "接收目录未配置")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.maxUpload*4+(1<<20))
	mr, err := r.MultipartReader()
	if err != nil {
		writeErr(w, http.StatusBadRequest, "需要 multipart 文件表单")
		return
	}
	tmpDir, err := s.newUploadTempDir("p2pcweb-inbox-")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "临时目录创建失败: "+err.Error())
		return
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }
	defer cleanup()
	type savedFile struct{ tmp, name string }
	var saved []savedFile
	for {
		part, perr := mr.NextPart()
		if errors.Is(perr, io.EOF) {
			break
		}
		if perr != nil {
			writeErr(w, http.StatusBadRequest, "表单解析失败")
			return
		}
		if part.FormName() != "file" {
			_ = part.Close()
			continue
		}
		if len(saved) >= maxUploadFiles {
			_ = part.Close()
			writeErr(w, http.StatusBadRequest, fmt.Sprintf("文件数超过上限 %d", maxUploadFiles))
			return
		}
		orig := sanitizeName(part.FileName())
		tmpName := uniqueUploadName(tmpDir, orig)
		tmpPath := filepath.Join(tmpDir, tmpName)
		f, ferr := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
		if ferr != nil {
			_ = part.Close()
			writeErr(w, http.StatusInternalServerError, "临时文件创建失败")
			return
		}
		n, cerr := io.Copy(f, part)
		fClose := f.Close()
		_ = part.Close()
		if cerr != nil || fClose != nil {
			writeErr(w, http.StatusBadRequest, "上传读取失败")
			return
		}
		if n > s.maxUpload {
			writeErr(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("文件超过上限 %d 字节（--max-upload 可调）", s.maxUpload))
			return
		}
		if n == 0 {
			writeErr(w, http.StatusBadRequest, "空文件: "+part.FileName())
			return
		}
		saved = append(saved, savedFile{tmp: tmpPath, name: orig})
	}
	if len(saved) == 0 {
		writeErr(w, http.StatusBadRequest, "缺少 file 字段")
		return
	}
	if err := os.MkdirAll(s.outDir, 0o755); err != nil {
		writeErr(w, http.StatusInternalServerError, "接收目录不可用")
		return
	}
	type resultFile struct {
		Name string `json:"name"`
		Size int64  `json:"size"`
	}
	results := make([]resultFile, 0, len(saved))
	names := make([]string, 0, len(saved))
	for _, sf := range saved {
		targetName, cerr := commitUniqueFile(sf.tmp, s.outDir, sf.name)
		if cerr != nil {
			writeErr(w, http.StatusInternalServerError, "保存失败: "+cerr.Error())
			return
		}
		target := filepath.Join(s.outDir, targetName)
		fi, _ := os.Stat(target)
		var size int64
		if fi != nil {
			size = fi.Size()
		}
		results = append(results, resultFile{Name: targetName, Size: size})
		names = append(names, targetName)
	}
	ok = true
	s.inbox.drop(id)
	s.inbox.prune()
	if s.mgr != nil {
		summary := names[0]
		if len(names) > 1 {
			summary = fmt.Sprintf("%s 等 %d 个文件", names[0], len(names))
		}
		s.mgr.broadcast(Event{Type: "inbox_saved", Name: summary, Files: names})
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "files": results})
}

// prune 删除过期/已用项（导出内部调用用）。
func (t *inboxTable) prune() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneLocked(time.Now())
}

// commitUniqueFile 把暂存文件原子落到 outDir 唯一名：优先 os.Link（同卷原子
// 占名，EEXIST 换名重试，防并发覆盖），不支持硬链接/跨卷回退 O_EXCL 拷贝。
func commitUniqueFile(tmp, outDir, origName string) (string, error) {
	var lastErr error
	for i := 0; i < 100; i++ {
		name := uniqueUploadName(outDir, origName)
		target := filepath.Join(outDir, name)
		if err := os.Link(tmp, target); err == nil {
			_ = os.Remove(tmp)
			return name, nil
		} else if errors.Is(err, os.ErrExist) {
			continue
		} else {
			lastErr = err
		}
		if err := copyFileExcl(tmp, target); err == nil {
			_ = os.Remove(tmp)
			return name, nil
		} else if errors.Is(err, os.ErrExist) {
			continue
		} else {
			lastErr = err
		}
	}
	if lastErr == nil {
		lastErr = errors.New("无法分配唯一文件名")
	}
	return "", lastErr
}

// copyFileExcl 独占创建目标并拷贝（跨文件系统/硬链接不可用回退）。
func copyFileExcl(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	return out.Close()
}
