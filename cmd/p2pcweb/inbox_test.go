package main

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newInboxTestServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	s := &Server{
		token: "tk", maxUpload: 1 << 20, outDir: t.TempDir(),
		shares: newShareTable(), inbox: newInboxTable(), mgr: NewManager(), cfg: &cfgStore{},
	}
	ts := httptest.NewServer(s.routes())
	t.Cleanup(ts.Close)
	return s, ts
}

func apiInbox(t *testing.T, ts *httptest.Server, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, ts.URL+path, rd)
	req.Header.Set("X-P2PCWEB", "tk")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func createInboxLink(t *testing.T, ts *httptest.Server) (id, token, linkURL string) {
	t.Helper()
	code, out := apiInbox(t, ts, "POST", "/api/inbox", map[string]any{})
	if code != 200 {
		t.Fatalf("create inbox: %d %v", code, out)
	}
	linkURL, _ = out["url"].(string)
	u, err := url.Parse(linkURL)
	if err != nil || !strings.HasPrefix(u.Path, "/u/") || u.Query().Get("t") == "" {
		t.Fatalf("收件链接形态异常: %q", linkURL)
	}
	return strings.TrimPrefix(u.Path, "/u/"), u.Query().Get("t"), linkURL
}

func postInboxFiles(t *testing.T, ts *httptest.Server, linkPath string, header bool, files map[string]string) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	// 固定顺序（map 无序会致同名序号顺序不可控）；本题按单个调用传入
	for name, body := range files {
		fw, _ := mw.CreateFormFile("file", name)
		_, _ = fw.Write([]byte(body))
	}
	_ = mw.Close()
	req, _ := http.NewRequest("POST", ts.URL+linkPath, &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if header {
		req.Header.Set("X-P2PC-Inbox", "1")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func postInboxParts(t *testing.T, ts *httptest.Server, linkPath string, files [][2]string) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range files {
		fw, _ := mw.CreateFormFile("file", f[0])
		_, _ = fw.Write([]byte(f[1]))
	}
	_ = mw.Close()
	req, _ := http.NewRequest("POST", ts.URL+linkPath, &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-P2PC-Inbox", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// TestInboxLinkLifecycle 收件链接：生成/列表/页面/投递（越界名消毒、同名去重、
// 一次性消费）/取消/历史链接无效。
func TestInboxLinkLifecycle(t *testing.T) {
	s, ts := newInboxTestServer(t)
	id, _, linkURL := createInboxLink(t, ts)

	// 列表含在席链接
	code, list := apiInbox(t, ts, "GET", "/api/inbox", nil)
	if code != 200 || len(list["links"].([]any)) != 1 {
		t.Fatalf("inbox list 异常: %d %v", code, list)
	}
	// 错 token / 缺 token 页面 404
	for _, q := range []string{"", "?t=wrong"} {
		resp, err := http.Get(ts.URL + "/u/" + id + q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("非法 token 页面应 404(%q): %d", q, resp.StatusCode)
		}
	}
	// 有效页面
	resp, err := http.Get(ts.URL + linkURL)
	if err != nil {
		t.Fatal(err)
	}
	page, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(page), "X-P2PC-Inbox") || !strings.Contains(string(page), "上传投递") {
		t.Fatalf("上传页异常: %d", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("Content-Security-Policy"), "default-src 'self'") {
		t.Fatalf("上传页缺 CSP: %q", resp.Header.Get("Content-Security-Policy"))
	}
	// 缺客户端头拒绝（不消耗链接）
	if c, _ := postInboxFiles(t, ts, linkURL, false, map[string]string{"a.txt": "x"}); c != http.StatusForbidden {
		t.Fatalf("缺 X-P2PC-Inbox 应 403: %d", c)
	}
	// 空文件失败应归还链接（可重试）
	if c, out := postInboxParts(t, ts, linkURL, [][2]string{{"empty.txt", ""}}); c != http.StatusBadRequest {
		t.Fatalf("空文件应 400: %d %v", c, out)
	}
	// 正式投递：目录穿越名消毒 + 同名两份保留
	c, out := postInboxParts(t, ts, linkURL, [][2]string{
		{"../../evil.txt", "evil-body"},
		{"same.txt", "one"},
		{"same.txt", "two"},
	})
	if c != 200 || out["ok"] != true {
		t.Fatalf("投递失败: %d %v", c, out)
	}
	files, _ := out["files"].([]any)
	if len(files) != 3 {
		t.Fatalf("应保存 3 文件: %v", out)
	}
	for name, want := range map[string]string{"evil.txt": "evil-body", "same.txt": "one", "same_1.txt": "two"} {
		got, rerr := os.ReadFile(filepath.Join(s.outDir, name))
		if rerr != nil || string(got) != want {
			t.Fatalf("落盘 %s 不符: %q err=%v", name, got, rerr)
		}
	}
	if _, err := os.Lstat(filepath.Join(filepath.Dir(s.outDir), "evil.txt")); !os.IsNotExist(err) {
		t.Fatal("路径穿越落到了 outDir 之外")
	}
	if entries, _ := os.ReadDir(filepath.Join(s.outDir, ".p2pcweb-tmp")); len(entries) != 0 {
		t.Fatalf("暂存目录未清理: %v", entries)
	}
	// 一次性：再次上传/打开页面均 404
	if c, _ := postInboxParts(t, ts, linkURL, [][2]string{{"more.txt", "x"}}); c != http.StatusNotFound {
		t.Fatalf("已消费链接应 404: %d", c)
	}
	resp, _ = http.Get(ts.URL + linkURL)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("已消费链接页面应 404: %d", resp.StatusCode)
	}
	// 新链接取消后失效
	id2, _, link2 := createInboxLink(t, ts)
	code, _ = apiInbox(t, ts, "POST", "/api/inbox/cancel", map[string]any{"id": id2})
	if code != 200 {
		t.Fatalf("cancel: %d", code)
	}
	resp, _ = http.Get(ts.URL + link2)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("取消后链接应 404: %d", resp.StatusCode)
	}
	// 表过期清理/上限：过期项不再有效、可腾出名额
	lk, lerr := s.inbox.add()
	if lerr != nil {
		t.Fatal(lerr)
	}
	s.inbox.mu.Lock()
	lk.expires = time.Now().Add(-time.Second)
	s.inbox.mu.Unlock()
	if s.inbox.valid(lk.id, lk.token) {
		t.Fatal("过期链接不应有效")
	}
	if len(s.inbox.list()) != 0 {
		t.Fatal("list 应清理过期项")
	}
}

// TestInboxUploadOversizeRestoresLink 超限上传拒绝并归还链接，随后可重试成功。
func TestInboxUploadOversizeRestoresLink(t *testing.T) {
	s, ts := newInboxTestServer(t)
	s.maxUpload = 4
	_, _, linkPath := createInboxLink(t, ts)
	if c, out := postInboxParts(t, ts, linkPath, [][2]string{{"big.txt", "12345"}}); c != http.StatusRequestEntityTooLarge {
		t.Fatalf("超限应 413: %d %v", c, out)
	}
	if c, out := postInboxParts(t, ts, linkPath, [][2]string{{"ok.txt", "1234"}}); c != 200 {
		t.Fatalf("失败后重试应成功: %d %v", c, out)
	}
	data, err := os.ReadFile(filepath.Join(s.outDir, "ok.txt"))
	if err != nil || string(data) != "1234" {
		t.Fatalf("落盘不符: %q err=%v", data, err)
	}
	if _, err := os.Stat(filepath.Join(s.outDir, "big.txt")); !os.IsNotExist(err) {
		t.Fatal("超限文件不应落盘")
	}
}

// TestInboxUIWiring 主页面接线：生成收件链接/列表/二维码/事件刷新。
func TestInboxUIWiring(t *testing.T) {
	b, err := webFS.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	html := string(b)
	for _, want := range []string{
		`id="inbox-create"`, `id="inbox-list"`, `postJSON('inbox', {})`,
		`api('inbox')`, `inbox/cancel`, `p.type === 'inbox_saved'`, `refreshInbox()`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("index.html 缺少收件链接接线 %q", want)
		}
	}
}
