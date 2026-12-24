package main

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckDiskSpace(t *testing.T) {
	cases := []struct {
		free, need int64
		wantErr    bool
	}{
		{0, 100, false},
		{100, 0, false},
		{100, -1, false},
		{uploadDiskReserve + 100, 100, false},
		{uploadDiskReserve + 99, 100, true},
		{10 << 20, 100, true},
	}
	for _, c := range cases {
		err := checkDiskSpace(c.free, c.need)
		if (err != nil) != c.wantErr {
			t.Errorf("checkDiskSpace(%d,%d)=%v wantErr=%v", c.free, c.need, err, c.wantErr)
		}
	}
	if _, err := diskFreeBytes(t.TempDir()); err != nil {
		// Windows 桩返回 0,nil；Unix 应成功
		t.Logf("diskFreeBytes: %v", err)
	}
}

func multipartBody(t *testing.T, files ...[2]string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range files {
		fw, _ := mw.CreateFormFile("file", f[0])
		_, _ = fw.Write([]byte(f[1]))
	}
	_ = mw.Close()
	return buf.Bytes(), mw.FormDataContentType()
}

func TestShareDiskGuardAndCancelCleanup(t *testing.T) {
	s := &Server{
		token: "tk", maxUpload: 1 << 20, outDir: t.TempDir(),
		shares: newShareTable(), inbox: newInboxTable(), mgr: NewManager(), cfg: &cfgStore{},
	}
	// 模拟剩余 10MiB，Content-Length 20MiB → 507 且不创建暂存
	s.diskFree = func(string) (int64, error) { return 10 << 20, nil }
	body, ctype := multipartBody(t, [2]string{"a.txt", "aaa"}, [2]string{"b.txt", "bbb"})
	req := httptest.NewRequest("POST", "/api/share", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = 20 << 20
	w := httptest.NewRecorder()
	s.handleShare(w, req)
	if w.Code != http.StatusInsufficientStorage || !strings.Contains(w.Body.String(), "磁盘剩余空间不足") {
		t.Fatalf("低空间应 507: %d %s", w.Code, w.Body.String())
	}
	if entries, _ := os.ReadDir(filepath.Join(s.outDir, ".p2pcweb-tmp")); len(entries) != 0 {
		t.Fatalf("低空间不应创建暂存: %v", entries)
	}
	// 空间充足正常创建分享；取消分享应立刻删除暂存目录
	s.diskFree = func(string) (int64, error) { return 1 << 30, nil }
	req = httptest.NewRequest("POST", "/api/share", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	w = httptest.NewRecorder()
	s.handleShare(w, req)
	if w.Code != 200 {
		t.Fatalf("share 失败: %d %s", w.Code, w.Body.String())
	}
	var out struct{ ID string }
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || out.ID == "" {
		t.Fatalf("share 响应异常: %s", w.Body.String())
	}
	items := s.shares.list()
	if len(items) != 1 || items[0].path == "" {
		t.Fatalf("分享未入表: %+v", items)
	}
	tmpPath := items[0].path
	if _, err := os.Stat(tmpPath); err != nil {
		t.Fatalf("分享暂存应存在: %v", err)
	}
	cp := []byte(`{"id":"` + out.ID + `"}`)
	creq := httptest.NewRequest("POST", "/api/share/cancel", bytes.NewReader(cp))
	creq.Header.Set("Content-Type", "application/json")
	cw := httptest.NewRecorder()
	s.handleShareCancel(cw, creq)
	if cw.Code != 200 || !strings.Contains(cw.Body.String(), `"ok":true`) {
		t.Fatalf("cancel 失败: %d %s", cw.Code, cw.Body.String())
	}
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("取消后暂存目录应立即清理: %v", err)
	}
}

func TestInboxDiskGuardKeepsToken(t *testing.T) {
	s := &Server{
		token: "tk", maxUpload: 1 << 20, outDir: t.TempDir(),
		shares: newShareTable(), inbox: newInboxTable(), mgr: NewManager(), cfg: &cfgStore{},
	}
	lk, err := s.inbox.add()
	if err != nil {
		t.Fatal(err)
	}
	body, ctype := multipartBody(t, [2]string{"a.txt", "hello"})
	do := func(space int64) *httptest.ResponseRecorder {
		s.diskFree = func(string) (int64, error) { return space, nil }
		req := httptest.NewRequest("POST", "/u/"+lk.id+"?t="+lk.token, bytes.NewReader(body))
		req.SetPathValue("id", lk.id)
		req.Header.Set("Content-Type", ctype)
		req.Header.Set("X-P2PC-Inbox", "1")
		req.ContentLength = 20 << 20
		w := httptest.NewRecorder()
		s.handleInboxUpload(w, req)
		return w
	}
	if w := do(10 << 20); w.Code != http.StatusInsufficientStorage {
		t.Fatalf("收件低空间应 507: %d %s", w.Code, w.Body.String())
	}
	if !s.inbox.valid(lk.id, lk.token) {
		t.Fatal("空间不足不应消耗收件链接")
	}
	// 空间恢复后重试成功
	if w := do(1 << 30); w.Code != 200 {
		t.Fatalf("空间恢复后应成功: %d %s", w.Code, w.Body.String())
	}
	if _, err := os.Stat(filepath.Join(s.outDir, "a.txt")); err != nil {
		t.Fatalf("收件未落盘: %v", err)
	}
}
