package main

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newMediaTestServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	s := &Server{
		token: "tk", maxUpload: 1 << 20, outDir: t.TempDir(),
		shares: newShareTable(), mgr: NewManager(), cfg: &cfgStore{},
	}
	ts := httptest.NewServer(s.routes())
	t.Cleanup(ts.Close)
	return s, ts
}

func writePNG(t *testing.T, p string, w, h int) {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetRGBA(x, y, color.RGBA{R: uint8(x), G: uint8(y), B: 120, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestWebSecurityHeadersAndShareFileOutput CSP/安全头 + 直下文件输出白名单：
// HTML/SVG 即使 ?inline=1 也强制附件 octet-stream；白名单媒体可内联且支持
// Range；缩略图只缩小不放大；非图片 thumb 仍附件；webp/损坏图片回退原图内联。
func TestWebSecurityHeadersAndShareFileOutput(t *testing.T) {
	s, ts := newMediaTestServer(t)
	// 页面安全头
	req, _ := http.NewRequest("GET", ts.URL+"/", nil)
	req.Header.Set("X-P2PCWEB", "tk")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("index status %d", resp.StatusCode)
	}
	csp := resp.Header.Get("Content-Security-Policy")
	for _, want := range []string{"default-src 'self'", "frame-ancestors 'none'", "object-src 'none'", "script-src 'self' 'unsafe-inline'"} {
		if !strings.Contains(csp, want) {
			t.Fatalf("CSP 缺 %q: %q", want, csp)
		}
	}
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" || resp.Header.Get("X-Frame-Options") != "DENY" ||
		resp.Header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("安全头不全: %+v", resp.Header)
	}

	dir := t.TempDir()
	files := map[string]string{
		"page.html": "<script>alert(1)</script>",
		"evil.svg":  `<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`,
		"note.txt":  "hello",
		"clip.mp4":  "0123456789abcdef",
		"pic.webp":  "not-decoded-but-whitelisted",
		"bad.jpg":   "corrupt-jpeg",
	}
	paths := map[string]string{}
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		paths[name] = p
	}
	writePNG(t, filepath.Join(dir, "pic.png"), 100, 50)
	paths["pic.png"] = filepath.Join(dir, "pic.png")

	share := func(name, path string) *share {
		sh, err := s.shares.add(name, path, false)
		if err != nil {
			t.Fatal(err)
		}
		return sh
	}
	get := func(u string, hdr map[string]string) *http.Response {
		t.Helper()
		req, _ := http.NewRequest("GET", u, nil)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 默认下载与 inline=1 对 HTML/SVG 都必须 attachment + octet-stream
	for _, name := range []string{"page.html", "evil.svg"} {
		sh := share(name, paths[name])
		for _, suffix := range []string{"", "&inline=1"} {
			resp := get(ts.URL+"/d/"+sh.id+"?t="+sh.token+suffix, nil)
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/octet-stream" ||
				!strings.HasPrefix(resp.Header.Get("Content-Disposition"), "attachment;") ||
				resp.Header.Get("X-Content-Type-Options") != "nosniff" || len(body) == 0 {
				t.Fatalf("%s%s 应强制附件 octet-stream: status=%d ct=%q cd=%q", name, suffix, resp.StatusCode, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Disposition"))
			}
		}
	}

	// 白名单媒体 inline + Range
	s.shares = newShareTable()
	sh := share("clip.mp4", paths["clip.mp4"])
	resp = get(ts.URL+"/d/"+sh.id+"?t="+sh.token+"&inline=1", map[string]string{"Range": "bytes=0-3"})
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent || string(body) != "0123" || resp.Header.Get("Content-Type") != "video/mp4" ||
		!strings.HasPrefix(resp.Header.Get("Content-Disposition"), "inline;") {
		t.Fatalf("inline+Range 异常: status=%d ct=%q cd=%q body=%q", resp.StatusCode, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Disposition"), body)
	}

	// PNG 缩略图：100x50 请求 w=20 → 20x10；w 超大不放大
	shP := share("pic.png", paths["pic.png"])
	for _, tc := range []struct {
		q     string
		wantW int
		wantH int
	}{
		{"&thumb=1&w=20", 20, 10},
		{"&thumb=1&w=99999", 100, 50},
	} {
		resp := get(ts.URL+"/d/"+shP.id+"?t="+shP.token+tc.q, nil)
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "image/png" {
			t.Fatalf("缩略图响应异常: %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		cfg, err := png.DecodeConfig(bytes.NewReader(raw))
		if err != nil || cfg.Width != tc.wantW || cfg.Height != tc.wantH {
			t.Fatalf("缩略图尺寸 %s: got %dx%d err=%v want %dx%d", tc.q, cfg.Width, cfg.Height, err, tc.wantW, tc.wantH)
		}
	}
	// 非图片 thumb 仍强制附件
	s.shares = newShareTable()
	shT := share("note.txt", paths["note.txt"])
	resp = get(ts.URL+"/d/"+shT.id+"?t="+shT.token+"&thumb=1", nil)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.Header.Get("Content-Type") != "application/octet-stream" || !strings.HasPrefix(resp.Header.Get("Content-Disposition"), "attachment;") {
		t.Fatalf("txt thumb 应附件: ct=%q cd=%q", resp.Header.Get("Content-Type"), resp.Header.Get("Content-Disposition"))
	}
	// webp 不可标准库解码 → 原图内联；损坏 jpg → 回退原图内联
	s.shares = newShareTable()
	for _, tc := range []struct{ name, ct string }{{"pic.webp", "image/webp"}, {"bad.jpg", "image/jpeg"}} {
		sh := share(tc.name, paths[tc.name])
		resp := get(ts.URL+"/d/"+sh.id+"?t="+sh.token+"&thumb=1", nil)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != tc.ct || !strings.HasPrefix(resp.Header.Get("Content-Disposition"), "inline;") {
			t.Fatalf("%s thumb 回退异常: %d ct=%q cd=%q", tc.name, resp.StatusCode, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Disposition"))
		}
	}
}

// TestShareDuplicateNamesDoNotOverwrite 多文件同名上传不再静默覆盖（自动加序号），
// zip 内两份内容都在。
func TestShareDuplicateNamesDoNotOverwrite(t *testing.T) {
	s, ts := newMediaTestServer(t)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, body := range []string{"first", "second"} {
		fw, _ := mw.CreateFormFile("file", "dup.txt")
		_, _ = fw.Write([]byte(body))
	}
	_ = mw.Close()
	req, _ := http.NewRequest("POST", ts.URL+"/api/share", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-P2PCWEB", "tk")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("share: %d %s", resp.StatusCode, body)
	}
	var out struct{ ID, URL, Name string }
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}
	// 暂存目录应位于 outDir/.p2pcweb-tmp 下
	if items := s.shares.list(); len(items) == 0 || !strings.HasPrefix(items[0].path, filepath.Join(s.outDir, ".p2pcweb-tmp")) {
		t.Fatalf("分享暂存未落在接收目录隐藏目录: %+v", items)
	}
	dl, err := http.Get(ts.URL + out.URL)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(dl.Body)
	_ = dl.Body.Close()
	zr, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("zip 解析: %v", err)
	}
	if len(zr.File) != 2 {
		t.Fatalf("同名两文件应都在 zip 内, got %d", len(zr.File))
	}
	got := map[string]bool{}
	for _, f := range zr.File {
		rc, _ := f.Open()
		b, _ := io.ReadAll(rc)
		_ = rc.Close()
		got[string(b)] = true
	}
	if !got["first"] || !got["second"] {
		t.Fatalf("同名文件内容丢失: %v", got)
	}
}

// TestUploadTempBaseAndStaleCleanup 暂存根位于 outDir/.p2pcweb-tmp、拒符号链接；
// cleanupStaleUploadTemps 只清过期项。
func TestUploadTempBaseAndStaleCleanup(t *testing.T) {
	outDir := t.TempDir()
	s := &Server{outDir: outDir}
	d1, err := s.newUploadTempDir("u-")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(d1, filepath.Join(outDir, ".p2pcweb-tmp")+string(filepath.Separator)) {
		t.Fatalf("暂存目录位置异常: %s", d1)
	}
	base := filepath.Join(outDir, ".p2pcweb-tmp")
	stale := filepath.Join(base, "stale")
	fresh := filepath.Join(base, "fresh")
	for _, d := range []string{stale, fresh} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(stale, old, old)
	if n := cleanupStaleUploadTemps(outDir, 24*time.Hour); n != 1 {
		t.Fatalf("应清理 1 项陈旧暂存, got %d", n)
	}
	if _, err := os.Lstat(stale); !os.IsNotExist(err) {
		t.Fatal("stale 应被清理")
	}
	if _, err := os.Lstat(fresh); err != nil {
		t.Fatal("fresh 不应被清理")
	}
	// 符号链接暂存根必须拒绝
	linkOut := t.TempDir()
	target := filepath.Join(t.TempDir(), "target")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(linkOut, ".p2pcweb-tmp")); err != nil {
		t.Fatal(err)
	}
	if _, err := (&Server{outDir: linkOut}).newUploadTempDir("u-"); err == nil || !strings.Contains(err.Error(), "暂存目录异常") {
		t.Fatalf("符号链接暂存根应拒绝: %v", err)
	}
}

func TestThumbTargetWidth(t *testing.T) {
	cases := []struct {
		raw       string
		src, want int
	}{
		{"", 1000, thumbDefaultW},
		{"20", 1000, 20},
		{"99999", 1000, maxThumbWidth},
		{"240", 100, 100}, // 只缩小不放大
		{"bad", 1000, thumbDefaultW},
	}
	for _, c := range cases {
		if got := thumbTargetWidth(c.raw, c.src); got != c.want {
			t.Errorf("thumbTargetWidth(%q,%d)=%d want %d", c.raw, c.src, got, c.want)
		}
	}
}

// TestIndexWiresMediaPreviewAndCapture 页面接线：分享预览灯箱/缩略图/移动端拍照录像入口。
func TestIndexWiresMediaPreviewAndCapture(t *testing.T) {
	b, err := webFS.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	html := string(b)
	for _, want := range []string{
		`id="preview-modal"`, `id="preview-body"`, `id="preview-download"`,
		`id="cam-photo"`, `id="cam-video"`, `capture="environment"`,
		`data-cam="photo"`, `data-cam="video"`, `openPreview(sh.name, url)`,
		`thumb=1&w=96`, `openPreview(name, url)`, `inline=1`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("index.html 缺少媒体预览/移动端接线 %q", want)
		}
	}
}

// TestEmbeddedWebAssetsMatchSource 发布体检（学 Aellus embed_check）：确认
// 二进制内嵌的页面/二维码脚本与源树当前内容一致，防改源未重编产物。
func TestEmbeddedWebAssetsMatchSource(t *testing.T) {
	for _, name := range []string{"web/index.html", "web/qrcode.js", "web/inbox.html"} {
		emb, err := webFS.ReadFile(name)
		if err != nil {
			t.Fatalf("嵌入资源缺失 %s: %v", name, err)
		}
		disk, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("读取源文件 %s: %v", name, err)
		}
		if !bytes.Equal(emb, disk) {
			t.Fatalf("嵌入资源 %s 与源文件不一致（构建产物陈旧）", name)
		}
	}
}
