package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestQRCodeAssetServedUnderAuth 二维码编码器走同源守卫：未认证 403，
// 认证后 200（vendored qrcode-generator，MIT；页面本地生成不访问外网）。
func TestQRCodeAssetServedUnderAuth(t *testing.T) {
	s := &Server{token: "secret", loopback: true, port: "12348"}
	s.pairs, _ = newPairStore(pairCodeTTL)
	s.sessions = newSessionStore()
	ts := httptest.NewServer(s.routes())
	defer ts.Close()

	// 未认证 → 登录页路径不放行静态脚本
	req, _ := http.NewRequest("GET", ts.URL+"/qrcode.js", nil)
	req.Host = "127.0.0.1:" + s.port
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("未认证访问 /qrcode.js 应 403, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest("GET", ts.URL+"/qrcode.js", nil)
	req.Host = "127.0.0.1:" + s.port
	req.Header.Set("X-P2PCWEB", "secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("认证后 /qrcode.js 应 200, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "javascript") {
		t.Fatalf("Content-Type 应为 javascript: %q", ct)
	}
	js := string(body)
	for _, want := range []string{"QR Code Generator for JavaScript", "createSvgTag", "MIT"} {
		if !strings.Contains(js, want) {
			t.Fatalf("qrcode.js 缺少 %q（vendored 库不完整）", want)
		}
	}
}

// TestIndexWiresDevicesR2 R2 呈现面接线：我的设备页、信任复选框、配对二维码
// payload（口令 + 短 ID）、近场 presence 开关与设备 API 调用都在。
func TestIndexWiresDevicesR2(t *testing.T) {
	b, err := webFS.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	html := string(b)
	for _, want := range []string{
		`data-tab="devices"`,
		`id="tab-devices"`,
		`id="devices-list"`,
		`id="trust-peer"`,
		`id="presence-toggle"`,
		`id="nearby-list"`,
		`id="audit-list"`,
		"function refreshDevices(",
		"function parsePairPayload(",
		"p2pc-pair:v1?",
		"devices/revoke",
		"devices/remove",
		"postJSON('presence'",
		"function pairQRText(",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("index.html 缺少 R2 接线 %q", want)
		}
	}
}

// TestIndexWiresQR 页面接线：外部脚本、二维码弹层、口令/配对码与浏览器直下
// 二维码入口都在（纯前端，零服务端协议改动）。
func TestIndexWiresQR(t *testing.T) {
	b, err := webFS.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	html := string(b)
	for _, want := range []string{
		`<script src="/qrcode.js"></script>`,
		`id="qr-modal"`,
		`id="qr-box"`,
		`id="qr-code"`,
		`id="qr-close"`,
		"function showQR(",
		"showQR('浏览器直下二维码'",
		"qr.createSvgTag(",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("index.html 缺少二维码接线 %q", want)
		}
	}
}
