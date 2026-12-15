package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestPairStoreMintMultiAndExpire 多码并存：每个码独立一次性、过期即拒；
// 启动码语义不变（p2p#58）。
func TestPairStoreMintMultiAndExpire(t *testing.T) {
	p, err := newPairStore(pairCodeTTL)
	if err != nil {
		t.Fatal(err)
	}
	startup := p.code
	if startup == "" {
		t.Fatal("启动码为空")
	}
	if !p.consume(startup) {
		t.Fatal("启动码应可用")
	}
	if p.consume(startup) {
		t.Fatal("启动码复用应拒")
	}
	c1, ttl, err := p.mint()
	if err != nil || ttl != pairCodeTTL {
		t.Fatalf("mint: ttl=%v err=%v", ttl, err)
	}
	c2, _, err := p.mint()
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 || c1 == startup || c2 == startup {
		t.Fatal("铸造的码应互异且不同于启动码")
	}
	if !p.consume(c1) {
		t.Fatal("c1 应可用")
	}
	if p.consume(c1) {
		t.Fatal("c1 复用应拒")
	}
	if !p.consume(c2) {
		t.Fatal("c2 应与 c1 独立可用")
	}
	c3, _, err := p.mint()
	if err != nil {
		t.Fatal(err)
	}
	p.now = func() time.Time { return time.Now().Add(pairCodeTTL + time.Second) }
	if p.consume(c3) {
		t.Fatal("过期码应拒")
	}
}

func TestSortLANIPv4s(t *testing.T) {
	in := []net.IP{
		net.ParseIP("8.8.8.8"),
		net.ParseIP("172.16.0.5"),
		net.ParseIP("10.0.0.2"),
		net.ParseIP("192.168.1.9"),
		net.ParseIP("192.168.1.9"), // 重复
		net.ParseIP("169.254.1.7"), // 链路本地 → 丢
		net.ParseIP("127.0.0.1"),   // 回环 → 丢
		net.ParseIP("224.0.0.1"),   // 组播 → 丢
		net.ParseIP("::1"),         // IPv6 → 丢
	}
	got := sortLANIPv4s(in)
	want := []string{"192.168.1.9", "10.0.0.2", "172.16.0.5", "8.8.8.8"}
	if len(got) != len(want) {
		t.Fatalf("排序结果 %v, want %v", got, want)
	}
	for i := range want {
		if got[i].String() != want[i] {
			t.Fatalf("排序结果 %v, want %v", got, want)
		}
	}
}

// TestLoginCodeEndpointAndOneTimeSession LAN 轻接入主链路：
// 未认证 403；认证后铸造一次性码并拼出 LAN URL；兑换 → 303 + Cookie；复用 403。
func TestLoginCodeEndpointAndOneTimeSession(t *testing.T) {
	s := &Server{
		token: "secret", loopback: false, bindHost: "192.168.1.20", port: "12348",
		cfg: &cfgStore{}, mgr: NewManager(), shares: newShareTable(),
	}
	s.pairs, _ = newPairStore(pairCodeTTL)
	s.sessions = newSessionStore()
	ts := httptest.NewServer(s.routes())
	defer ts.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))
	s.port = port

	// 未认证 → 403
	resp, err := http.Post(ts.URL+"/api/login-code", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("未认证应 403, got %d", resp.StatusCode)
	}

	// 已认证 → 200 + JSON
	req, _ := http.NewRequest("POST", ts.URL+"/api/login-code", nil)
	req.Header.Set("X-P2PCWEB", "secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("认证后应 200, got %d %s", resp.StatusCode, body)
	}
	var out struct {
		URL  string   `json:"url"`
		URLs []string `json:"urls"`
		Code string   `json:"code"`
		TTL  int      `json:"ttl_seconds"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}
	wantURL := "http://192.168.1.20:" + port + "/?c=" + out.Code
	if out.URL != wantURL {
		t.Fatalf("url=%q want %q", out.URL, wantURL)
	}
	if out.TTL != 60 {
		t.Fatalf("ttl_seconds=%d want 60", out.TTL)
	}
	if len(out.URLs) != 1 || out.URLs[0] != wantURL {
		t.Fatalf("urls=%v want [%s]", out.URLs, wantURL)
	}

	// 用铸造码兑换会话（路径打到 httptest 地址；loopback=false 不校验 Host）
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, _ = http.NewRequest("GET", ts.URL+"/?c="+out.Code, nil)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("登录码兑换应 303, got %d", resp.StatusCode)
	}
	cs := resp.Cookies()
	if len(cs) != 1 || cs[0].Name != sessionCookie || !cs[0].HttpOnly || cs[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("会话 Cookie 形态不对: %+v", cs)
	}

	// 同一登录码复用 → 403（用后即焚）
	req, _ = http.NewRequest("GET", ts.URL+"/?c="+out.Code, nil)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("登录码复用应 403, got %d", resp.StatusCode)
	}
}

// TestLoginCodeLoopbackRefuses 默认回环监听不假装可接入：409 + 可操作提示。
func TestLoginCodeLoopbackRefuses(t *testing.T) {
	s := &Server{token: "secret", loopback: true, port: "12348", cfg: &cfgStore{}, mgr: NewManager(), shares: newShareTable()}
	s.pairs, _ = newPairStore(pairCodeTTL)
	s.sessions = newSessionStore()
	ts := httptest.NewServer(s.routes())
	defer ts.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))
	s.port = port

	req, _ := http.NewRequest("POST", ts.URL+"/api/login-code", nil)
	req.Host = "127.0.0.1:" + port
	req.Header.Set("X-P2PCWEB", "secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), "--addr") {
		t.Fatalf("回环监听应 409 + --addr 指引, got %d %s", resp.StatusCode, body)
	}
}

// TestIndexWiresLanLogin 页面接线：手机接入入口 + 一次性登录码 API + 刷新按钮。
func TestIndexWiresLanLogin(t *testing.T) {
	b, err := webFS.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	html := string(b)
	for _, want := range []string{
		`id="lan-login"`,
		`id="qr-refresh"`,
		"postJSON('login-code'",
		"showQR('手机接入二维码'",
		"function shareOrigin(",
		"const url = shareOrigin() + sh.url;",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("index.html 缺少 LAN 轻接入接线 %q", want)
		}
	}
}

// TestStateExposesLanURLs /api/state 下发 LAN 基址（回环监听时为空数组）；
// 桌面回环页据此让分享二维码指向手机可达的 LAN 地址。
func TestStateExposesLanURLs(t *testing.T) {
	mk := func(loopback bool, bindHost string) *Server {
		return &Server{
			token: "secret", loopback: loopback, bindHost: bindHost, port: "12348",
			cfg: &cfgStore{}, mgr: NewManager(), shares: newShareTable(),
		}
	}
	state := func(s *Server) map[string]any {
		w := httptest.NewRecorder()
		s.handleState(w, httptest.NewRequest("GET", "/api/state", nil))
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("state JSON: %v %s", err, w.Body.String())
		}
		return out
	}

	// 非回环 + 具体 IP → 单一 LAN 基址
	lan := state(mk(false, "192.168.1.20"))
	urls, _ := lan["lan_urls"].([]any)
	if len(urls) != 1 || urls[0] != "http://192.168.1.20:12348/" {
		t.Fatalf("lan_urls = %v, want [http://192.168.1.20:12348/]", lan["lan_urls"])
	}

	// 回环（缺省）→ 空数组（页面 shareOrigin 回退 location.origin，行为不变）
	lb := state(mk(true, "127.0.0.1"))
	urls2, ok := lb["lan_urls"].([]any)
	if !ok || len(urls2) != 0 {
		t.Fatalf("回环状态 lan_urls 应为空数组, got %v (%T)", lb["lan_urls"], lb["lan_urls"])
	}
}
