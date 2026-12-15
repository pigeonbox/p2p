package client

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestProxyFromEnvParse(t *testing.T) {
	for _, tc := range []struct {
		raw, kind, addr, user, pass string
		wantErr                     bool
	}{
		{"", "", "", "", "", false},
		{"127.0.0.1:1080", "socks5", "127.0.0.1:1080", "", "", false},
		{"socks5://u:p@h:1080", "socks5", "h:1080", "u", "p", false},
		{"socks5h://h:1080", "socks5", "h:1080", "", "", false},
		{"http://h:8080", "http", "h:8080", "", "", false},
		{"http://u:p@h:8080", "http", "h:8080", "u", "p", false},
		{"ftp://h:21", "", "", "", "", true},
		{"socks5://h", "", "", "", "", true},
		{"http://:8080", "", "", "", "", true},
	} {
		t.Setenv("PB_P2P_PROXY", tc.raw)
		spec, err := proxyFromEnv()
		if tc.wantErr {
			if err == nil {
				t.Fatalf("%q 应报错", tc.raw)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%q: %v", tc.raw, err)
		}
		if tc.raw == "" {
			if spec != nil {
				t.Fatalf("空值应返回 nil, got %+v", spec)
			}
			continue
		}
		if spec.kind != tc.kind || spec.addr != tc.addr || spec.user != tc.user || spec.pass != tc.pass {
			t.Fatalf("%q 解析结果 %+v, want kind=%s addr=%s user=%s pass=%s", tc.raw, spec, tc.kind, tc.addr, tc.user, tc.pass)
		}
	}
}

func TestNewRejectsInvalidProxyEnv(t *testing.T) {
	t.Setenv("PB_P2P_PROXY", "ftp://h:21")
	_, err := New(Options{
		Registry:    "http://127.0.0.1:1",
		NodeKeyPath: filepath.Join(t.TempDir(), "k"),
		Quiet:       true,
	})
	if err == nil || !strings.Contains(err.Error(), "PB_P2P_PROXY") {
		t.Fatalf("非法 PB_P2P_PROXY 应由 New 启动即拒, got %v", err)
	}
}

// startHTTPConnectProxy 最小 HTTP CONNECT 代理：记录目标后回 200 并回显隧道字节。
func startHTTPConnectProxy(t *testing.T) (addr string, gotTarget chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	got := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		br := bufio.NewReader(conn)
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		fields := strings.Fields(line)
		target := ""
		if len(fields) >= 2 {
			target = fields[1]
		}
		for {
			h, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if h == "\r\n" || h == "\n" {
				break
			}
		}
		got <- target
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		_, _ = io.Copy(conn, br)
	}()
	return ln.Addr().String(), got
}

func TestHTTPProxyConnectDial(t *testing.T) {
	proxyAddr, gotTarget := startHTTPConnectProxy(t)
	t.Setenv("PB_P2P_PROXY", "http://"+proxyAddr)

	conn, err := dialProxyTimeout("tcp", "example.test:443", 2*time.Second)
	if err != nil {
		t.Fatalf("经 HTTP 代理拨号: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("隧道回显失败: %q err=%v", buf, err)
	}
	if target := <-gotTarget; target != "example.test:443" {
		t.Fatalf("代理看到 CONNECT 目标 %q, want example.test:443", target)
	}
}

// startSOCKS5Proxy 最小 SOCKS5 代理（CONNECT）：可选用户名密码认证，记录目标后回显。
func startSOCKS5Proxy(t *testing.T, wantUser, wantPass string) (addr string, gotTarget chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	got := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		br := bufio.NewReader(conn)

		hdr := make([]byte, 2)
		if _, err := io.ReadFull(br, hdr); err != nil || hdr[0] != 5 {
			return
		}
		methods := make([]byte, int(hdr[1]))
		if _, err := io.ReadFull(br, methods); err != nil {
			return
		}
		wantAuth := wantUser != "" || wantPass != ""
		if wantAuth {
			hasAuth := false
			for _, m := range methods {
				if m == 2 {
					hasAuth = true
				}
			}
			if !hasAuth {
				_, _ = conn.Write([]byte{5, 0xff})
				return
			}
			_, _ = conn.Write([]byte{5, 2})
			ah := make([]byte, 2) // VER ULEN
			if _, err := io.ReadFull(br, ah); err != nil {
				return
			}
			user := make([]byte, int(ah[1]))
			if _, err := io.ReadFull(br, user); err != nil {
				return
			}
			pl := make([]byte, 1)
			if _, err := io.ReadFull(br, pl); err != nil {
				return
			}
			pass := make([]byte, int(pl[0]))
			if _, err := io.ReadFull(br, pass); err != nil {
				return
			}
			if string(user) != wantUser || string(pass) != wantPass {
				_, _ = conn.Write([]byte{1, 1})
				return
			}
			_, _ = conn.Write([]byte{1, 0})
		} else {
			_, _ = conn.Write([]byte{5, 0})
		}

		req := make([]byte, 4) // VER CMD RSV ATYP
		if _, err := io.ReadFull(br, req); err != nil || req[0] != 5 || req[1] != 1 {
			return
		}
		var host string
		switch req[3] {
		case 1:
			ip := make([]byte, 4)
			if _, err := io.ReadFull(br, ip); err != nil {
				return
			}
			host = net.IP(ip).String()
		case 3:
			l, err := br.ReadByte()
			if err != nil {
				return
			}
			d := make([]byte, int(l))
			if _, err := io.ReadFull(br, d); err != nil {
				return
			}
			host = string(d)
		default:
			return
		}
		pb := make([]byte, 2)
		if _, err := io.ReadFull(br, pb); err != nil {
			return
		}
		got <- net.JoinHostPort(host, strconv.Itoa(int(binary.BigEndian.Uint16(pb))))
		_, _ = conn.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
		_, _ = io.Copy(conn, br)
	}()
	return ln.Addr().String(), got
}

func TestSOCKS5ProxyDialAndAuth(t *testing.T) {
	// 无认证 + 裸 host:port（按 socks5）+ IP 目标
	proxyAddr, gotTarget := startSOCKS5Proxy(t, "", "")
	t.Setenv("PB_P2P_PROXY", proxyAddr)
	conn, err := dialProxyTimeout("tcp", "192.0.2.10:80", 2*time.Second)
	if err != nil {
		t.Fatalf("经 SOCKS5 代理拨号: %v", err)
	}
	if _, err := conn.Write([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "pong" {
		t.Fatalf("隧道回显失败: %q err=%v", buf, err)
	}
	_ = conn.Close()
	if target := <-gotTarget; target != "192.0.2.10:80" {
		t.Fatalf("代理看到目标 %q, want 192.0.2.10:80", target)
	}

	// 用户名密码认证 + 域名目标（由代理侧解析）
	proxyAddr2, gotTarget2 := startSOCKS5Proxy(t, "u1", "p2")
	t.Setenv("PB_P2P_PROXY", "socks5://u1:p2@"+proxyAddr2)
	conn2, err := dialProxyTimeout("tcp", "relay.example:12347", 2*time.Second)
	if err != nil {
		t.Fatalf("带认证 SOCKS5 拨号: %v", err)
	}
	defer func() { _ = conn2.Close() }()
	if _, err := conn2.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	_ = conn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf2 := make([]byte, 2)
	if _, err := io.ReadFull(conn2, buf2); err != nil || string(buf2) != "ok" {
		t.Fatalf("隧道回显失败: %q err=%v", buf2, err)
	}
	if target := <-gotTarget2; target != "relay.example:12347" {
		t.Fatalf("代理看到目标 %q, want relay.example:12347", target)
	}
}

// startHTTPForwardProxy 最小普通 HTTP 代理（非 CONNECT）：对绝对 URI 请求回 /health JSON。
func startHTTPForwardProxy(t *testing.T) (addr string, gotHost chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	got := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			return
		}
		got <- req.Host
		body := `{"status":"ok","version":"test","relay_port":12347}`
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(body), body)
	}()
	return ln.Addr().String(), got
}

// TestRegistryHTTPViaProxy 校验 registryAPI 的 HTTP 客户端确实走 PB_P2P_PROXY。
func TestRegistryHTTPViaProxy(t *testing.T) {
	proxyAddr, gotHost := startHTTPForwardProxy(t)
	t.Setenv("PB_P2P_PROXY", "http://"+proxyAddr)
	api := newRegistryAPI("http://registry.test:12346")
	var out map[string]any
	if err := api.do(context.Background(), http.MethodGet, "/health", nil, &out); err != nil {
		t.Fatalf("经 HTTP 代理访问 registry: %v", err)
	}
	if out["status"] != "ok" {
		t.Fatalf("响应解码不符: %+v", out)
	}
	if host := <-gotHost; host != "registry.test:12346" {
		t.Fatalf("代理看到 Host %q, want registry.test:12346", host)
	}
}
