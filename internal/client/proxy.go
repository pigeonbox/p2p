package client

// proxy.go — R1.4 受限网络代理支持（PB_P2P_PROXY，env 注入，零新依赖）。
//
// 覆盖：注册中心 HTTP + WS 信令 + 中继/可达性 TCP 探测（走代理隧道）。
// 不覆盖：UDP 打洞与局域网 beacon（仍从本地网卡直出；若网络只放行代理，
// 打洞自然失败并照常回落经代理的中继）。支持：
//   socks5://[user:pass@]host:port   （socks5h:// 同义；裸 host:port 按 socks5）
//   http://[user:pass@]host:port     （HTTP CONNECT 隧道；不含 HTTPS 代理）
// 缺省未设置 = 逐字现状（不创建自定义 Transport / 不替换 WS Dialer）。

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const proxyEnvVar = "PB_P2P_PROXY"

type proxySpec struct {
	kind string // "socks5" | "http"
	addr string // 代理 host:port
	user string
	pass string
}

func proxyFromEnv() (*proxySpec, error) {
	raw := strings.TrimSpace(os.Getenv(proxyEnvVar))
	if raw == "" {
		return nil, nil
	}
	if !strings.Contains(raw, "://") {
		raw = "socks5://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%s 解析失败: %w", proxyEnvVar, err)
	}
	var kind string
	switch strings.ToLower(u.Scheme) {
	case "socks5", "socks5h":
		kind = "socks5"
	case "http":
		kind = "http"
	default:
		return nil, fmt.Errorf("%s 不支持的 scheme %q（支持 socks5:// 或 http://）", proxyEnvVar, u.Scheme)
	}
	if u.Hostname() == "" || u.Port() == "" {
		return nil, fmt.Errorf("%s 缺 host:port: %q", proxyEnvVar, raw)
	}
	var user, pass string
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	return &proxySpec{kind: kind, addr: u.Host, user: user, pass: pass}, nil
}

func proxyConfigured() bool {
	return strings.TrimSpace(os.Getenv(proxyEnvVar)) != ""
}

// httpTransportForProxy PB_P2P_PROXY 已设置时返回走代理的 Transport；未设置
// 返回 nil（调用方维持缺省 Transport/环境变量行为——缺省逐字不变）。
// http 代理走标准 ProxyURL（http 目标绝对 URI / https 目标 CONNECT 由
// net/http 自处理）；socks5 代理走自定义 DialContext。
func httpTransportForProxy() *http.Transport {
	if !proxyConfigured() {
		return nil
	}
	spec, err := proxyFromEnv()
	if err != nil {
		return &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) { return nil, err },
		}
	}
	tr := &http.Transport{
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   10 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	if spec.kind == "http" {
		u := &url.URL{Scheme: "http", Host: spec.addr}
		if spec.user != "" || spec.pass != "" {
			u.User = url.UserPassword(spec.user, spec.pass)
		}
		tr.Proxy = http.ProxyURL(u)
		return tr
	}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return dialProxyContext(ctx, network, addr)
	}
	return tr
}

// httpClientForProxy 代理场景用带代理 Transport 的 Client；未配置返回 nil。
func httpClientForProxy() *http.Client {
	tr := httpTransportForProxy()
	if tr == nil {
		return nil
	}
	return &http.Client{Transport: tr}
}

// dialProxyContext 建立到 addr 的 TCP 连接：无代理=直连；有代理=SOCKS5/HTTP CONNECT。
func dialProxyContext(ctx context.Context, network, addr string) (net.Conn, error) {
	spec, err := proxyFromEnv()
	if err != nil {
		return nil, err
	}
	if spec == nil {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	switch network {
	case "tcp", "tcp4", "tcp6":
	default:
		return nil, fmt.Errorf("PB_P2P_PROXY 仅支持 TCP（%s）", network)
	}
	return dialViaProxy(ctx, spec, addr)
}

func dialProxyTimeout(network, addr string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return dialProxyContext(ctx, network, addr)
}

func dialViaProxy(ctx context.Context, spec *proxySpec, target string) (net.Conn, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", spec.addr)
	if err != nil {
		return nil, fmt.Errorf("连接代理 %s: %w", spec.addr, err)
	}
	// 握手阶段统一设截止：ctx 截止优先，无则 10s；成功后清零。
	deadline := time.Now().Add(10 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	closeOnErr := func(err error) (net.Conn, error) {
		_ = conn.Close()
		return nil, err
	}
	switch spec.kind {
	case "socks5":
		if err := socks5Connect(conn, spec, target); err != nil {
			return closeOnErr(err)
		}
	case "http":
		c, err := httpConnectTunnel(conn, spec, target)
		if err != nil {
			return closeOnErr(err)
		}
		conn = c
	default:
		return closeOnErr(fmt.Errorf("未知代理类型 %q", spec.kind))
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// socks5Connect 在已连到代理的 conn 上完成 SOCKS5（RFC 1928/1929）CONNECT。
func socks5Connect(conn net.Conn, spec *proxySpec, target string) error {
	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		return fmt.Errorf("目标地址非法 %q: %w", target, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("目标端口非法 %q", target)
	}

	methods := []byte{0x00}
	if spec.user != "" || spec.pass != "" {
		methods = []byte{0x00, 0x02}
	}
	greet := append([]byte{5, byte(len(methods))}, methods...)
	if _, err := conn.Write(greet); err != nil {
		return fmt.Errorf("socks5 问候: %w", err)
	}
	var hdr [2]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return fmt.Errorf("socks5 方法应答: %w", err)
	}
	if hdr[0] != 5 {
		return fmt.Errorf("socks5 协议版本异常: %d", hdr[0])
	}
	switch hdr[1] {
	case 0x00:
		// 无认证
	case 0x02:
		if spec.user == "" && spec.pass == "" {
			return errors.New("socks5 代理要求用户名密码（PB_P2P_PROXY 未提供）")
		}
		if len(spec.user) > 255 || len(spec.pass) > 255 {
			return errors.New("socks5 用户名/密码过长")
		}
		auth := []byte{1, byte(len(spec.user))}
		auth = append(auth, spec.user...)
		auth = append(auth, byte(len(spec.pass)))
		auth = append(auth, spec.pass...)
		if _, err := conn.Write(auth); err != nil {
			return fmt.Errorf("socks5 认证发送: %w", err)
		}
		var ab [2]byte
		if _, err := io.ReadFull(conn, ab[:]); err != nil {
			return fmt.Errorf("socks5 认证应答: %w", err)
		}
		if ab[1] != 0 {
			return errors.New("socks5 认证失败")
		}
	case 0xff:
		return errors.New("socks5 代理无可接受认证方式")
	default:
		return fmt.Errorf("socks5 代理返回未知方法: %d", hdr[1])
	}

	req := []byte{5, 1, 0} // VER CMD=CONNECT RSV
	if ip := net.ParseIP(host); ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			req = append(req, 1)
			req = append(req, ip4...)
		} else {
			ip16 := ip.To16()
			if ip16 == nil {
				return fmt.Errorf("socks5 目标 IP 非法: %q", host)
			}
			req = append(req, 4)
			req = append(req, ip16...)
		}
	} else {
		if host == "" || len(host) > 255 {
			return fmt.Errorf("socks5 目标域名非法: %q", host)
		}
		req = append(req, 3, byte(len(host)))
		req = append(req, host...)
	}
	req = binary.BigEndian.AppendUint16(req, uint16(port))
	if _, err := conn.Write(req); err != nil {
		return fmt.Errorf("socks5 CONNECT 发送: %w", err)
	}

	var rh [4]byte
	if _, err := io.ReadFull(conn, rh[:]); err != nil {
		return fmt.Errorf("socks5 CONNECT 应答: %w", err)
	}
	if rh[0] != 5 {
		return fmt.Errorf("socks5 CONNECT 版本异常: %d", rh[0])
	}
	if rh[1] != 0 {
		return fmt.Errorf("socks5 CONNECT 被拒: %s", socks5ReplyText(rh[1]))
	}
	var addrLen int
	switch rh[3] {
	case 1:
		addrLen = 4
	case 4:
		addrLen = 16
	case 3:
		var lb [1]byte
		if _, err := io.ReadFull(conn, lb[:]); err != nil {
			return fmt.Errorf("socks5 应答域名长度: %w", err)
		}
		addrLen = int(lb[0])
	default:
		return fmt.Errorf("socks5 应答地址类型未知: %d", rh[3])
	}
	if _, err := io.CopyN(io.Discard, conn, int64(addrLen+2)); err != nil {
		return fmt.Errorf("socks5 应答地址: %w", err)
	}
	return nil
}

func socks5ReplyText(rep byte) string {
	switch rep {
	case 0:
		return "成功"
	case 1:
		return "general failure"
	case 2:
		return "connection not allowed"
	case 3:
		return "network unreachable"
	case 4:
		return "host unreachable"
	case 5:
		return "connection refused"
	case 6:
		return "TTL expired"
	case 7:
		return "command not supported"
	case 8:
		return "address type not supported"
	default:
		return fmt.Sprintf("reply=%d", rep)
	}
}

// bufferedConn 保留 HTTP CONNECT 应答解析时可能预读进缓冲的字节。
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// httpConnectTunnel 在已连到代理的 conn 上完成 HTTP CONNECT 隧道握手。
func httpConnectTunnel(conn net.Conn, spec *proxySpec, target string) (net.Conn, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", target, target)
	if spec.user != "" || spec.pass != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(spec.user + ":" + spec.pass))
		fmt.Fprintf(&b, "Proxy-Authorization: Basic %s\r\n", cred)
	}
	b.WriteString("\r\n")
	if _, err := io.WriteString(conn, b.String()); err != nil {
		return nil, fmt.Errorf("http 代理 CONNECT 发送: %w", err)
	}
	br := bufio.NewReader(conn)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("http 代理 CONNECT 应答: %w", err)
	}
	fields := strings.Fields(statusLine)
	if len(fields) < 2 || !strings.HasPrefix(fields[0], "HTTP/") {
		return nil, fmt.Errorf("http 代理应答非法: %q", strings.TrimSpace(statusLine))
	}
	code, _ := strconv.Atoi(fields[1])
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("http 代理应答头: %w", err)
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("http 代理 CONNECT 被拒: %s", strings.TrimSpace(statusLine))
	}
	return &bufferedConn{Conn: conn, r: br}, nil
}
