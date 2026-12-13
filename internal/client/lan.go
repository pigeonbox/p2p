package client

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/oekit/concurrency/async"

	"github.com/pigeonbox/p2p/internal/beacon"
	"github.com/pigeonbox/p2p/internal/registry"
	"github.com/pigeonbox/p2p/internal/signaling"
)

// 本地发现 LAN 配对腿（p2p#88 / Layer A1，设计稿 docs/LAN-BEACON-DESIGN.md §6）。
//
// 亮码方 = beacon 发射 + 临时 TCP 监听（lanAcceptOnce）；敲码方 = beacon 监听
// + 拨入（lanDialPeer）。握手 = 双向 hello——载荷/验法与 registry 信道**同口径**
// （ParseNodeID + BuildJoinPayload 签名 + CheckTimestamp 时间窗），身份不降级；
// registry 独有的租约准入在 LAN 侧由「配对门（PAKE）+ 每会话单次胜出」补位。
// 之后 channel 的 data 帧原样：negotiateVersion → PAKE → 候选 → establish。

const (
	lanHelloTimeout = 5 * time.Second // hello 读写截止（慢速占位不许超过它）
	lanMaxFailPerIP = 3               // 单 IP 会话内 PAKE 门失败上限（防在线枚举占位）
	lanFrameMax     = 1 << 20         // 帧上限（对齐 wire 1MB 精神）
)

// lanInstance 进程实例 id（对端重启诊断，不参与匹配）。
var lanInstance = beacon.NewInstance()

// lanHello LAN 信道握手帧——与 registry 信道 hello 同 JSON 形、同签名载荷。
type lanHello struct {
	Type   string `json:"type"` // 恒 "hello"
	NodeID string `json:"node_id"`
	TS     int64  `json:"ts"`
	Sig    string `json:"sig"`
}

// lanConn 长度前缀 JSON 帧 over TCP——与 WS 逐帧语义一一对应，
// channel 的 send/recv/exchange 契约不感知底层（设计稿 §6）。
type lanConn struct{ c net.Conn }

func (l *lanConn) WriteJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > lanFrameMax {
		return fmt.Errorf("LAN 帧超限: %d", len(b))
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(b)))
	if _, err := l.c.Write(hdr[:]); err != nil {
		return err
	}
	_, err = l.c.Write(b)
	return err
}

func (l *lanConn) ReadJSON(v any) error {
	var hdr [4]byte
	if _, err := io.ReadFull(l.c, hdr[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > lanFrameMax {
		return fmt.Errorf("LAN 帧长非法: %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(l.c, buf); err != nil {
		return err
	}
	return json.Unmarshal(buf, v)
}

func (l *lanConn) SetReadDeadline(t time.Time) error  { return l.c.SetReadDeadline(t) }
func (l *lanConn) SetWriteDeadline(t time.Time) error { return l.c.SetWriteDeadline(t) }
func (l *lanConn) Close() error                       { return l.c.Close() }

// beaconPort 本地发现端口：Options 显式 > env > 缺省。
func (c *Client) beaconPort() int {
	if c.opt.BeaconPort > 0 {
		return c.opt.BeaconPort
	}
	if v := os.Getenv("PB_P2P_BEACON_PORT"); v != "" {
		if p, err := strconv.Atoi(v); err == nil && p > 0 && p <= 65535 {
			return p
		}
	}
	return beacon.DefaultPort
}

// buildLANHello 构造本端 hello（与 registry 信道同载荷：CodeHash 绑定会话）。
func (c *Client) buildLANHello(code string) lanHello {
	ts := time.Now().Unix()
	hash := registry.CodeHash(code)
	return lanHello{
		Type:   "hello",
		NodeID: c.id.id,
		TS:     ts,
		Sig:    c.id.sign(signaling.BuildJoinPayload(c.id.id, hash, ts)),
	}
}

// verifyLANHello 验对端 hello——**用自己的** CodeHash(code) 作绑定（对端
// 报什么 hash 不作数，防换 hash 骗签）；node_id 即公钥，验签即身份。
func verifyLANHello(h lanHello, code string) (string, error) {
	if h.Type != "hello" || h.NodeID == "" {
		return "", fmt.Errorf("LAN 信道: hello 缺失或非法")
	}
	pub, err := registry.ParseNodeID(h.NodeID)
	if err != nil {
		return "", fmt.Errorf("LAN 信道: node_id 非法: %w", err)
	}
	hash := registry.CodeHash(code)
	if err := registry.VerifySignature(pub, signaling.BuildJoinPayload(h.NodeID, hash, h.TS), h.Sig); err != nil {
		return "", fmt.Errorf("LAN 信道: 签名校验失败: %w", err)
	}
	if err := registry.CheckTimestamp(h.TS, time.Now()); err != nil {
		return "", fmt.Errorf("LAN 信道: 时间戳过期: %w", err)
	}
	return h.NodeID, nil
}

// lanFailures 单 IP 的 PAKE 门失败计数（会话内；防在线枚举反复占位——
// p2p#46 配额教训的 LAN 对等物）。
func (c *Client) lanNoteFailure(ip string) bool { // 返回 true = 超限(应放弃该 IP)
	c.lanFailMu.Lock()
	defer c.lanFailMu.Unlock()
	if c.lanFail == nil {
		c.lanFail = map[string]int{}
	}
	c.lanFail[ip]++
	return c.lanFail[ip] >= lanMaxFailPerIP
}

// lanAcceptOnce 亮码方腿：beacon 发射 + 临时 TCP 监听，等第一个通过
// hello 验证的拨入（每会话单次胜出——错口令者占一次位、PAKE 门后被
// 计数拒绝，天然限速在线枚举）。ctx 到期即止（窗口=channelJoinWait）。
func (c *Client) lanAcceptOnce(ctx context.Context, code string) (*channel, string, error) {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return nil, "", fmt.Errorf("LAN 信道监听: %w", err)
	}
	defer func() { _ = ln.Close() }()
	port := ln.Addr().(*net.TCPAddr).Port

	ann := beacon.Announce{
		NodeID:   c.id.id,
		Kind:     beacon.KindBlind, // sendChannel 内的 code 恒为强口令（配对码流以 secret 复用本段）
		Value:    beacon.Blind(code),
		TCPPort:  port,
		Nonce:    beacon.NewNonce(),
		Instance: lanInstance,
	}
	b, err := beacon.NewBroadcaster(c.beaconPort(), ann, 0)
	if err != nil {
		return nil, "", fmt.Errorf("LAN beacon 发射: %w", err)
	}
	defer func() { _ = b.Close() }()
	// ctx 结束即停发（窗口外语义）；裸 go 纪律：async.GoSafe（禁裸 go 守卫）
	async.GoSafeLabeled("p2p-a1-beacon-broadcast", func() { b.Run(ctx) })

	// accept 不随 ctx 直接解除——关监听让阻塞的 Accept 返回。
	type res struct {
		conn net.Conn
		err  error
	}
	accCh := make(chan res, 1)
	async.GoSafeLabeled("p2p-a1-lan-accept", func() {
		conn, err := ln.Accept()
		accCh <- res{conn, err}
	})
	select {
	case <-ctx.Done():
		return nil, "", fmt.Errorf("LAN 等待拨入超时")
	case r := <-accCh:
		if r.err != nil {
			return nil, "", fmt.Errorf("LAN accept: %w", r.err)
		}
		return c.lanHandshake(r.conn, code, true)
	}
}

// lanDialPeer 敲码方腿：beacon 听匹配盲值 → 用公告源 IP+端口拨入 → hello。
// expected 非空时做双源交叉核对（beacon 公告的 node_id 必须 == hello 声称的
// == 调用方已知的对端——resolve 交叉核对的 LAN 等价物，设计稿 §6）。
func (c *Client) lanDialPeer(ctx context.Context, code, expected string) (*channel, string, error) {
	ln, err := beacon.NewListener(c.beaconPort())
	if err != nil {
		return nil, "", fmt.Errorf("LAN beacon 监听: %w", err)
	}
	defer func() { _ = ln.Close() }()

	filter := func(a beacon.Announce) bool {
		if a.Kind != beacon.KindBlind || a.Value != beacon.Blind(code) {
			return false
		}
		if expected != "" && a.NodeID != expected {
			return false
		}
		return a.TCPPort > 0 && a.SrcIP != nil
	}
	ann, err := ln.Wait(ctx, filter)
	if err != nil {
		return nil, "", fmt.Errorf("LAN 未发现对端（beacon 窗口内无匹配盲值）: %w", err)
	}
	dialer := net.Dialer{Timeout: lanHelloTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(ann.SrcIP.String(), strconv.Itoa(ann.TCPPort)))
	if err != nil {
		return nil, "", fmt.Errorf("LAN 拨入 %s: %w", ann.SrcIP, err)
	}
	ch, ip, err := c.lanHandshake(conn, code, false)
	if err != nil {
		return nil, "", err
	}
	// 双源核对：hello 声称的 node_id 必须等于 beacon 公告的（再叠 expected）
	if ch.peerID != ann.NodeID {
		ch.close()
		return nil, "", fmt.Errorf("LAN 身份核对失败: hello %s ≠ beacon 公告 %s", shortID(ch.peerID), shortID(ann.NodeID))
	}
	return ch, ip, nil
}

// lanHandshake 双向 hello（发起方先写，接收方先读——两种角色共用）。
// 返回 channel（conn=lanConn）与对端 node_id 及 IP。
func (c *Client) lanHandshake(conn net.Conn, code string, listener bool) (*channel, string, error) {
	ip, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
	lc := &lanConn{c: conn}
	_ = conn.SetDeadline(time.Now().Add(lanHelloTimeout))
	defer func() { _ = conn.SetDeadline(time.Time{}) }() // 之后 channel 自管每帧截止

	peerID := ""
	if listener {
		var hf lanHello
		if err := lc.ReadJSON(&hf); err != nil {
			_ = conn.Close()
			return nil, ip, fmt.Errorf("LAN hello 读取: %w", err)
		}
		id, err := verifyLANHello(hf, code)
		if err != nil {
			_ = conn.Close()
			return nil, ip, err
		}
		peerID = id
		if err := lc.WriteJSON(c.buildLANHello(code)); err != nil {
			_ = conn.Close()
			return nil, ip, fmt.Errorf("LAN hello 回发: %w", err)
		}
	} else {
		if err := lc.WriteJSON(c.buildLANHello(code)); err != nil {
			_ = conn.Close()
			return nil, ip, fmt.Errorf("LAN hello 发送: %w", err)
		}
		var hf lanHello
		if err := lc.ReadJSON(&hf); err != nil {
			_ = conn.Close()
			return nil, ip, fmt.Errorf("LAN hello 读取: %w", err)
		}
		id, err := verifyLANHello(hf, code)
		if err != nil {
			_ = conn.Close()
			return nil, ip, err
		}
		peerID = id
	}
	return &channel{conn: lc, peerID: peerID}, ip, nil
}

// shortID 排障用短 id（与展示层同 8 位口径，无校验位——仅日志）。
func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}
