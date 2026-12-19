package client

// 文本/剪贴板小消息（R3；wire v6 MsgText/MsgTextAck，2026-12-19）。
//
// 口径（docs/WIRE-V6-SYNC-DESIGN-DRAFT.md §3）：
//   - 文本上限 64 KiB UTF-8；kind ∈ text|clipboard；name 可选展示名（单层/消毒）；
//   - 接收方走接受门（Options.AcceptText；nil = 拒绝——缺省不自动接受），
//     绝不自动写入系统剪贴板（本包无任何剪贴板调用；调用方需要时显式复制）；
//   - 展示层用 EscapeTextForDisplay 转义控制字符（防终端转义序列注入）；
//   - 与文件传输各自独立状态机：连接建立后首个控制帧决定走 manifest 还是文本。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/oekit/pkg/stringx"
	"github.com/pigeonbox/p2p/internal/wire"
)

// MaxTextBytes 单条文本消息 UTF-8 字节上限（64 KiB）。
const MaxTextBytes = 64 << 10

// 文本消息 kind 取值。
const (
	TextKindText      = "text"
	TextKindClipboard = "clipboard"
)

// TextMessage 文本/剪贴板小消息载荷（JSON body of MsgText）。
type TextMessage struct {
	ID   int    `json:"id"`
	Kind string `json:"kind"` // text | clipboard
	Name string `json:"name,omitempty"`
	Text string `json:"text"`
}

type textAckMsg struct {
	ID      int    `json:"id"`
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

// sanitizeTextName 展示名单层消毒：控制字符/路径分隔符替换为空格/下划线，
// 去首尾空白，限 128 rune。空名合法（无展示名）。
func sanitizeTextName(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range name {
		switch {
		case r == '\n' || r == '\r' || r == '\t':
			b.WriteByte(' ')
		case unicode.IsControl(r):
			b.WriteByte(' ')
		case r == '/' || r == '\\':
			b.WriteByte('_')
		default:
			b.WriteRune(r)
		}
	}
	out := strings.TrimSpace(b.String())
	out, _ = stringx.TruncRunes(out, 128)
	return out
}

// NormalizeTextMessage 校验并规范化文本消息（发/收共用；防越界/非法 UTF-8/
// 未知 kind/路径型展示名）。收侧必须调用后再进接受门。
func NormalizeTextMessage(m TextMessage) (TextMessage, error) {
	if m.ID <= 0 {
		return TextMessage{}, fmt.Errorf("文本消息 id 非法: %d", m.ID)
	}
	switch m.Kind {
	case TextKindText, TextKindClipboard:
	default:
		return TextMessage{}, fmt.Errorf("文本消息 kind 非法: %q", m.Kind)
	}
	if len(m.Text) > MaxTextBytes {
		return TextMessage{}, fmt.Errorf("文本消息超限: %d 字节 > %d（请改用文件传输）", len(m.Text), MaxTextBytes)
	}
	if !utf8.ValidString(m.Text) {
		return TextMessage{}, fmt.Errorf("文本消息不是合法 UTF-8")
	}
	m.Name = sanitizeTextName(m.Name)
	return m, nil
}

// EscapeTextForDisplay 终端/日志展示前的控制字符转义：保留 \n 与 \t，
// 其余控制字符转成可见 \xNN / \uNNNN（防 ESC 序列注入终端）。
func EscapeTextForDisplay(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r == '\n' || r == '\t':
			b.WriteRune(r)
		case r == '\r':
			b.WriteString(`\r`)
		case unicode.IsControl(r):
			if r <= 0xFF {
				fmt.Fprintf(&b, `\x%02x`, r)
			} else {
				fmt.Fprintf(&b, `\u%04x`, r)
			}
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// sendTextOnConn 在已建立控制连接上发送 MsgText 并等待 MsgTextAck。
func sendTextOnConn(ctrl *wire.Conn, msg TextMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if err := ctrl.WriteMsg(wire.MsgText, body); err != nil {
		return fmt.Errorf("文本发送: %w", err)
	}
	mt, ackBody, err := ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return fmt.Errorf("文本回执接收: %w", err)
	}
	if mt != wire.MsgTextAck {
		return fmt.Errorf("期望 text_ack 帧,得到 type=%d", mt)
	}
	var ack textAckMsg
	if err := json.Unmarshal(ackBody, &ack); err != nil {
		return fmt.Errorf("文本回执解析: %w", err)
	}
	if ack.ID != msg.ID {
		return fmt.Errorf("文本回执 ID 不符: got %d want %d", ack.ID, msg.ID)
	}
	if !ack.OK {
		if ack.Message != "" {
			return fmt.Errorf("接收方拒绝文本消息: %s", ack.Message)
		}
		return fmt.Errorf("接收方拒绝文本消息")
	}
	return nil
}

func writeTextAck(ctrl *wire.Conn, id int, ok bool, message string) error {
	b, err := json.Marshal(textAckMsg{ID: id, OK: ok, Message: message})
	if err != nil {
		return err
	}
	return ctrl.WriteMsg(wire.MsgTextAck, b)
}

// handleTextMessage 接收侧处理 MsgText：校验 → 接受门（缺省拒绝）→ 回执。
// 始终回 MsgTextAck（除非回执写失败）——拒绝不静默丢。
func (c *Client) handleTextMessage(ctrl *wire.Conn, body []byte) error {
	var raw TextMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		_ = writeTextAck(ctrl, 0, false, "文本消息 JSON 非法")
		return fmt.Errorf("文本消息解析: %w", err)
	}
	msg, verr := NormalizeTextMessage(raw)
	if verr != nil {
		_ = writeTextAck(ctrl, raw.ID, false, verr.Error())
		return fmt.Errorf("文本消息非法: %w", verr)
	}
	if c.opt.AcceptText == nil {
		_ = writeTextAck(ctrl, msg.ID, false, "接收方未启用文本消息接收")
		return fmt.Errorf("文本消息被拒绝: 接收方未启用文本消息接收")
	}
	ok, reason := c.opt.AcceptText(msg)
	if !ok {
		if reason == "" {
			reason = "接收方拒绝"
		}
		_ = writeTextAck(ctrl, msg.ID, false, reason)
		return fmt.Errorf("文本消息被拒绝: %s", reason)
	}
	if err := writeTextAck(ctrl, msg.ID, true, ""); err != nil {
		return fmt.Errorf("文本回执发送: %w", err)
	}
	c.log.Info("收到文本消息", "kind", msg.Kind, "bytes", len(msg.Text))
	return nil
}

// SendText 发送单条文本/剪贴板小消息（wire v6）。返回实际使用的口令；
// 对端接受后才返回成功（拒收/超时/非法回执均报错）。kind 空按 text。
func (c *Client) SendText(text, kind, name, code string) (string, error) {
	if kind == "" {
		kind = TextKindText
	}
	msg, err := NormalizeTextMessage(TextMessage{ID: 1, Kind: kind, Name: name, Text: text})
	if err != nil {
		return "", err
	}
	if code == "" {
		if code, err = GenerateCode(); err != nil {
			return "", err
		}
	}
	dereg, annErr := c.setupNodeAnnounce(code)
	if annErr != nil {
		if c.opt.BeaconDisabled {
			return "", annErr
		}
		c.log.Warn("registry 公告失败,转本地发现（beacon）兜底", "err", annErr)
		if lerr := c.sendTextLAN(msg, code); lerr != nil {
			return code, fmt.Errorf("公告与本地发现均失败: 公告=%v; 本地=%w", annErr, lerr)
		}
		return code, nil
	}
	sendOK := false
	defer func() {
		if sendOK {
			dereg()
		}
	}()
	if err := c.sendTextChannel(msg, code); err != nil {
		return code, err
	}
	sendOK = true
	return code, nil
}

func (c *Client) sendTextChannel(msg TextMessage, code string) error {
	ch, err := joinChannel(c.log, c.opt.Registry, code, c.id, channelJoinWait)
	if err != nil {
		if c.opt.BeaconDisabled {
			return err
		}
		c.log.Warn("registry 信道不可用,转本地发现（beacon）兜底", "err", err)
		return c.sendTextLAN(msg, code)
	}
	defer ch.close()
	session, err := c.gateSend(ch, code)
	if err != nil {
		return err
	}
	return c.postGateSendText(ch, session, msg, code, c.opt.Registry)
}

func (c *Client) sendTextLAN(msg TextMessage, code string) error {
	if c.opt.BeaconDisabled {
		return fmt.Errorf("本地发现已禁用（PB_P2P_BEACON_ENABLED）")
	}
	ctx, cancel := context.WithTimeout(context.Background(), channelJoinWait)
	defer cancel()
	for {
		ch, ip, err := c.lanAcceptOnce(ctx, code)
		if err != nil {
			return fmt.Errorf("本地发现: %w", err)
		}
		session, gerr := c.gateSend(ch, code)
		if gerr != nil {
			ch.close()
			c.log.Warn("LAN 配对门未过", "ip", ip, "err", gerr)
			if c.lanNoteFailure(ip) {
				return fmt.Errorf("本地发现: 对端 %s 配对门连败 %d 次,放弃: %w", ip, lanMaxFailPerIP, gerr)
			}
			continue
		}
		err = c.postGateSendText(ch, session, msg, code, "")
		ch.close()
		return err
	}
}

// postGateSendText 文本消息发送尾段：与文件发送共用会话证书/候选/承载建立
// （PAKE 后同一套建链），建立后发 MsgText 等 MsgTextAck。
func (c *Client) postGateSendText(ch *channel, session []byte, msg TextMessage, code, regBase string) error {
	cert, ownFP, err := sessionCert()
	if err != nil {
		return fmt.Errorf("会话证书: %w", err)
	}
	sock4, sock6, mapped, releaseSockets := c.punchSockets()
	defer releaseSockets()
	own := c.buildCandidates(sock4, sock6, mapped)
	own.CertFP = ownFP
	peer, err := exchangeCandidates(ch, wire.DeriveKey(session, "cand"), own)
	if err != nil {
		_ = sock4.Close()
		_ = sock6.Close()
		return err
	}
	c.debugCandidates(own, peer)

	sw := &xswap{}
	x, via, err := c.establish(sw, sock4, sock6, mapped, session, cert, peer, true, ch, regBase)
	if err != nil {
		_ = sock4.Close()
		_ = sock6.Close()
		return err
	}
	sw.store(x)
	defer func() { sw.finish(true) }()
	c.log.Info("传输通道建立", "via", via)
	if err := sendTextOnConn(x.ctrl, msg); err != nil {
		return err
	}
	c.log.Info("文本发送完成", "code", code, "kind", msg.Kind, "bytes", len(msg.Text))
	return nil
}
