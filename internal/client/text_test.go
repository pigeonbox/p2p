package client

import (
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/wire"
)

func TestNormalizeTextMessage(t *testing.T) {
	good := TextMessage{ID: 1, Kind: TextKindText, Name: "  备注\x1b[31m/a\\b  ", Text: "你好 world"}
	got, err := NormalizeTextMessage(good)
	if err != nil {
		t.Fatalf("合法文本应通过: %v", err)
	}
	if got.Kind != TextKindText || got.Text != good.Text {
		t.Fatalf("规范化漂移: %+v", got)
	}
	if strings.ContainsAny(got.Name, "\x1b/\\") || strings.Contains(got.Name, "  ") {
		t.Fatalf("展示名未消毒: %q", got.Name)
	}
	if _, err := NormalizeTextMessage(TextMessage{ID: 1, Kind: TextKindClipboard, Text: ""}); err != nil {
		t.Fatalf("空文本应合法: %v", err)
	}
	// 超限（64 KiB UTF-8 字节上限）
	if _, err := NormalizeTextMessage(TextMessage{ID: 1, Kind: TextKindText, Text: strings.Repeat("a", MaxTextBytes+1)}); err == nil {
		t.Fatal("超限文本应拒")
	}
	// 多字节按字节计：64KiB 边界内合法
	if _, err := NormalizeTextMessage(TextMessage{ID: 1, Kind: TextKindText, Text: strings.Repeat("中", MaxTextBytes/3)}); err != nil {
		t.Fatalf("边界内 UTF-8 应合法: %v", err)
	}
	// 非法 UTF-8 / kind / id
	if _, err := NormalizeTextMessage(TextMessage{ID: 1, Kind: TextKindText, Text: string([]byte{0xff, 0xfe})}); err == nil {
		t.Fatal("非法 UTF-8 应拒")
	}
	if _, err := NormalizeTextMessage(TextMessage{ID: 1, Kind: "evil", Text: "x"}); err == nil {
		t.Fatal("未知 kind 应拒")
	}
	if _, err := NormalizeTextMessage(TextMessage{ID: 0, Kind: TextKindText, Text: "x"}); err == nil {
		t.Fatal("id<=0 应拒")
	}
	// 展示名限长 128 rune
	long := TextMessage{ID: 1, Kind: TextKindText, Name: strings.Repeat("名", 200), Text: "x"}
	norm, err := NormalizeTextMessage(long)
	if err != nil || len([]rune(norm.Name)) != 128 {
		t.Fatalf("展示名限长失败: err=%v len=%d", err, len([]rune(norm.Name)))
	}
}

func TestEscapeTextForDisplay(t *testing.T) {
	in := "hi\x1b[31m\r\x07\n\tok\u0085"
	want := `hi\x1b[31m\r\x07` + "\n\tok" + `\x85`
	if got := EscapeTextForDisplay(in); got != want {
		t.Fatalf("控制字符转义不符:\n got=%q\nwant=%q", got, want)
	}
}

func quietClient(accept func(TextMessage) (bool, string)) *Client {
	return &Client{log: slog.New(discardHandler{}), opt: Options{AcceptText: accept}}
}

// TestTextConnAcceptReject 文本消息状态机：接受/拒绝（显式回执）/缺省拒绝
// （AcceptText=nil —— 不自动接受也不自动写剪贴板）/回执 ID 校验。
func TestTextConnAcceptReject(t *testing.T) {
	key := [32]byte{12}
	msg := TextMessage{ID: 1, Kind: TextKindClipboard, Name: "备注", Text: "hello text\x1b[31m"}

	t.Run("接受", func(t *testing.T) {
		snd, rcv := pipeXport(t, key)
		got := make(chan TextMessage, 1)
		c := quietClient(func(m TextMessage) (bool, string) {
			got <- m
			return true, ""
		})
		errCh := make(chan error, 1)
		go func() { errCh <- sendTextOnConn(snd.ctrl, msg) }()
		mt, body, err := rcv.ctrl.ReadMsgWithDeadline(2 * time.Second)
		if err != nil || mt != wire.MsgText {
			t.Fatalf("接收帧异常: type=%d err=%v", mt, err)
		}
		if err := c.handleTextMessage(rcv.ctrl, body); err != nil {
			t.Fatalf("handleTextMessage: %v", err)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("发送侧应成功: %v", err)
		}
		m := <-got
		if m.Text != msg.Text || m.Kind != msg.Kind || m.Name != msg.Name {
			t.Fatalf("接受门收到内容漂移: %+v", m)
		}
	})

	t.Run("拒绝回执显式", func(t *testing.T) {
		snd, rcv := pipeXport(t, key)
		c := quietClient(func(TextMessage) (bool, string) { return false, "用户拒绝" })
		errCh := make(chan error, 1)
		go func() { errCh <- sendTextOnConn(snd.ctrl, msg) }()
		_, body, err := rcv.ctrl.ReadMsgWithDeadline(2 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		rerr := c.handleTextMessage(rcv.ctrl, body)
		if rerr == nil || !strings.Contains(rerr.Error(), "用户拒绝") {
			t.Fatalf("接收侧拒绝错误异常: %v", rerr)
		}
		serr := <-errCh
		if serr == nil || !strings.Contains(serr.Error(), "接收方拒绝文本消息") || !strings.Contains(serr.Error(), "用户拒绝") {
			t.Fatalf("发送侧应收到拒绝回执: %v", serr)
		}
	})

	t.Run("缺省拒绝(不自动接受/不写剪贴板)", func(t *testing.T) {
		snd, rcv := pipeXport(t, key)
		c := quietClient(nil)
		errCh := make(chan error, 1)
		go func() { errCh <- sendTextOnConn(snd.ctrl, msg) }()
		_, body, err := rcv.ctrl.ReadMsgWithDeadline(2 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		rerr := c.handleTextMessage(rcv.ctrl, body)
		if rerr == nil || !strings.Contains(rerr.Error(), "未启用文本消息") {
			t.Fatalf("缺省应拒绝文本: %v", rerr)
		}
		if serr := <-errCh; serr == nil || !strings.Contains(serr.Error(), "未启用文本消息") {
			t.Fatalf("发送侧应收到未启用拒绝: %v", serr)
		}
	})

	t.Run("回执ID不符", func(t *testing.T) {
		snd, rcv := pipeXport(t, key)
		errCh := make(chan error, 1)
		go func() { errCh <- sendTextOnConn(snd.ctrl, msg) }()
		mt, _, err := rcv.ctrl.ReadMsgWithDeadline(2 * time.Second)
		if err != nil || mt != wire.MsgText {
			t.Fatalf("接收帧异常: %d %v", mt, err)
		}
		body, _ := json.Marshal(textAckMsg{ID: 99, OK: true})
		if err := rcv.ctrl.WriteMsg(wire.MsgTextAck, body); err != nil {
			t.Fatal(err)
		}
		if serr := <-errCh; serr == nil || !strings.Contains(serr.Error(), "回执 ID 不符") {
			t.Fatalf("ID 不符应报错: %v", serr)
		}
	})
}

// TestSendTextEndToEnd 端到端：真实注册/信令/中继路径发文本，接收方接受门
// 收到消息、发送方等回执成功后返回。负对照：接收方 AcceptText==nil 时发送
// 失败（缺省不自动接受，更不自动写剪贴板）。
func TestSendTextEndToEnd(t *testing.T) {
	f := newFixture(t, true)
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	sndOpts := testOpts(f, "text-send")
	sndOpts.DisablePunch = true
	rcvOpts := testOpts(f, "text-recv")
	rcvOpts.DisablePunch = true
	got := make(chan TextMessage, 1)
	rcvOpts.AcceptText = func(m TextMessage) (bool, string) {
		got <- m
		return true, ""
	}
	snd, err := New(sndOpts)
	if err != nil {
		t.Fatal(err)
	}
	rcv, err := New(rcvOpts)
	if err != nil {
		t.Fatal(err)
	}
	sndErr := make(chan error, 1)
	go func() {
		_, err := snd.SendText("你好，文本世界\x1b[31m", TextKindClipboard, "备注", code)
		sndErr <- err
	}()
	waitForAnnounce(t, f.base, code)
	files, err := rcv.Receive(code, t.TempDir())
	if err != nil {
		t.Fatalf("Receive 文本失败: %v", err)
	}
	if len(files) != 0 {
		t.Fatalf("文本会话不应产生文件: %v", files)
	}
	select {
	case err := <-sndErr:
		if err != nil {
			t.Fatalf("发送侧应成功: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("发送侧未返回")
	}
	m := <-got
	if m.Text != "你好，文本世界\x1b[31m" || m.Kind != TextKindClipboard || m.Name != "备注" {
		t.Fatalf("接收文本漂移: %+v", m)
	}
}

// TestSendTextEndToEndRejected 缺省接收方（未设 AcceptText）拒收文本，
// 发送方必须得到可读拒绝错误。
func TestSendTextEndToEndRejected(t *testing.T) {
	f := newFixture(t, true)
	code, err := GenerateCode()
	if err != nil {
		t.Fatal(err)
	}
	sndOpts := testOpts(f, "text-send-rej")
	sndOpts.DisablePunch = true
	rcvOpts := testOpts(f, "text-recv-rej")
	rcvOpts.DisablePunch = true
	snd, err := New(sndOpts)
	if err != nil {
		t.Fatal(err)
	}
	rcv, err := New(rcvOpts)
	if err != nil {
		t.Fatal(err)
	}
	sndErr := make(chan error, 1)
	go func() {
		_, err := snd.SendText("hello", TextKindText, "", code)
		sndErr <- err
	}()
	waitForAnnounce(t, f.base, code)
	if _, err := rcv.Receive(code, t.TempDir()); err == nil || !strings.Contains(err.Error(), "未启用文本消息") {
		t.Fatalf("接收侧应拒绝文本: %v", err)
	}
	select {
	case err := <-sndErr:
		if err == nil || !strings.Contains(err.Error(), "未启用文本消息") {
			t.Fatalf("发送侧应收到拒绝错误: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("发送侧未返回")
	}
}
