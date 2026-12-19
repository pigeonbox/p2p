package interop

// wire 互操作矩阵（pigeonbox/p2p#50）：版本协商的跨版本验收。
//
// 2026-11-30 口径变更：**v5 删除全部版本兼容逻辑**（区间协商 / floor /
// N-1 降级窗口全部退役，拍板「轻装上阵」）。矩阵随之从「窗口内放行 + 窗口
// 外拒绝」收敛为二元：**同版必通、异版必拒且可读**。
//
// 取舍（in-proc 帧模拟 vs #50 的真二进制口径）：#50 验收写的是「按 tag 检出
// 版本二进制、起双端真实进程」；本包先落零网络零二进制依赖的 in-proc 版——
// 对端握手帧按旧版 tag 的线上字节构造，经 client.NegotiateWithPeerFrame
// （与线上 sendChannel/receiveFrom 同一 negotiateVersion 实现）判定。
// 真二进制矩阵格待 CI job 落地时在本包并列补齐；届时本文件的帧字节即为
// 对端帧的对照基线。
//
// 存量端线上帧取数（git tag）：
//   - v0.9.6 / v0.6.x：出帧 `{"proto":4}`（floor 省略或字段尚不存在）；
//   - v0.7.1~v0.11.0（floor 代）：同版时 floor==proto ⇒ omitempty 后仍是
//     `{"proto":4}`；跨版窗口形态为 `{"proto":4,"floor":4}`。

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

// negotiateOnce 限时跑一次协商——验收含「不挂死」：帧层虽为同步判定，
// 仍用统一口径钉住 5s 内必须返回。
func negotiateOnce(t *testing.T, peerFrame string) (own []byte, err error) {
	t.Helper()
	type result struct {
		own []byte
		err error
	}
	ch := make(chan result, 1)
	go func() {
		o, e := client.NegotiateWithPeerFrame([]byte(peerFrame))
		ch <- result{own: o, err: e}
	}()
	select {
	case r := <-ch:
		return r.own, r.err
	case <-time.After(5 * time.Second):
		t.Fatalf("版本协商挂死(>5s)，对端帧=%s", peerFrame)
		return nil, nil // unreachable
	}
}

// TestInteropSameVersion 同版必通 + 本端出帧形态锁（wire v6）。
func TestInteropSameVersion(t *testing.T) {
	t.Run("同版通过", func(t *testing.T) {
		own, err := negotiateOnce(t, `{"proto":6}`)
		if err != nil {
			t.Fatalf("同版应通过: %v", err)
		}
		// 形态锁：v6 严格等值 ⇒ 只出 proto 一个字段。
		if string(own) != `{"proto":6}` {
			t.Fatalf("本端出帧形态漂移: got %s", own)
		}
		var f struct {
			Proto int `json:"proto"`
		}
		if err := json.Unmarshal(own, &f); err != nil || f.Proto != 6 {
			t.Fatalf("本端出帧 proto 必须 == 6: %s（解析 err=%v）", own, err)
		}
	})

	t.Run("对端带 floor 的旧形态按 proto 判同异", func(t *testing.T) {
		// floor 是被忽略的未知字段：proto 同版即通过（它不构成协商输入）。
		if _, err := negotiateOnce(t, `{"proto":6,"floor":5}`); err != nil {
			t.Fatalf("同版(忽略 floor)应通过: %v", err)
		}
	})
}

// TestInteropOlderPeerRejected 上一版/存量对端必须被可读拒绝：v6 端拒 v5/v4/v3，
// 错误必须指向升级（协议协商层错误，不是 AEAD 解密那种密码学报错），并同步
// 返回不挂死（5s 限时在 negotiateOnce 内）。
func TestInteropOlderPeerRejected(t *testing.T) {
	cases := []struct {
		name  string
		frame string // 旧版真实线上帧
		ver   string // 对端版本点名片段（无协商帧形态为空）
		want  string // 可读错误必含片段
	}{
		{"v5 上一版(等值代)", `{"proto":5}`, "对端 v5", "传输协议版本不兼容"},
		{"v5 上一版(floor 代)", `{"proto":5,"floor":5}`, "对端 v5", "传输协议版本不兼容"},
		{"v4 存量端(等值代)", `{"proto":4}`, "对端 v4", "传输协议版本不兼容"},
		{"v4 存量端(floor 代)", `{"proto":4,"floor":4}`, "对端 v4", "传输协议版本不兼容"},
		{"v3 过旧", `{"proto":3}`, "对端 v3", "传输协议版本不兼容"},
		{"v2 及以下无协商帧", `{"hello":"world"}`, "", "不支持协议协商"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := negotiateOnce(t, tc.frame)
			if err == nil {
				t.Fatalf("异版对端应被拒绝却放行: %s", tc.frame)
			}
			msg := err.Error()
			if !strings.Contains(msg, tc.want) {
				t.Fatalf("错误不可读（缺 %q）: %q", tc.want, msg)
			}
			if tc.ver != "" && !strings.Contains(msg, tc.ver) {
				t.Fatalf("错误未点名对端版本（缺 %q）: %q", tc.ver, msg)
			}
			if !strings.Contains(msg, "github.com/pigeonbox/p2p/releases") {
				t.Fatalf("错误缺升级指引: %q", msg)
			}
		})
	}
}

// TestInteropNewerPeerRejected 更高版本对端同样拒：本端不做降级、也不冒充
// 能讲更高版本——负对照，防止「区间协商」以任何形式被加回来。
func TestInteropNewerPeerRejected(t *testing.T) {
	for _, frame := range []string{`{"proto":7}`, `{"proto":7,"floor":6}`, `{"proto":8}`} {
		_, err := negotiateOnce(t, frame)
		if err == nil {
			t.Fatalf("更高版本对端应被拒绝却放行: %s", frame)
		}
		if !strings.Contains(err.Error(), "传输协议版本不兼容") {
			t.Fatalf("错误不可读: %v", err)
		}
	}
}
