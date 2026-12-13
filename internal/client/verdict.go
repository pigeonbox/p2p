package client

import (
	"encoding/json"
	"fmt"
)

// 打洞后控制帧（p2p#111 判定互告 → p2p S3 族协商）。
//
// 三个帧型，同一把密钥（DeriveKey(session,"cand")）密封，靠 "t" 字段区分：
//
//	post    打洞后自述：failed=我打洞失败；fam=我要拨的那一族（仅拨号方有意义）
//	verdict v0.17.0 的旧判定帧（只有 failed）——形状保留，向后兼容旧对端
//	ack     发送侧回执：「那一族的监听已就绪，可以拨了」
//
// 为什么都放在信令信道（而不是传输 wire）：wire v5 是破坏性冻结线，往上加字段等于宣告 v6；
// 信令层加帧不影响 wire 版本（沿用 candInfo「JSON 字段向后兼容」的老先例）。
//
// 能力位（candInfo）：VerdictCap=支持自述/判定互告（v0.17.0 引入）；
// FamCap=支持**族协商**（S3 引入）⇒ 只有对端广告了 FamCap，本端才发 post 形状
// （带族）与 ack ⇒ 旧对端收到的一直是它认识的 verdict 帧 ⇒ 互操作不劣化。
const (
	controlPost    = "post"
	controlVerdict = "verdict"
	controlAck     = "ack"
)

// controlFrame 控制帧载荷（密封前的明文）。
type controlFrame struct {
	T      string `json:"t"`
	Failed bool   `json:"failed,omitempty"`
	Fam    string `json:"fam,omitempty"`
}

// sendControl 发一条控制帧。
func sendControl(ch *channel, k [32]byte, f controlFrame) error {
	plain, err := json.Marshal(f)
	if err != nil {
		return err
	}
	boxed, err := seal(k, plain)
	if err != nil {
		return err
	}
	return ch.send(boxed)
}

// recvControl 读一条控制帧（post / verdict / ack 皆可）。
func recvControl(ch *channel, k [32]byte) (controlFrame, error) {
	boxed, err := ch.recv()
	if err != nil {
		return controlFrame{}, err
	}
	plain, err := open(k, boxed)
	if err != nil {
		return controlFrame{}, fmt.Errorf("控制帧解密失败: %w", err)
	}
	var f controlFrame
	if err := json.Unmarshal(plain, &f); err != nil {
		return controlFrame{}, fmt.Errorf("控制帧解析: %w", err)
	}
	switch f.T {
	case controlPost, controlVerdict, controlAck:
		return f, nil
	default:
		return controlFrame{}, fmt.Errorf("非控制帧(t=%q)", f.T)
	}
}

// sendAck 发回执（「那一族的监听已就绪，可以拨了」）。
func sendAck(ch *channel, k [32]byte) error {
	return sendControl(ch, k, controlFrame{T: controlAck})
}

// recvAck 读回执。
func recvAck(ch *channel, k [32]byte) error {
	f, err := recvControl(ch, k)
	if err != nil {
		return err
	}
	if f.T != controlAck {
		return fmt.Errorf("非回执帧(t=%q)", f.T)
	}
	return nil
}

// peekControl 判断一个已收到的 data 帧负载是不是控制帧；是则给出其内容。
//
// 升级路径读帧时用它**跳过**控制帧：自述/回执只在该阶段出现，若被误当 offer
// ⇒ 升级静默失败；反之控制帧滞留在缓冲里 ⇒ 不跳过就会把控制帧误当 offer。
func peekControl(k [32]byte, raw []byte) (controlFrame, bool) {
	plain, err := open(k, raw)
	if err != nil {
		return controlFrame{}, false
	}
	var f controlFrame
	if err := json.Unmarshal(plain, &f); err != nil {
		return controlFrame{}, false
	}
	switch f.T {
	case controlPost, controlVerdict, controlAck:
		return f, true
	}
	return controlFrame{}, false
}

// recvOffer 读升级 offer；**跳过**控制帧（见 peekControl 注释）。
func recvOffer(ch *channel, k [32]byte) ([]byte, error) {
	for {
		raw, err := ch.recv()
		if err != nil {
			return nil, err
		}
		if _, isControl := peekControl(k, raw); isControl {
			continue
		}
		return raw, nil
	}
}
