package client

import (
	"encoding/json"
	"fmt"
)

// 打洞后控制帧（p2p#111 判定互告 + S3 族协商，v6 协议必选路径）。
//
// 两个帧型，同一把密钥（DeriveKey(session,"cand")）密封，靠 "t" 字段区分：
//
//	post 打洞后自述：failed=我打洞失败；fam=我要拨的那一族（仅拨号方有意义）
//	ack  发送侧回执：「那一族的监听已就绪，可以拨了」
//
// 为什么都放在信令信道（而不是传输 wire）：信令层帧不改变 wire 帧协议，
// 仍随 wire protoVersion 严格等值；自述/回执/族协商在所有 v6 端点间必选，
// 不再保留旧判定帧或按对端能力位降级的旧路径。
const (
	controlPost = "post"
	controlAck  = "ack"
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

// recvControl 读一条控制帧（post / ack）。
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
	case controlPost, controlAck:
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
	case controlPost, controlAck:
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
