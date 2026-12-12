package client

import (
	"encoding/json"
	"fmt"
)

// 打洞判定互告帧（p2p#111，S1 并行化）。
//
// 为什么需要它：S1 的兜底监听只在「对端 punch 成功并拨入」时才有价值；
// 而在**对称 NAT**（双方打洞必败 ⇒ 直连率恒 0）下，对端永远不会拨入
// ⇒ 监听必然空转满一个 quicOpBudget（生产 9s）⇒ 实测端到端首字节 +8.87s
// （见 docs/SYMMETRIC-NAT-RETEST.md）。
//
// 为什么不能「先落中继、监听放后台」：发送侧一旦先走上中继，而对端 punch 成功
// ⇒ 对端只拨发送侧 ⇒ 承载错配（一中继/一直连）⇒ 正是 S1 要消灭的挂死形态。
// ⇒ 必须先拿到「对端会不会拨入」这个结论再定承载，而结论只有一个来源：
// **对端自己的 punch 结果** ⇒ 由对端经信令信道告知。
//
// 帧形态：与候选**同一把密钥**（DeriveKey(session,"cand")）密封的
// {"t":"verdict","failed":<bool>} ⇒ 形状可辨（"t" 字段）、不新增密钥派生、
// 不触碰传输 wire v5。能力位 candInfo.VerdictCap 为可选字段（旧对端忽略）。
// 只有**对端广告了能力**才会发判定帧 ⇒ 旧对端绝不会收到无法识别的帧。
const verdictFrameType = "verdict"

// verdictFrame 判定帧载荷（密封前的明文）。
type verdictFrame struct {
	T      string `json:"t"`
	Failed bool   `json:"failed"`
}

// sendVerdict 把本侧打洞判定发给对端。
func sendVerdict(ch *channel, k [32]byte, failed bool) error {
	plain, err := json.Marshal(verdictFrame{T: verdictFrameType, Failed: failed})
	if err != nil {
		return err
	}
	boxed, err := seal(k, plain)
	if err != nil {
		return err
	}
	return ch.send(boxed)
}

// recvVerdict 读对端打洞判定（failed=true ⇔ 对端 punch 失败 ⇒ 对端不会拨入）。
func recvVerdict(ch *channel, k [32]byte) (failed bool, err error) {
	boxed, err := ch.recv()
	if err != nil {
		return false, err
	}
	plain, err := open(k, boxed)
	if err != nil {
		return false, fmt.Errorf("判定帧解密失败: %w", err)
	}
	var v verdictFrame
	if err := json.Unmarshal(plain, &v); err != nil {
		return false, fmt.Errorf("判定帧解析: %w", err)
	}
	if v.T != verdictFrameType {
		return false, fmt.Errorf("非判定帧(t=%q)", v.T)
	}
	return v.Failed, nil
}

// peekVerdict 判断一个已收到的 data 帧负载是不是判定帧；是则给出其内容。
//
// 升级路径读帧时用它**跳过**判定帧：只有「发送侧且自己失败」那一侧会读判定，
// 另一侧的判定帧会滞留在信道里 ⇒ 不跳过就会被误当 offer ⇒ 升级失败。
func peekVerdict(k [32]byte, raw []byte) (failed bool, ok bool) {
	plain, err := open(k, raw)
	if err != nil {
		return false, false
	}
	var v verdictFrame
	if err := json.Unmarshal(plain, &v); err != nil || v.T != verdictFrameType {
		return false, false
	}
	return v.Failed, true
}

// recvOffer 读升级 offer；**跳过**打洞判定帧（见 peekVerdict 注释）。
func recvOffer(ch *channel, k [32]byte) ([]byte, error) {
	for {
		raw, err := ch.recv()
		if err != nil {
			return nil, err
		}
		if _, isVerdict := peekVerdict(k, raw); isVerdict {
			continue
		}
		return raw, nil
	}
}
