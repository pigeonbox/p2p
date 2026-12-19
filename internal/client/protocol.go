// 传输协议版本协商(v3 起):配对完成后、PAKE 之前,双方经信令信道显式
// 交换协议版本。此前"破坏性变更须客户端同版"只靠行为约定,版本不一致
// 表现为 AEAD 帧解密失败的密码学报错(wire.ErrCorrupt),用户无从判断;
// 显式协商后给出可读错误。版本帧走信令信道的明文 data——它只服务可诊断性,
// 不承担认证职责(认证仍由 PAKE+传输层首帧 AEAD 把守,信令侧另有节点签名
// 准入),篡改它的最坏结果是传输失败,不构成降权。
//
// 严格等值(v5,2026-11-30):**本仓已删除全部版本兼容逻辑**——区间协商
// {proto,floor}、高版本端降级、N-1 双格式承诺一并退役(拍板「轻装上阵」,
// 废止说明见 docs/PRODUCT.md Phase 2①)。本端只讲 protoVersion,对端必须
// 同版,否则在协商层给出可读拒绝并指向下载页;每次升版都是硬切断,
// 双端须同车升级。
//
// 历史(保留供考古):
//
//	v2 (2026-10-05): 方向标签 nonce 分离+HKDF 派生(破坏性,双端同版)
//	v3 (2026-10-09): +显式版本协商;QUIC 直传多流并行分段(relay 路径帧格式不变)
//	v4 (2026-10-09): 多文件 manifest 流(逐文件授权/zstd 压缩/单遍哈希/
//	                  文件边界换源升级);帧上限 1MB(压缩批量)
//	v0.7.0~v0.11.0: 区间协商 {proto,floor} + agreed=min(双方 proto) 的
//	                  N-1 降级窗口 —— **已于 v5 删除**
//	v6 (2026-12-19): 文本/剪贴板消息 MsgText/MsgTextAck + 同步子协议消息
//	                  (20-25) 并入 wire;帧格式/密码学/文件传输 1-11 不变,
//	                  严格等值哲学不变(v5 对端在协商层被拒)。
package client

import (
	"encoding/json"
	"fmt"
)

// protoVersion 当前直传传输协议版本。**本端只讲这一版**(无 floor、无降级)。
//
//	v5 (2026-11-30): 删除全部版本兼容逻辑(区间协商/floor/N-1 双格式);
//	                  manifest 流改分片发送(解除单帧 1MB 上限与文件数的耦合),
//	                  故与 v4 线上形态不同 ⇒ v5 端拒 v4 对端是技术必要,
//	                  不是无谓嫌弃。双端须同升。
//	v6 (2026-12-19): 文本/剪贴板消息（12/13）+ 同步子协议消息（20-25）;
//	                  文件传输帧 1-11 与帧格式/密码学不变，仍严格等值。
const protoVersion = 6

// WireProtocolVersion 返回当前直传 wire 协议版本（供 capabilities/诊断展示）。
func WireProtocolVersion() int { return protoVersion }

// versionFrame 协商帧。floor 字段已随 N-1 兼容窗口一并删除——本端不再
// 声明可降级下限,收到含 floor 的对端帧也不再采信(那是旧协议形态)。
type versionFrame struct {
	Proto int `json:"proto"`
}

// versionExchanger 协商所需的最小信道面(*channel 天然满足;测试用内存假身)。
type versionExchanger interface {
	send(payload []byte) error
	recv() ([]byte, error)
}

// negotiateVersion 双方互换协议版本帧;同版通过,异版可读拒绝。两侧先发后收:
// 信令信道双向独立排队,不会互等死锁;帧序 FIFO 保证先收到对方的版本帧
// 再进入 PAKE。不返回 agreed——严格等值下它恒等于 protoVersion,留着是死重。
func negotiateVersion(ch versionExchanger) error {
	payload, err := json.Marshal(versionFrame{Proto: protoVersion})
	if err != nil {
		return err
	}
	if err := ch.send(payload); err != nil {
		return fmt.Errorf("协议版本发送: %w", err)
	}
	raw, err := ch.recv()
	if err != nil {
		return fmt.Errorf("协议版本接收: %w", err)
	}
	var peer versionFrame
	if err := json.Unmarshal(raw, &peer); err != nil || peer.Proto == 0 {
		return fmt.Errorf("对端不支持协议协商(传输协议 v2 及以下),请升级过旧一端: github.com/pigeonbox/p2p/releases")
	}
	return checkVersion(protoVersion, peer.Proto)
}

// checkVersion 版本判定(纯函数,便于单测钉住规则):严格等值。
//
// 2026-11-30 起不再有区间协商——本端 floor 恒等于 proto,对端声明的 floor
// 一并不再采信(带 floor 即旧协议形态,只读 proto 判同异)。文案点名双方
// 版本并指向「较旧的一端」:对端更旧时指对端,本端更旧时指本端,两个方向
// 都读得通。
func checkVersion(local, peer int) error {
	if peer == local {
		return nil
	}
	return fmt.Errorf("传输协议版本不兼容: 本端 v%d,对端 v%d——请升级较旧的一端: github.com/pigeonbox/p2p/releases",
		local, peer)
}

// NegotiateWithPeerFrame 版本协商的 in-proc 对端模拟面(wire 互操作矩阵
// pigeonbox/p2p#50,internal/interop 消费):入参为对端线上版本帧字节
// (可取自旧版 tag 的真实帧),把线上信令信道换成内存回放,返回本端出帧。
// 与 sendChannel/receiveFrom 走同一 negotiateVersion 实现,语义零分叉;
// 仅供矩阵测试,生产路径不调用。
func NegotiateWithPeerFrame(peerFrame []byte) (ownFrame []byte, err error) {
	ch := &memExch{peer: peerFrame}
	err = negotiateVersion(ch)
	return ch.sent, err
}

// memExch 内存回放信道(NegotiateWithPeerFrame 的最小 versionExchanger 实现):
// send 捕获本端出帧,recv 回放对端帧。
type memExch struct {
	peer []byte
	sent []byte
}

func (m *memExch) send(p []byte) error   { m.sent = p; return nil }
func (m *memExch) recv() ([]byte, error) { return m.peer, nil }
