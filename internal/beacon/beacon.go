// Package beacon 本地发现（LAN beacon）——p2p#88 / Layer A1，设计稿
// docs/LAN-BEACON-DESIGN.md。
//
// registry 缺席时的同网段配对增益路径：亮码方 UDP 单向公告（对齐 Syncthing
// localdisco 单向语义），敲码方听公告→拨入亮码方的临时 TCP 信道。跨网段
// （registry 在）行为不变——本包只提供「找到对端」的备胎，配对门永远是 PAKE。
//
// 载荷安全（设计稿 §3 盲值分层，实现必须遵守）：
//   - 12 位强口令流（≈60bit）：value = Blind(code)（域分隔 SHA256，可广播）；
//   - 4 位配对码流（2^13）：value = "-"（KindPresence，**零码材料**——任何
//     确定性验证子广播即离线枚举失窃，p2p#37 教训）；
//   - 门 = 既有 PAKE + 在线配额，盲值/存在公告只是预筛。
package beacon

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
)

const (
	// Magic 协议魔串（文本行首字段，对齐 internal/reflect 的 fcb-reflect-v1 惯例）。
	Magic = "fcb-beacon-v1"
	// DefaultPort 缺省 UDP 监听/广播端口（可配 PB_P2P_BEACON_PORT）。
	DefaultPort = 41027
	// DefaultPresencePort 近场 presence（opt-in）专用 UDP 端口：与配对窗口
	// 监听端口分离，避免常驻 presence 监听占用 41027 挡住 LAN 配对兜底
	// （p2pc-web 常驻服务与传输子进程同机并行）。
	DefaultPresencePort = 41028

	// KindBlind 12 位口令流：value = Blind(code)。
	KindBlind = "blind"
	// KindPresence 无码材料公告：value 恒 "-"；既用于 4 位配对码流，
	// 也用于 opt-in 近场 presence（后者 tcp_port=0，无拨入监听）。
	KindPresence = "presence"
)

// Announce 单条公告（编码后一行，字段无空格）。
type Announce struct {
	NodeID   string // Ed25519 公钥 hex（node_id）
	Kind     string // KindBlind | KindPresence
	Value    string // 盲值 hex 或 "-"
	TCPPort  int    // 亮码方临时 TCP 信道监听端口（ephemeral）
	Nonce    string // 会话随机数（区分同网段并发配对）
	Instance string // 进程实例（对端重启诊断用，不参与匹配）
	// SrcIP 公告来源 IP（**不进载荷**——拨入地址取自 UDP 包源，载荷里
	// 不带地址：广播被伪造源时拨到假地址会失败，源真实性由 TCP+hello 验签收口）。
	SrcIP net.IP
}

// Blind 口令派生盲值：hex(SHA256(Magic || 0x00 || code))。
//
// 域分隔（Magic+0x00）保证与 registry.CodeHash（裸 SHA256(code)）**不同值**——
// 防把 channel URL 里的 code_hash 直接当盲值跨协议重放（设计稿 §3）。
// 仅对高熵口令（12 位 GenerateCode ≈60bit）安全；低熵码禁用本函数进载荷。
func Blind(code string) string {
	sum := sha256.Sum256(append(append([]byte(Magic), 0x00), code...))
	return hex.EncodeToString(sum[:])
}

// Encode 公告 → 单行字节（\n 结尾）。
func Encode(a Announce) []byte {
	return []byte(fmt.Sprintf("%s %s %s %s %d %s %s\n",
		Magic, a.NodeID, a.Kind, a.Value, a.TCPPort, a.Nonce, a.Instance))
}

// ParseLine 单行 → 公告。魔串/字段数/种类/端口严格校验（垃圾包直接拒）。
func ParseLine(line []byte) (Announce, error) {
	var a Announce
	f := strings.Fields(string(line))
	if len(f) != 7 {
		return a, fmt.Errorf("beacon: 字段数 %d ≠ 7", len(f))
	}
	if f[0] != Magic {
		return a, fmt.Errorf("beacon: 魔串不符")
	}
	a.NodeID, a.Kind, a.Value = f[1], f[2], f[3]
	if a.NodeID == "" {
		return a, fmt.Errorf("beacon: node_id 空")
	}
	if a.Kind != KindBlind && a.Kind != KindPresence {
		return a, fmt.Errorf("beacon: kind %q 非法", a.Kind)
	}
	if _, err := fmt.Sscanf(f[4], "%d", &a.TCPPort); err != nil || a.TCPPort < 0 || a.TCPPort > 65535 {
		return a, fmt.Errorf("beacon: tcp_port %q 非法", f[4])
	}
	// kind=presence 可携带 tcp_port=0（opt-in 近场 presence 无拨入监听）；
	// kind=blind 必须带真实临时监听端口（敲码方要拨入）。
	if a.Kind == KindBlind && a.TCPPort == 0 {
		return a, fmt.Errorf("beacon: tcp_port %q 非法", f[4])
	}
	a.Nonce, a.Instance = f[5], f[6]
	return a, nil
}

// NewNonce 会话随机数（8 字节 hex）。
func NewNonce() string { return randomHex(8) }

// NewInstance 进程实例 id（4 字节 hex，进程生命周期内不变由调用方持有）。
func NewInstance() string { return randomHex(4) }

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("beacon: crypto/rand 不可用: " + err.Error()) // 与 GenerateCode 同口径:熵源失效即不可用
	}
	return hex.EncodeToString(b)
}
