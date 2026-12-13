package client

// ShortNodeID 身份短格式：node_id 前 8 位 + mod-37 校验位（p2p#90 / Layer A4，
// 2026-12-13 D3 豁免拍板）。
//
// 用途（Syncthing Device ID 短格式同款人因环节）：配对确认时两端屏显**同一串**，
// 用户目视/口头比对即可肉眼核对「连的确实是那台设备」——补上机器交叉核对
// （resolve 源 node_id ↔ 信令 paired.peer_id，client.go）对用户不可见的缺口。
//
// 形态：body = node_id 前 8 位 hex（32bit，人眼比对够用）；校验位 = IBM 风格
// mod-37（权重循环 3,2,7,6,5,4，字符表 0-9A-Z 共36，值36 记 '-'）——抓单字符
// 抄写/转录错误。示例：`0123456789abcdef…` → `01234567W`。
//
// 硬口径：
//   - 零协议改动：纯展示层，wire 一字不动；
//   - 算法**单一实现**：p2pc CLI 直调、p2pc-web 经事件字段下发（JS 只回退不重算），
//     保证两端逐字一致；
//   - 短串只服务人眼——防换人的机器判据仍是完整 node_id 交叉核对，不因截断削弱。
func ShortNodeID(id string) string {
	if id == "" {
		return ""
	}
	body := id
	if len(body) > 8 {
		body = body[:8]
	}
	return body + mod37CheckChar(body)
}

// shortIDAlphabet 36 字符表；mod-37 余数 36 位用 '-'（共37符号）。
const shortIDAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"

// mod37CheckChar IBM 风格校验位：权重循环 [3,2,7,6,5,4]，和 mod 37。
// 权重让相邻换位/单字符替换几乎必然改变余数（裸和不行——换位和不变）。
func mod37CheckChar(s string) string {
	weights := [...]int{3, 2, 7, 6, 5, 4}
	sum := 0
	for i := 0; i < len(s); i++ {
		sum += weights[i%len(weights)] * shortIDCharVal(s[i])
	}
	if r := sum % 37; r < len(shortIDAlphabet) {
		return string(shortIDAlphabet[r])
	}
	return "-"
}

// shortIDCharVal 字符 → 数值。node_id 恒为 hex（0-9a-f）；其余字母按
// A-Z/a-z=10..35 扩展（短串可读性），异常字节归 0——不 panic，正常域由判据锁死。
func shortIDCharVal(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'z':
		return int(c - 'a' + 10)
	case c >= 'A' && c <= 'Z':
		return int(c - 'A' + 10)
	default:
		return 0
	}
}
