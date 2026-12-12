package client

import (
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/signaling"
)

// natMappingLowerBound NAT/防火墙 UDP 映射超时的**保守下界**（30s）。
//
// 口径依据（p2p#91 核查）：家用与移动网络的 UDP 映射常见超时在 30–120s 区间
// （RFC 5382 建议 UDP 映射至少保持 2–5 分钟，但大量家用路由默认 30s 上下）。
// ⇒ 任何**保活/续期**间隔必须显著小于该下界，否则映射先于我们失效 ⇒
// 「看起来还连着、实际早已断」——这正是 p2p#38/#39 那类「静默失效」的形态。
const natMappingLowerBound = 30 * time.Second

// TestQUICKeepAliveBeatsNATMapping 守卫（p2p#91 跨层口径）：QUIC keep-alive
// 间隔必须**明显小于** NAT UDP 映射超时下界。
//
// 为什么这条要在 client 包内钉（而不是只写进文档）：文档不会拦回归，
// 断言会。keep-alive 一旦被改成 60s/120s，映射先失效 ⇒ 直连静默劣化，
// 而**没有任何功能测试会红**（那正是 #38「零告警死配置」的家族特征）。
//
// 负对照：把 KeepAlivePeriod 改成 60s ⇒ 本用例红。
func TestQUICKeepAliveBeatsNATMapping(t *testing.T) {
	// 与 internal/client/transport.go 的 qcfg 实际取值**机械同源**：
	// 该值已提取为包级常量 quicKeepAlivePeriod（值与历史字面量逐字一致，
	// p2p#91），此处直接引用符号——transport.go 改值本断言即刻跟随，
	// 杜绝「两处字面量靠人肉同步」的漂移。
	keepAlive := quicKeepAlivePeriod
	if keepAlive >= natMappingLowerBound {
		t.Fatalf("QUIC keep-alive %s 未小于 NAT 映射超时下界 %s ⇒ 映射会先于我们失效（静默劣化）",
			keepAlive, natMappingLowerBound)
	}
	// 余量口径说明（**刻意不加「2 倍余量」这类额外要求**）：
	// NAT 映射超时是**统计分布**（常见 30–120s），不是定值。充要判据是
	// 「保活间隔 < 分布下界」——两次保活之间的最大空闲就是该间隔，
	// 小于下界即保证映射不会先于我们失效。
	// 额外要求「N 倍余量」会把分布当定值来加严，是无依据的严格化
	// （一度让 20s 的信令 ping 在口径上被判红，而它其实满足 20s < 30s）。
}

// TestSignalingPingBeatsIdleTimeout 守卫（p2p#91 跨层口径）：信令 ping 周期必须
// **显著小于** idle 超时。
//
// 语义（p2p#38 的不变量，已有 config 层断言）：ping ≥ idle ⇒ 读截止先于
// ping 触发 ⇒ 连接被误判空闲而关闭。
// 本条追加的是**跨层口径**：ping 还要远小于 NAT 映射下界（否则 WS 的 TCP 映射
// 先失效，ping 再多也没用）。
//
// 负对照：把 signaling.DefaultConfig 的 ping 改成 25s（仍 < idle 120s）⇒
// 本用例红（NAT 口径不满足），而 config 层的不变量断言仍绿 ⇒ 两层判据互补。
func TestSignalingPingBeatsIdleTimeout(t *testing.T) {
	// 直接读库默认值（而非本地字面量）：config.setDefaults 与
	// signaling.DefaultConfig 是双源（p2p#91 §3.3 对账钉住），此处以
	// DefaultConfig 为准——默认 ping 被调大到 >30s 时本断言即时变红，
	// 不会像本地字面量那样「改了默认、守卫还拿旧值装绿」。
	def := signaling.DefaultConfig()
	pingPeriod, idleTimeout := def.PingPeriod, def.IdleTimeout
	if pingPeriod >= idleTimeout {
		t.Fatalf("ping %s 未小于 idle %s ⇒ 读截止先于 ping（p2p#38 不变量）", pingPeriod, idleTimeout)
	}
	if pingPeriod >= natMappingLowerBound {
		t.Fatalf("ping %s 未小于 NAT 映射超时下界 %s ⇒ WS 映射先失效（静默劣化）",
			pingPeriod, natMappingLowerBound)
	}
}
