package client

import (
	"testing"

	"github.com/pigeonbox/p2p/internal/config"
)

// F1/F3 缺省值判据（2026-12-13 拍板，p2p#91 §4 处置）：把审计报告里的两条
// 口径从「只报告」升为断言——缺省值被调回去即红。
//
// 与既有守卫的分工：
//   - keepalive_alignment_test.go（config/relay 包）钉「双源同值」（改一处
//     不改另一处即红）；
//   - 本文件钉「值本身须满足的跨包关系」（两源一起改错也红）。
//
// 负对照：relay.idleTimeout 回退 2min ⇒ TestRelayIdleCoversCtrlWaitBudget 红；
// signaling.unpaired_ttl 回退 5min ⇒ TestUnpairedTTLCoversChannelJoinWait 红。

// TestRelayIdleCoversCtrlWaitBudget F1：中继管道空闲上限必须**严格大于**
// 控制面帧等待预算。
//
// 链路：manifest → 接收端逐文件人工授权（双方无字节）→ MsgAccept，
// 发送端按 ctrlWaitBudget 等满 180s。直连路径 QUIC keepalive 撑着；
// 中继路径若 idle ≤ 180s，管道先被空闲关断 ⇒ 同一用户两条路径的授权
// 窗口不同（2026-12-13 实录：缺省 2min 只有一半）。
func TestRelayIdleCoversCtrlWaitBudget(t *testing.T) {
	c, err := config.Load("")
	if err != nil {
		t.Fatalf("加载出厂默认配置失败: %v", err)
	}
	if c.Relay.IdleTimeout <= ctrlWaitBudget {
		t.Fatalf("relay.idle_timeout(%s) 必须 > ctrlWaitBudget(%s)：中继路径人工授权窗口会被空闲关断先截断（F1 拍板 2026-12-13，缺省 4min 不得回退）",
			c.Relay.IdleTimeout, ctrlWaitBudget)
	}
}

// TestUnpairedTTLCoversChannelJoinWait F3：服务端未配对会话 janitor 回收
// TTL 必须**不早于**客户端信道等待时长，且公告寿命不早于二者。
//
// 三常量此前是 15min(announceTTL)/10min(channelJoinWait)/5min(unpaired_ttl)
// ——实际生效=min=5min，客户端按 10min 等待的信道在第 5 分钟被服务端杀掉，
// channelJoinWait 是死配置（p2p#38 家族）。2026-12-13 拍板 unpaired_ttl
// 抬到 10min ⇒ 生效窗口=10min，层级 15≥10=10 恢复自洽。
func TestUnpairedTTLCoversChannelJoinWait(t *testing.T) {
	c, err := config.Load("")
	if err != nil {
		t.Fatalf("加载出厂默认配置失败: %v", err)
	}
	if c.Signaling.UnpairedTTL < channelJoinWait {
		t.Fatalf("signaling.unpaired_ttl(%s) 必须 ≥ channelJoinWait(%s)：janitor 会先于客户端等待杀掉未配对信道，信道等待成死配置（F3 拍板 2026-12-13）",
			c.Signaling.UnpairedTTL, channelJoinWait)
	}
	if announceTTL < c.Signaling.UnpairedTTL {
		t.Fatalf("announceTTL(%s) 必须 ≥ signaling.unpaired_ttl(%s)：公告寿命短于服务端会话寿命 ⇒ 会话还在、节点已不在目录（F3 层级口径）",
			announceTTL, c.Signaling.UnpairedTTL)
	}
}
