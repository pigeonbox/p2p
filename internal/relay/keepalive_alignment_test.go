package relay

import (
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/config"
)

// TestConfigDefaultsMatchRelayDefaults 中继默认值对账(p2p#91):
//
// 同一组治理参数在两处各写了一遍——config.setDefaults(viper 键,p2pd 生产
// 路径)与 relay 包常量(Params 零值回退,smoke/嵌入调用路径)。两处漂移即
// 「p2pd 跑一套、库回退跑另一套」的死配置(p2p#38 同款)。
//
// Load("") 不读配置文件、只吃默认值(与 TestLoad* 系列同源),同时顺带
// 验证出厂默认能过 validate。
//
// 负对照:把 relay.go 的 idleTimeout 改成 3*time.Minute 而不动 config
// 默认 ⇒ 本用例红。
func TestConfigDefaultsMatchRelayDefaults(t *testing.T) {
	c, err := config.Load("")
	if err != nil {
		t.Fatalf("加载出厂默认配置失败: %v", err)
	}

	cases := []struct {
		name string
		cfg  time.Duration
		pkg  time.Duration
	}{
		{"idle_timeout", c.Relay.IdleTimeout, idleTimeout},
		{"max_channel_lifetime", c.Relay.MaxChannelLifetime, maxLifetime},
		{"waiting_timeout", c.Relay.WaitingTimeout, waitingTimeout},
	}
	for _, cs := range cases {
		if cs.cfg != cs.pkg {
			t.Errorf("relay.%s 双源漂移:config 默认=%s,relay 包常量=%s —— 两处必须同值(死配置防线)",
				cs.name, cs.cfg, cs.pkg)
		}
	}

	if c.Relay.MaxActiveChannels != maxActiveChannels {
		t.Errorf("relay.max_active_channels 双源漂移:config=%d,relay 包=%d",
			c.Relay.MaxActiveChannels, maxActiveChannels)
	}
	if c.Relay.MaxWaiting != maxWaiting {
		t.Errorf("relay.max_waiting 双源漂移:config=%d,relay 包=%d",
			c.Relay.MaxWaiting, maxWaiting)
	}
	if c.Relay.MaxConnsPerIP != maxConnsPerIP {
		t.Errorf("relay.max_conns_per_ip 双源漂移:config=%d,relay 包=%d",
			c.Relay.MaxConnsPerIP, maxConnsPerIP)
	}
	// 带宽:config 侧是 Mbps(0=不限),relay 侧是字节/秒(0=不限);
	// 出厂默认 10Mbps 折算后必须 ≥ minBytesPerSec 限速下限,否则被下限
	// 钳制、实际生效值 ≠ 配置值(配置意图被静默改写)。
	cfgBps := c.Relay.MbpsPerChannel * 1_000_000 / 8
	if cfgBps > 0 && cfgBps < minBytesPerSec {
		t.Errorf("relay.mbps_per_channel 出厂默认折算=%dB/s < minBytesPerSec=%dB/s:会被限速下限静默钳制",
			cfgBps, minBytesPerSec)
	}
}
