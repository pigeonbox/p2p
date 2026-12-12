package config

import (
	"testing"
	"time"

	"github.com/spf13/viper"

	"github.com/pigeonbox/p2p/internal/signaling"
)

// defaultsViper 造一个只带 setDefaults 的 viper(不读文件、不挂 env),
// 用于「配置默认值 ↔ 库默认值」对账——避开 PB_P2P_* 环境变量干扰。
func defaultsViper() *viper.Viper {
	v := viper.New()
	setDefaults(v)
	return v
}

// TestSignalingDefaultsMatchLibraryDefaults 信令默认值对账(p2p#91):
//
// 同一组时长在两处各写了一遍——config.setDefaults(viper 键)与
// signaling.DefaultConfig()(程序化构造路径)。两处漂移即 p2p#38 同款
// 「零告警死配置」:validate 用一套值放行、NewHub 实际跑另一套值。
// 此断言把双源钉死为单源等价。
//
// 负对照:把 config 侧 signaling.ping_period 默认改成 30s 而不动
// signaling.DefaultConfig ⇒ 本用例红。
func TestSignalingDefaultsMatchLibraryDefaults(t *testing.T) {
	v := defaultsViper()
	lib := signaling.DefaultConfig()

	cases := []struct {
		name string
		cfg  time.Duration
		lib  time.Duration
		key  string
	}{
		{"session_ttl", v.GetDuration("signaling.session_ttl"), lib.SessionTTL, "signaling.session_ttl"},
		{"idle_timeout", v.GetDuration("signaling.idle_timeout"), lib.IdleTimeout, "signaling.idle_timeout"},
		{"hello_timeout", v.GetDuration("signaling.hello_timeout"), lib.HelloTimeout, "signaling.hello_timeout"},
		{"ping_period", v.GetDuration("signaling.ping_period"), lib.PingPeriod, "signaling.ping_period"},
		{"write_wait", v.GetDuration("signaling.write_wait"), lib.WriteWait, "signaling.write_wait"},
		{"unpaired_ttl", v.GetDuration("signaling.unpaired_ttl"), lib.UnpairedTTL, "signaling.unpaired_ttl"},
	}
	for _, c := range cases {
		if c.cfg != c.lib {
			t.Errorf("%s 双源漂移:config 默认=%s,signaling.DefaultConfig=%s —— 两处必须同值(p2p#38 死配置防线)",
				c.key, c.cfg, c.lib)
		}
	}

	// 结构体整数字段同理(config.go 与 DefaultConfig 各写一遍)。
	if v.GetInt("signaling.max_frame_bytes") != lib.MaxFrameBytes {
		t.Errorf("signaling.max_frame_bytes 双源漂移:config=%d,lib=%d",
			v.GetInt("signaling.max_frame_bytes"), lib.MaxFrameBytes)
	}
	if v.GetInt("signaling.max_sessions_per_node") != lib.MaxSessionsPerNode {
		t.Errorf("signaling.max_sessions_per_node 双源漂移:config=%d,lib=%d",
			v.GetInt("signaling.max_sessions_per_node"), lib.MaxSessionsPerNode)
	}
	if v.GetInt("signaling.max_total_sessions") != lib.MaxTotalSessions {
		t.Errorf("signaling.max_total_sessions 双源漂移:config=%d,lib=%d",
			v.GetInt("signaling.max_total_sessions"), lib.MaxTotalSessions)
	}
	if v.GetInt("signaling.max_unpaired_per_ip") != lib.MaxUnpairedPerIP {
		t.Errorf("signaling.max_unpaired_per_ip 双源漂移:config=%d,lib=%d",
			v.GetInt("signaling.max_unpaired_per_ip"), lib.MaxUnpairedPerIP)
	}
}

// TestSignalingDefaultPingBelowIdle 默认值自身的形态断言(p2p#91):validate
// 拒绝的是「被改成违例的配置」,这里钉住「出厂默认值本身就合法」——防止有人
// 只改 setDefaults 不跑 validate 的路径(测试/嵌入构造)拿到违例默认。
func TestSignalingDefaultPingBelowIdle(t *testing.T) {
	v := defaultsViper()
	ping := v.GetDuration("signaling.ping_period")
	idle := v.GetDuration("signaling.idle_timeout")
	if ping <= 0 || ping >= idle {
		t.Fatalf("出厂默认违例:ping_period=%s 须 ∈ (0, idle_timeout=%s)", ping, idle)
	}
}
