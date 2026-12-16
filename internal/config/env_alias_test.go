package config

import "testing"

// TestRelayMBPSEnvAlias relay.mbps_per_channel 的规范 env
// PB_P2P_RELAY_MBPS_PER_CHANNEL 与历史文档名 PB_P2P_RELAY_MBPS 均生效；
// 两者同时设置时规范名优先（R6 实测发现：旧名此前静默不生效）。
func TestRelayMBPSEnvAlias(t *testing.T) {
	t.Run("规范名生效", func(t *testing.T) {
		t.Setenv("PB_P2P_RELAY_MBPS_PER_CHANNEL", "7")
		c, err := Load("")
		if err != nil {
			t.Fatal(err)
		}
		if c.Relay.MbpsPerChannel != 7 {
			t.Fatalf("MbpsPerChannel=%d, want 7", c.Relay.MbpsPerChannel)
		}
	})
	t.Run("历史别名生效", func(t *testing.T) {
		t.Setenv("PB_P2P_RELAY_MBPS", "9")
		c, err := Load("")
		if err != nil {
			t.Fatal(err)
		}
		if c.Relay.MbpsPerChannel != 9 {
			t.Fatalf("MbpsPerChannel=%d, want 9", c.Relay.MbpsPerChannel)
		}
	})
	t.Run("规范名优先于别名", func(t *testing.T) {
		t.Setenv("PB_P2P_RELAY_MBPS_PER_CHANNEL", "5")
		t.Setenv("PB_P2P_RELAY_MBPS", "9")
		c, err := Load("")
		if err != nil {
			t.Fatal(err)
		}
		if c.Relay.MbpsPerChannel != 5 {
			t.Fatalf("MbpsPerChannel=%d, want 5", c.Relay.MbpsPerChannel)
		}
	})
	t.Run("0=不限速", func(t *testing.T) {
		t.Setenv("PB_P2P_RELAY_MBPS_PER_CHANNEL", "0")
		c, err := Load("")
		if err != nil {
			t.Fatal(err)
		}
		if c.Relay.MbpsPerChannel != 0 {
			t.Fatalf("MbpsPerChannel=%d, want 0", c.Relay.MbpsPerChannel)
		}
	})
}
