package config

import "testing"

// TestRelayMBPSEnv relay.mbps_per_channel 只认规范 env 名 PB_P2P_RELAY_MBPS_PER_CHANNEL。
func TestRelayMBPSEnv(t *testing.T) {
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
