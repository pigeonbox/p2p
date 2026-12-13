package server

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/pigeonbox/p2p/internal/config"
)

// TestHealthRelayPoolDefaultSingle /health 的 relay_pool 缺省形态（p2p#89）：
// 无 relay.pool 配置 ⇒ [请求 Host:relay_port] **单元素**——与客户端旧推导
// （registry host + relay_port）逐字一致，单元素即旧行为。
func TestHealthRelayPoolDefaultSingle(t *testing.T) {
	base, _ := newTestServer(t, func(c *config.Config) { c.Relay.Port = 56787 })
	resp, err := http.Get(base.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		RelayPort int      `json:"relay_port"`
		RelayPool []string `json:"relay_pool"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out.RelayPort != 56787 {
		t.Fatalf("relay_port = %d, want 56787", out.RelayPort)
	}
	if len(out.RelayPool) != 1 {
		t.Fatalf("缺省 relay_pool 应单元素: %v", out.RelayPool)
	}
	// host 取自请求 Host（= 客户端视角的 registry host），端口换 relay_port
	host := resp.Request.URL.Hostname()
	want := host + ":56787"
	if out.RelayPool[0] != want {
		t.Fatalf("缺省池元素 = %q, want %q（registry host + relay_port）", out.RelayPool[0], want)
	}
}

// TestHealthRelayPoolConfigured 配置了 relay.pool ⇒ 原样自报（配置序=优先级）。
func TestHealthRelayPoolConfigured(t *testing.T) {
	base, _ := newTestServer(t, func(c *config.Config) {
		c.Relay.Port = 56787
		c.Relay.Pool = []string{"r1.example:12347", "r2.example:12348"}
	})
	resp, err := http.Get(base.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		RelayPool []string `json:"relay_pool"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out.RelayPool) != 2 || out.RelayPool[0] != "r1.example:12347" || out.RelayPool[1] != "r2.example:12348" {
		t.Fatalf("配置池应原样自报: %v", out.RelayPool)
	}
}
