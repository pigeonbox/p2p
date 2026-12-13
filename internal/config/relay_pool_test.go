package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRelayPoolLoadsFromYAML relay.pool 经 Load 到达结构体（死配置防线的
// 单键版；全键面由 TestLoadReadsEveryKnownKey 哨兵覆盖）。
func TestRelayPoolLoadsFromYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pool.yaml")
	yaml := "relay:\n  pool: [\"r1.example:12347\", \" r2.example:12348 \"]\n"
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatalf("合法池应通过校验: %v", err)
	}
	if len(c.Relay.Pool) != 2 || c.Relay.Pool[0] != "r1.example:12347" || c.Relay.Pool[1] != "r2.example:12348" {
		t.Fatalf("池未归一到位: %q（空白项应被裁剪）", c.Relay.Pool)
	}
}

// TestRelayPoolRejectsMalformed 池项必须 host:port——畸形项启动即拒
// （拨号期才发现等于把配置错误推迟到故障现场）。
func TestRelayPoolRejectsMalformed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(path, []byte("relay:\n  pool: [\"r1.example\"]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "relay.pool") {
		t.Fatalf("缺端口项应被 validate 拒: %v", err)
	}
}

// TestRelayPoolDefaultEmpty 出厂默认空池（缺省单中继，行为与旧版一致）。
func TestRelayPoolDefaultEmpty(t *testing.T) {
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Relay.Pool) != 0 {
		t.Fatalf("出厂默认池应为空: %q", c.Relay.Pool)
	}
}
