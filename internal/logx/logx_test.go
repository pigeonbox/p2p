package logx

import (
	"log/slog"
	"testing"
)

// Parse 归一与拒绝:大小写/空白容忍,非法值必须报错(不静默回退)。
func TestParse(t *testing.T) {
	cases := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"info", slog.LevelInfo, false},
		{"", slog.LevelInfo, false}, // 空串 = 缺省
		{"debug", slog.LevelDebug, false},
		{"warn", slog.LevelWarn, false},
		{"error", slog.LevelError, false},
		{"  DEBUG  ", slog.LevelDebug, false}, // 大小写 + 空白
		{"Info", slog.LevelInfo, false},
		{"verbose", 0, true},
		{"trace", 0, true},
		{"INFOG", 0, true}, // 前缀匹配不算
	}
	for _, c := range cases {
		got, err := Parse(c.in)
		if c.wantErr {
			if err == nil {
				t.Errorf("Parse(%q) 应报错却通过", c.in)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q) 报错: %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("Parse(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

// FromEnv:未设回 Default;设了取值(去空白)。
func TestFromEnv(t *testing.T) {
	t.Setenv("PB_P2P_LOG_LEVEL", "")
	if got := FromEnv(); got != Default {
		t.Fatalf("未设时应回缺省 %q,得到 %q", Default, got)
	}
	t.Setenv("PB_P2P_LOG_LEVEL", " debug ")
	if got := FromEnv(); got != "debug" {
		t.Fatalf("应取 env 去空白值,得到 %q", got)
	}
}
