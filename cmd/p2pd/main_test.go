package main

import (
	"context"
	"log/slog"
	"testing"
)

// newLogger 级别映射:logx.Parse 的四个合法值必须落到对应 slog 级别;
// 非法值走防御回退 info(config.validate 已在启动期拦截,此处仅兜底)。
func TestNewLoggerLevels(t *testing.T) {
	cases := []struct {
		in        string
		wantDebug bool // debug 级是否放行
		wantInfo  bool // info 级是否放行
	}{
		{"debug", true, true},
		{"info", false, true},
		{"warn", false, false},
		{"error", false, false},
		{"verbose", false, true}, // 防御回退 info(validate 已拦,此处兜底)
		{"", false, true},        // 空串 logx 按缺省 info
	}
	ctx := context.Background()
	for _, c := range cases {
		h := newLogger(c.in).Handler()
		if got := h.Enabled(ctx, slog.LevelDebug); got != c.wantDebug {
			t.Errorf("newLogger(%q).Enabled(Debug) = %v, want %v", c.in, got, c.wantDebug)
		}
		if got := h.Enabled(ctx, slog.LevelInfo); got != c.wantInfo {
			t.Errorf("newLogger(%q).Enabled(Info) = %v, want %v", c.in, got, c.wantInfo)
		}
	}
}
