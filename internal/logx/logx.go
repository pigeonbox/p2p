// Package logx 日志级别文案的单一真相源:三端(p2pd 配置 log.level、p2pc 与
// p2pc-web 的 --log-level 旗标)共用同一套解析与缺省,避免各处口径漂移。
//
// 只依赖标准库——p2pc 链入 internal/config 会连带 viper(+~900KB,见
// directpolicy 包注释),故级别解析独立成包。
package logx

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// Default 缺省日志级别(README 缺省值表的真相源;改动须三端同步)。
const Default = "info"

// Parse 解析级别文案:debug|info|warn|error,大小写不敏感、去空白;
// 空串按 Default(info)。非法值返回可读错误(点名允许值)——调用方据此
// 启动拒绝或旗标 exit 2,不静默回退(静默回退曾让排障者以为级别没生效)。
func Parse(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("日志级别非法: %q(允许 debug|info|warn|error)", s)
}

// FromEnv 读 PB_P2P_LOG_LEVEL 作为旗标缺省;未设/空白回 Default。
// 与 p2pd 的 viper env 口径(PB_P2P_ 前缀 + log.level)逐字对齐 ⇒
// 一个环境变量管三端。
func FromEnv() string {
	if v := strings.TrimSpace(os.Getenv("PB_P2P_LOG_LEVEL")); v != "" {
		return v
	}
	return Default
}
