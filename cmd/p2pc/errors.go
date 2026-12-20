package main

// 错误分类与可操作提示（人类可读 stderr 提示 + --json error 事件的 code/hint）。
// 只做稳定字符串分类，不改变底层错误语义/文案；未知错误统一 command_failed。

import (
	"context"
	"errors"
	"strings"
)

type errorClass struct {
	Code string
	Hint string
}

// errorCodes 稳定错误码清单（capabilities --json 与 docs/AI-USAGE.md 同源）。
var errorCodes = []string{
	"version_mismatch",
	"device_revoked",
	"peer_not_trusted",
	"pair_code_invalid",
	"peer_not_found",
	"proxy_invalid",
	"text_message_invalid",
	"device_store_error",
	"no_files",
	"timeout",
	"command_failed",
}

func classifyError(err error) errorClass {
	if err == nil {
		return errorClass{}
	}
	msg := err.Error()
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(msg, "传输协议版本不兼容"):
		return errorClass{
			Code: "version_mismatch",
			Hint: "确认两端均升级到同一版本（p2pc version --json 可查）；wire 协议严格等值，双端须同版",
		}
	case strings.Contains(msg, "设备已撤销"):
		return errorClass{
			Code: "device_revoked",
			Hint: "执行 p2pc devices remove <设备> 后由双方重新配对（双方都加 --trust）",
		}
	case strings.Contains(msg, "对端设备未信任") || strings.Contains(msg, "缺少可信链路密钥") || strings.Contains(msg, "未找到设备"):
		return errorClass{
			Code: "peer_not_trusted",
			Hint: "双方先完成一次配对并加 --trust 写入设备表；用 p2pc devices list --json 核对已信任设备与链路密钥",
		}
	case strings.Contains(msg, "设备表"):
		return errorClass{
			Code: "device_store_error",
			Hint: "运行 p2pc devices list --json 检查设备表；损坏/高版本文件需备份后修复或移走",
		}
	case strings.Contains(msg, "文本消息"):
		return errorClass{
			Code: "text_message_invalid",
			Hint: "文本须为 ≤64KiB 合法 UTF-8，kind 为 text|clipboard；大内容请改用文件发送",
		}
	case strings.Contains(msg, "配对码") && (strings.Contains(msg, "不存在") || strings.Contains(msg, "失效")):
		return errorClass{
			Code: "pair_code_invalid",
			Hint: "让对方重新亮码（配对码 5 分钟有效且一次性；被拒/过期/已使用都会失效）",
		}
	case strings.Contains(msg, "全部注册中心") || strings.Contains(msg, "无该口令") || strings.Contains(msg, "解析:"):
		return errorClass{
			Code: "peer_not_found",
			Hint: "核对口令与注册中心地址（p2pc doctor --json）；发送方须先启动并完成公告",
		}
	case strings.Contains(msg, "PB_P2P_PROXY") || (strings.Contains(msg, "代理") && (strings.Contains(msg, "非法") || strings.Contains(msg, "不支持"))):
		return errorClass{
			Code: "proxy_invalid",
			Hint: "检查 PB_P2P_PROXY 语法（socks5://host:port 或 http://host:port）；留空即直连",
		}
	case strings.Contains(msg, "没有可发送的文件"):
		return errorClass{
			Code: "no_files",
			Hint: "检查发送路径与 --exclude/--exclude-file 过滤规则",
		}
	case errors.Is(err, context.DeadlineExceeded) || strings.Contains(lower, "timeout") || strings.Contains(msg, "超时"):
		return errorClass{
			Code: "timeout",
			Hint: "运行 p2pc doctor --json 排查网络/注册中心；可加 --no-punch 强制走中继",
		}
	default:
		return errorClass{Code: "command_failed"}
	}
}
