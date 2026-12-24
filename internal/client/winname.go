package client

// Windows 文件名兼容性校验（学 Aellus pathx.go 的跨端一致思路并补强）：
// Windows 上冒号会写入 NTFS 备用数据流（a.txt:stream），<>"|?* 非法，
// 结尾点/空格会被系统静默截掉造成“写进去就改名”，CON/PRN/AUX/NUL/COM1-9/
// LPT1-9/CONIN$/CONOUT$ 是保留设备名（含带扩展名形式如 CON.txt）。
// 仅在目标为 Windows 时启用（POSIX 兼容名仍允许），由发送/接收/同步共用
// sanitizeRel 统一收口，避免“传得上去却读不到/写进 ADS”。

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

var windowsReservedNames = map[string]bool{
	"CON": true, "PRN": true, "AUX": true, "NUL": true,
	"COM1": true, "COM2": true, "COM3": true, "COM4": true, "COM5": true,
	"COM6": true, "COM7": true, "COM8": true, "COM9": true,
	"LPT1": true, "LPT2": true, "LPT3": true, "LPT4": true, "LPT5": true,
	"LPT6": true, "LPT7": true, "LPT8": true, "LPT9": true,
	"CONIN$": true, "CONOUT$": true,
	// Windows 文档列出的上标数字变体
	"COM¹": true, "COM²": true, "COM³": true,
	"LPT¹": true, "LPT²": true, "LPT³": true,
}

func validateWindowsRelPath(rel string) error {
	for _, seg := range strings.Split(rel, "/") {
		if err := validateWindowsSegment(seg); err != nil {
			return err
		}
	}
	return nil
}

func validateWindowsSegment(seg string) error {
	if seg == "" || seg == "." || seg == ".." {
		return fmt.Errorf("非法路径段 %q", seg)
	}
	if utf8.RuneCountInString(seg) > 255 {
		return fmt.Errorf("文件名段超过 255 字符")
	}
	for _, r := range seg {
		if r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("文件名含控制字符")
		}
		if strings.ContainsRune(`<>:"|?*`, r) {
			return fmt.Errorf("文件名含 Windows 非法字符 %q", r)
		}
	}
	if strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, " ") {
		return fmt.Errorf("文件名不能以点或空格结尾")
	}
	base := seg
	if i := strings.IndexByte(base, '.'); i >= 0 {
		base = base[:i]
	}
	base = strings.ToUpper(strings.TrimRight(base, " "))
	if windowsReservedNames[base] {
		return fmt.Errorf("Windows 保留设备名 %q", seg)
	}
	return nil
}

// SanitizeWindowsNameForTest? 不需要导出；测试在同包。
