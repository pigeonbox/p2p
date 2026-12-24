package client

import (
	"strings"
	"testing"
)

// TestWindowsNameValidation Windows 目标平台路径消毒：拒绝 ADS 冒号/非法字符/
// 结尾点空格/保留设备名（含带扩展名）；POSIX 目标不受影响；正常名保留。
func TestWindowsNameValidation(t *testing.T) {
	reject := []string{
		"ab:c.txt", "dir/a:b", "CON", "con.txt", "dir/NUL", "LPT9.log", "COM1", strings.Repeat("长", 256),
		"COM¹", "CONIN$", "trail.", "dir /x.txt", "dir./x.txt", "dir/file.", `bad<name`, `bad"name`,
		"bad|name", "bad?name", "bad*name", "a\x01b",
	}
	for _, in := range reject {
		if _, err := sanitizeRelForGOOS(in, "windows"); err == nil {
			t.Errorf("Windows 应拒绝 %q", in)
		}
	}
	accept := []string{
		"normal.txt", "dir/file.txt", "report..v2.pdf", "clip..final.mp4",
		"中文文件.txt", "COM10.txt", "CONSOLE.txt", "a-b_c.txt",
	}
	for _, in := range accept {
		got, err := sanitizeRelForGOOS(in, "windows")
		if err != nil || got != in {
			t.Errorf("Windows 应接受 %q: got=%q err=%v", in, got, err)
		}
	}
	// POSIX 平台不启用 Windows 限制（冒号/保留名在 Linux 合法）
	for _, in := range []string{"ab:c.txt", "CON", "dir/trail."} {
		got, err := sanitizeRelForGOOS(in, "linux")
		if err != nil || got != in {
			t.Errorf("Linux 应接受 %q: got=%q err=%v", in, got, err)
		}
	}
	// 既有越界/盘符/反斜杠仍按原口径拒绝
	for _, in := range []string{"../x", "/abs", `a\b`, "C:/x", ""} {
		if _, err := sanitizeRelForGOOS(in, "windows"); err == nil {
			t.Errorf("Windows 应拒绝越界/盘符 %q", in)
		}
	}
	// 同步条目名经 sanitizeRel 同样受 Windows 规则约束（纯函数测试覆盖同逻辑）
	if err := validateWindowsRelPath("dir/ok.txt"); err != nil {
		t.Fatalf("正常路径不应报错: %v", err)
	}
	if err := validateWindowsRelPath("dir/bad:name"); err == nil || !strings.Contains(err.Error(), "非法字符") {
		t.Fatalf("冒号应报错: %v", err)
	}
	if err := validateWindowsSegment("trail "); err == nil {
		t.Fatal("段尾空格应报错")
	}
}
