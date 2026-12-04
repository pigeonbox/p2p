package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/oekit/core/version"

	"github.com/pigeonbox/p2p/internal/client"
)

// doctorCmd 直传环境自检:密钥/注册中心/反射器/中继逐项只读探测
// (client.Diagnose——与真实传输路径共用地址推导,探的就是传的时候会用的)。
//
// 退出码:0 = 无阻断(warn 不改退出码,降级仍可传);1 = 存在 fail;
// 2 = 旗标/日志级别错误(与其它子命令同码)。
// --json 输出 {"ok":bool,"checks":[…]} 供程序调用方(server supervisor 等)解析。
func doctorCmd(args []string) {
	fs := newFlagSet("p2pc doctor")
	opt := commonFlags(fs)
	jsonOut := fs.Bool("json", false, "JSON 输出(机器可读)")
	timeout := fs.Duration("timeout", 3*time.Second, "单项网络探测超时")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	// 日志走 stderr、自检结果走 stdout,两流不混(脚本可直接吃 stdout);
	// --log-level 非法时 setupLogger exit 2,与其它子命令一致。
	setupLogger(logLevel, false, "")

	checks := client.Diagnose(*opt, *timeout)
	fails := 0
	for _, c := range checks {
		if c.Status == client.CheckFail {
			fails++
		}
	}

	if *jsonOut {
		out := struct {
			OK     bool           `json:"ok"`
			Checks []client.Check `json:"checks"`
		}{OK: fails == 0, Checks: checks}
		b, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			fail(err)
		}
		fmt.Println(string(b))
	} else {
		fmt.Printf("p2pc doctor — 直传环境自检 (%s)\n", version.Version)
		warns := 0
		for _, c := range checks {
			mark := "✓"
			switch c.Status {
			case client.CheckWarn:
				mark, warns = "⚠", warns+1
			case client.CheckFail:
				mark = "✗"
			}
			fmt.Printf("%s %-9s %s\n", mark, c.Name, c.Detail)
		}
		fmt.Printf("%d 项通过, %d 警告, %d 阻断\n", len(checks)-warns-fails, warns, fails)
		if fails > 0 {
			fmt.Println("存在阻断项——直传当前不可用,按上方指引排查(详见 docs/TROUBLESHOOTING.md)")
		}
	}
	if fails > 0 {
		os.Exit(1)
	}
}
