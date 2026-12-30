// p2pc — PigeonBeam（信鸽直传）设备直传客户端。
//
//	p2pc send 文件 --registry http://r:12346   → 输出口令,等待对端取走
//	p2pc recv <口令> --registry http://r:12346 → 接收到当前目录
//
// 流程: 注册节点+公告/解析 → WS 信令配对(身份钉定) → PAKE → 加密候选交换
// → UDP 同时开洞(失败走中继) → AEAD 消息传输(断点续传+sha256 校验)。
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/pigeonbox/p2p/internal/client"
	"github.com/pigeonbox/p2p/internal/logx"
)

// flagSet 薄包装:统一错误输出行为。
type flagSet struct {
	*flag.FlagSet
}

func newFlagSet(name string) *flagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	return &flagSet{FlagSet: fs}
}

func main() {
	// --stdin 暂存目录等进程级清理在失败退出路径由 fail/failJSON 显式调用。
	defer runExitCleanup()
	// kit/async.GoSafe 的 panic 收编日志接线。运行时解析 slog.Default()——
	// p2pc 按子命令/TTY/JSON 换装 handler(uiHandler/缺省),固定捕获会接到
	// 换装前的旧 handler 上。
	async.SetPanicHandler(func(_ context.Context, r any, stack []byte) {
		slog.Error("goroutine panic recovered", "msg", r, "stack", string(stack))
	})
	if len(os.Args) < 2 {
		usage()
	}
	cmd := os.Args[1]
	switch cmd {
	case "send":
		send(os.Args[2:])
	case "recv":
		receive(os.Args[2:])
	case "directory":
		directoryCmd(os.Args[2:])
	case "mailbox":
		mailboxCmd(os.Args[2:])
	case "doctor":
		doctorCmd(os.Args[2:])
	case "devices":
		devicesCmd(os.Args[2:])
	case "sync":
		syncCmd(os.Args[2:])
	case "sync-folder":
		syncFolderCmd(os.Args[2:])
	case "sync-plan":
		syncPlanCmd(os.Args[2:])
	case "capabilities":
		capabilitiesCmd(os.Args[2:])
	case "version":
		versionCmd(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	case "-v", "--version":
		versionCmd(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "未知子命令: %s\n\n", cmd)
		usage()
	}
}

func usage() {
	fmt.Print(`p2pc — PigeonBeam（信鸽直传）设备直传客户端

用法:
  p2pc send <文件|目录>... [--registry URL] [--code 口令] [--relay HOST:PORT]
                  [--key PATH] [--no-punch] [--quiet] [--json]
                  [--invite-to NODE_ID] [--invite-note 附言] [--invite-name 显示名]
                  [--exclude 子串,...] [--exclude-file 相对路径,...]
                  [--stdin [--name 文件名]] [--text 文本 [--name 展示名]] [--trust]
                  [--pair] [--yes] [--log-level 级别]   配对码模式(亮四位定时码)
  p2pc recv <口令|配对码> [--registry URL] [--out DIR] [--yes] [--json]
                  [--relay HOST:PORT] [--key PATH] [--no-punch] [--quiet]
                  [--rename|--overwrite] [--stdout] [--trust]
                  [--pair] [--log-level 级别]           --pair 且无码=反向亮码
                  （口令传 "-" 时从 PB_P2P_CODE 环境变量读取——argv 不留码,
                    服务进程调用方(server supervisor)的硬化通道）
  p2pc devices list|show <id>|revoke <id> [--reason 原因]|remove <id>
                  [--key PATH] [--devices PATH] [--json]
                  持久设备表（P1）：信任/撤销墓碑；已撤销设备配对被拒
  p2pc devices audit [--limit 20] [--devices PATH] [--json]
                  查看最近审计事件（device_trusted/revoked/removed/peer_denied/daemon_*）
  p2pc sync [--registry URL] [--key PATH] [--name 显示名] [--json]
                  [--heartbeat 30s] [--lease-ttl 1h]    设备表常驻守护（P1）：
                  租约续租 + 心跳重读设备表 + 断网指数退避重连（--json NDJSON 生命周期）
  p2pc sync-folder --peer <id|短ID> --folder-id <32hex> --root <目录>
                  [--interval 30s] [--json] [--registry URL]
                  [--key PATH] [--devices PATH]
                  与已信任对端同步共享目录（扫描→索引交换→块交换；双方同时
                  运行；--interval >0 周期循环直到 SIGINT/SIGTERM；--json 输出
                  sync_scan/peer/done/sync_error/sync_stopped/error）
  p2pc sync-plan add --peer <id|短ID> --folder-id <32hex> --root <目录>
                  [--interval 30s] [--watch]
  p2pc sync-plan list | remove <folder_id|前缀>
  p2pc sync-plan run [--registry URL] [--key PATH] [--devices PATH] [--json]
                  持久同步计划（sync/plans.json）与多目录编排：run 运行全部
                  计划直到信号停止；同对端串行、不同对端并行；--watch 用
                  fsnotify 监听变更提前触发（周期全扫兜底）
  p2pc directory [--registry URL]                  列在线名录(JSON)
  p2pc mailbox [--registry URL] [--key PATH] [--watch] [--interval 5s]
                  [--discoverable] [--name 显示名]  弹出/轮询密封邀请(NDJSON)
  p2pc doctor [--registry URL] [--key PATH] [--relay HOST:PORT] [--json]
                  [--timeout 3s]              直传环境自检(密钥/注册中心/
                  反射器/中继;退出码 1=有阻断项)
  p2pc capabilities [--json]                  机器可读能力/协议版本/事件/错误码清单
  p2pc version [--json]                       版本与协议信息（-v/--version 同文本）

常用示例:
  发文件(自动生成口令):      p2pc send 报告.pdf --registry http://r:12346
  收文件(口令经 env 不进 argv): PB_P2P_CODE=XXXX-XXXX-XXXX p2pc recv - --yes
  发文本(<=64KiB):          p2pc send --text "会议改到 15:00" --registry http://r:12346
  机读全流程:               p2pc send 报告.pdf --json
                            p2pc recv - --json --yes
  设备/审计:                p2pc devices list --json
                            p2pc devices audit --limit 20 --json
  可信目录同步:             p2pc sync-folder --peer <短ID> --folder-id <32hex> --root DIR --json
  排障自检:                 p2pc doctor --json
  AI/脚本发现能力:          p2pc capabilities --json

说明:
  --registry   p2pd 注册中心基址(默认 http://127.0.0.1:12346)
  --log-level  日志级别 debug|info|warn|error(缺省 info;env PB_P2P_LOG_LEVEL
               可改缺省;debug 开排障细节——协商版本/注册链/中继发现等)
  PB_P2P_PROXY 受限网络代理(env,缺省直连):socks5://[user:pass@]host:port
               (裸 host:port/socks5h:// 同义) 或 http://[user:pass@]host:port;
               覆盖注册中心 HTTP/WS 信令与中继/探测 TCP,UDP 打洞与本地发现仍
               直连(打洞失败照常回落经代理的中继);非法值启动即拒
  口令格式     XXXX-XXXX-XXXX(send 自动生成;recv 原样输入,含连字符)
  配对码模式   --pair 亮 4 位数字定时码(5 分钟失效,对方输入即连,免抄 12 位
               口令);recv/send 侧 4-8 位纯数字自动按配对码认领(反向配对的
               对端),查无此码回退口令解析,--pair 强制只走配对;接受门缺省
               人工确认,--yes/--json 自动;--pair-stdin 走 stdin 单行裁决
               (y/n,EOF=拒绝;desktop/p2px 等程序调用方转发裁决)
  传输优先 UDP 打洞直连,失败自动回落中继(先通后优:中继上起传,后台打洞
  成功后文件边界自动升级直连;中继需服务端 relay.enabled=true,现默认开)
  目录会整棵递归;接收方可逐文件授权(--yes 跳过交互全部接受)
  --exclude    发送侧排除:逗号分隔子串,大小写不敏感,匹配清单相对路径
               (如 node_modules,.git) ;--exclude-file 逗号分隔相对路径精确匹配
  --stdin      send 从标准输入读内容为文件(配合 --name,缺省 stdin.bin;与位置
               路径互斥) ;recv --stdout 把收到的单文件原样写到标准输出(不落盘)
  --text       send 发送文本/剪贴板小消息(wire v6,≤64KiB UTF-8;与文件路径/
               --stdin/--pair/--invite-to 互斥;可配 --name 展示名)。接收方
               recv 缺省人工确认(y/N),--yes/--json/--stdout 自动接受;文本
               只在终端转义展示,--stdout 原样输出——绝不自动写入系统剪贴板
  --rename     recv 同名文件已存在时另存 name (1).ext(不覆盖);--overwrite 显式
               点名缺省覆盖行为(两者互斥)
  --trust      send/recv 会话成功后把对端 node_id 记入持久设备表（双方都加
               --trust 才能共享同一条 PAKE 派生的长期链路密钥）；已撤销设备
               在配对门直接拒绝（需先 p2pc devices remove 才可重新配对）
  --devices    设备表路径（缺省随 --key 目录 devices.json；env PB_P2P_DEVICES_FILE）
  --json       NDJSON 事件流(code/pair_code/pair_request/peer/progress/
               trust/text/done/error 等;error 带 code/hint),供程序调用方与
               AI agent 解析; sync --json 输出 daemon_* 生命周期事件;
               缺省纯文本。单文档 --json 命令(doctor/devices/capabilities/
               version/directory)输出一个 JSON 对象,失败时 error 事件同码
  AI / 自动化 先看 p2pc capabilities --json；完整事件/错误码/退出码/配方见
               docs/AI-USAGE.md（stdout=数据,stderr=日志;退出码 0/1/2）
  退出码       0=成功 · 1=运行时失败/doctor 阻断 · 2=参数/用法错误
  --invite-to  发送后向名录对端信箱投递密封邀请(收端 NAT 后可达;
               发邀请=自愿入名录;失败仅告警不影响发送)
  mailbox      邀请 = 口令 bearer;开箱以名录 box_pub 验真,失败即跳过;
               --discoverable 注册进名录(接收邀请的前提;core supervisor
               以 --watch --discoverable 长驻,stdout 恒 NDJSON)
`)
	os.Exit(2)
}

func commonFlags(fs *flagSet) *client.Options {
	opt := &client.Options{Registry: "http://127.0.0.1:12346"}
	fs.StringVar(&opt.Registry, "registry", opt.Registry, "p2pd 基址(裸域名触发 DNS SRV 发现)")
	fs.StringVar(&opt.RegistriesJoined, "registries", "", "额外注册中心(逗号分隔,多源 failover;亦可用 PB_P2P_REGISTRIES)")
	fs.StringVar(&opt.RelayAddr, "relay", "", "中继地址(缺省经注册中心 /health 的 relay_pool 自动发现)")
	// #167：--key 缺省空串，生效路径由 client.New 按「显式 --key > 随显式
	// --devices/env PB_P2P_DEVICES_FILE 同目录 > cache 缺省」联动推导——
	// 身份随持久状态走，容器只挂载 devices 目录不再身份轮换。
	fs.StringVar(&opt.NodeKeyPath, "key", "", "节点身份密钥路径(缺省:显式 --devices/env PB_P2P_DEVICES_FILE 时随其同目录,否则用户缓存目录)")
	fs.StringVar(&opt.DevicesPath, "devices", "", "设备表路径(显式时 node.key 亦缺省同目录;否则随 --key 目录/env PB_P2P_DEVICES_FILE)")
	fs.BoolVar(&opt.DisablePunch, "no-punch", false, "跳过打洞直接走中继")
	fs.BoolVar(&opt.DisableSyncStreams, "no-sync-streams", envNoSyncStreams(), "禁用同步块并行段流（恒单流顺序；env PB_P2P_NO_SYNC_STREAMS）")
	fs.BoolVar(&opt.NoRelay, "no-relay", false, "仅直连:跳过中继兜底,打洞失败即报错")
	fs.BoolVar(&opt.Quiet, "quiet", false, "静默模式")
	// 缺省读 PB_P2P_LOG_LEVEL(与 p2pd 的 log.level 同 env,一个变量管两端);
	// 非法值在 setupLogger 按旗标错误 exit 2,不静默回退。
	fs.StringVar(&logLevel, "log-level", logx.FromEnv(), "日志级别 debug|info|warn|error(缺省 info;env PB_P2P_LOG_LEVEL)")
	return opt
}

// logLevel --log-level 旗标值(commonFlags 注册;缺省 info/env)。
var logLevel string

// setupLogger 解析 --log-level 并安装 slog 默认 handler。
// pretty=true 且 stderr 是 TTY 时走 uiHandler(原位进度整形),否则文本 handler
// (格式与 slog 缺省一致,仅按级别过滤)。必须先于 client.New——client 构造时
// 捕获 slog.Default(),装晚了会经 log→slog 桥接双烤出怪行。
// 非法级别 exit 2(与旗标错误同码),不静默回退。
func setupLogger(level string, pretty bool, dir string) {
	lv, err := logx.Parse(level)
	if err != nil {
		fmt.Fprintln(os.Stderr, "✗", err)
		os.Exit(2)
	}
	if jsonOut {
		// --json：传输进度转 stdout progress 事件，其余日志仍走 stderr 文本面。
		base := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lv})
		slog.SetDefault(slog.New(&jsonProgressHandler{next: base}))
		return
	}
	if pretty {
		if h, _ := newUIHandler(os.Stderr, lv); h != nil {
			if dir != "" {
				h.(*uiHandler).setDirection(dir)
			}
			slog.SetDefault(slog.New(h))
			return
		}
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lv})))
}

// attachPeerEvents 把 PAKE 身份核对成功后的对端身份回报到 CLI 输出面：
// --json 发 peer 事件；人读模式走 slog（TTY 整形/文本面 stderr）。
func attachPeerEvents(opt *client.Options) {
	opt.OnPeer = func(nodeID string) {
		short := client.ShortNodeID(nodeID)
		if jsonOut {
			emitEvent("peer", map[string]any{"node_id": nodeID, "short_id": short})
			return
		}
		if !opt.Quiet {
			slog.Info("对端身份已核对", "short_id", short, "node_id", nodeID[:12])
		}
	}
}

func stdinIsTTY() bool {
	fi, err := os.Stdin.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func send(args []string) {
	fs := newFlagSet("p2pc send")
	opt := commonFlags(fs)
	var code string
	fs.StringVar(&code, "code", "", "指定口令(缺省自动生成)")
	jsonFlag := fs.Bool("json", false, "NDJSON 事件流输出(机器可读:code/pair_code/pair_request/done/error)")
	pairMode := fs.Bool("pair", false, "配对码模式:亮 4 位定时码,对方输入码即连(免抄口令)")
	yes := fs.Bool("yes", false, "自动接受敲门请求(跳过接受门问询)")
	pairStdin := fs.Bool("pair-stdin", false, "接受门改走 stdin 单行协议(y/n,EOF=拒绝;供 desktop/p2px 转发裁决,优先于 --yes/--json 自动语义)")
	inviteTo := fs.String("invite-to", "", "发送后向该名录对端投递密封邀请(node_id)")
	inviteNote := fs.String("invite-note", "", "邀请附言")
	inviteName := fs.String("invite-name", "", "邀请显示名(缺省主机名)")
	exclude := fs.String("exclude", "", "发送侧排除：逗号分隔子串（大小写不敏感，匹配相对路径）")
	excludeFile := fs.String("exclude-file", "", "发送侧精确排除：逗号分隔相对路径")
	stdinFlag := fs.Bool("stdin", false, "从标准输入读取内容作为文件发送（配合 --name；与位置路径互斥）")
	textFlag := fs.String("text", "", "发送文本/剪贴板小消息（wire v6，≤64KiB UTF-8；与文件路径/--stdin/--pair/--invite-to 互斥）")
	stdinName := fs.String("name", "", "配合 --stdin 的文件名，或配合 --text 的展示名")
	trust := fs.Bool("trust", false, "成功后把对端记入持久设备表（双方都加 --trust 才能共享长期链路密钥）")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	textSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "text" {
			textSet = true
		}
	})
	jsonOut = *jsonFlag
	opt.SendExclude = splitCSVList(*exclude)
	opt.SendExcludeFiles = splitCSVList(*excludeFile)
	if textSet {
		if strings.TrimSpace(*textFlag) == "" {
			fmt.Fprintln(os.Stderr, "✗ --text 不能为空")
			os.Exit(2)
		}
		if *stdinFlag {
			fmt.Fprintln(os.Stderr, "✗ --text 与 --stdin 互斥")
			os.Exit(2)
		}
		if *pairMode {
			fmt.Fprintln(os.Stderr, "✗ --text 暂不支持 --pair（请用普通口令会话接收文本）")
			os.Exit(2)
		}
		if strings.TrimSpace(*inviteTo) != "" {
			fmt.Fprintln(os.Stderr, "✗ --text 与 --invite-to 不兼容")
			os.Exit(2)
		}
		if fs.NArg() > 0 {
			fmt.Fprintln(os.Stderr, "✗ --text 与位置路径参数互斥")
			os.Exit(2)
		}
	}
	if !*stdinFlag && !textSet && strings.TrimSpace(*stdinName) != "" {
		fmt.Fprintln(os.Stderr, "✗ --name 仅配合 --stdin 或 --text 使用")
		os.Exit(2)
	}
	// 配对码模式与密封邀请语义互斥:邀请依附口令路径,配对模式由对方输码
	// 连接——静默忽略会让用户误以为邀请已投递(2026-10-19 易用性走查)
	if *pairMode && strings.TrimSpace(*inviteTo) != "" {
		fmt.Fprintln(os.Stderr, "✗ --pair 与 --invite-to 不兼容:配对码模式由对方输码连接,不走密封邀请;请去掉其一")
		os.Exit(2)
	}
	var paths []string
	if !textSet {
		if *stdinFlag {
			if fs.NArg() > 0 {
				fmt.Fprintln(os.Stderr, "✗ --stdin 与位置路径参数互斥")
				os.Exit(2)
			}
			path, cleanup, serr := spoolStdinReader(os.Stdin, *stdinName)
			if serr != nil {
				failJSON(serr)
			}
			exitCleanup = cleanup
			paths = []string{path}
		} else {
			if fs.NArg() < 1 {
				fmt.Fprintln(os.Stderr, "✗ 缺少文件/目录参数")
				os.Exit(2)
			}
			paths = fs.Args()
		}
		for _, p := range paths {
			if _, err := os.Stat(p); err != nil {
				fmt.Fprintf(os.Stderr, "✗ 路径不可用: %s\n", p)
				runExitCleanup()
				os.Exit(1)
			}
		}
	}

	// 终端人性化输出（TTY 限定;--json/管道不受影响,2026-10-16 易用性）。
	// 必须先于 client.New:client 构造时捕获 slog.Default(),装晚了旧默认
	// handler 经 log→slog 桥接双烤出一层「· INFO …」怪行。
	setupLogger(logLevel, !jsonOut, "send")
	attachPeerEvents(opt)
	if *pairMode && !*yes && !*pairStdin && !jsonOut && !stdinIsTTY() {
		fmt.Fprintln(os.Stderr, "提示: stdin 不是终端；配对码接受门在非交互环境会 EOF 拒绝，建议加 --yes / --pair-stdin / --json")
	}
	c, err := client.New(*opt)
	if err != nil {
		failJSON(err)
	}

	// 文本/剪贴板小消息（wire v6）：普通口令会话；对端接受后才算送达。
	if textSet {
		code = strings.ToUpper(code)
		if code == "" {
			if code, err = client.GenerateCode(); err != nil {
				failJSON(err)
			}
		}
		if jsonOut {
			emitEvent("code", map[string]any{"code": code})
		} else {
			printCode(code)
		}
		if _, err := c.SendText(*textFlag, client.TextKindText, *stdinName, code); err != nil {
			failJSON(err)
		}
		if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
			failJSON(terr)
		}
		clearUIProgress()
		if jsonOut {
			emitEvent("done", map[string]any{"kind": "text"})
		} else {
			fmt.Println("\n✓ 文本已送达（对方已接受）")
		}
		return
	}

	// 配对码模式:亮码→接受门→兑换→传输,全部在 SendPaired 内编排
	if *pairMode {
		if _, err := c.SendPaired(paths, pairCallbacks(*yes, *pairStdin)); err != nil {
			failJSON(err)
		}
		if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
			failJSON(terr)
		}
		clearUIProgress()
		if jsonOut {
			emitEvent("done", map[string]any{"kind": "send"})
		} else {
			fmt.Println("\n✓ 发送完成")
		}
		return
	}

	// 口令先亮后等:Send 内部自动口令只在其返回后才可读,等待期接收方无从得知
	code = strings.ToUpper(code)
	if code == "" {
		if code, err = client.GenerateCode(); err != nil {
			failJSON(err)
		}
	}
	// 敲码发送(反向配对的发送侧):4-8 位纯数字先按配对码认领;查无此码回退
	// 口令直传(支持自定义短口令,与 recv 侧对称)。回退时告知真实原因——
	// 被拒/过期的码只报「无该口令」是灾难级误导(2026-10-19 易用性走查)
	pairTried := false
	if client.IsPairingCode(code) {
		pairTried = true
		if _, perr := c.SendByClaim(code, paths, pairCallbacks(false, false)); perr == nil {
			if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
				failJSON(terr)
			}
			clearUIProgress()
			if jsonOut {
				emitEvent("done", map[string]any{"kind": "send"})
			} else {
				fmt.Println("\n✓ 发送完成")
			}
			return
		} else if !errors.Is(perr, client.ErrPairUnknown) {
			failJSON(perr)
		}
		fmt.Fprintln(os.Stderr, "⚠ 配对码 "+code+" 不存在或已失效(可能已被拒绝、过期或已使用)——按口令直传解析…")
	}
	if jsonOut {
		emitEvent("code", map[string]any{"code": code})
	} else {
		printCode(code)
	}
	// 密封邀请(便利非通路):公告由 Send 内部落,邀请先行投递——收端取件
	// 后自行 resolve(带重试),公告竞态由收端重试吸收。失败仅告警。
	if strings.TrimSpace(*inviteTo) != "" {
		if err := client.SendInvite(*opt, code, strings.ToLower(strings.TrimSpace(*inviteTo)), inviteDisplayName(*inviteName), *inviteNote); err != nil {
			if jsonOut {
				emitEvent("invite_error", map[string]any{"msg": err.Error()})
			} else {
				fmt.Fprintf(os.Stderr, "⚠ 邀请投递失败(不影响发送): %v\n", err)
			}
		} else if jsonOut {
			emitEvent("invite_sent", map[string]any{"to": *inviteTo})
		}
	}
	if _, err := c.Send(paths, code); err != nil {
		if pairTried {
			err = fmt.Errorf("%w(提示: 配对码 %s 已失效——对方拒绝/过期/已使用;口令解析亦未命中,请让对方重新亮码或核对口令)", err, code)
		}
		failJSON(err)
	}
	if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
		failJSON(terr)
	}
	clearUIProgress()
	if jsonOut {
		emitEvent("done", map[string]any{"kind": "send"})
	} else {
		fmt.Println("\n✓ 发送完成")
	}
}

// clearUIProgress 收掉在屏进度行（✓/✗ 终态行要干净落行;非 TTY 无进度行,空操作）。
func clearUIProgress() {
	if h, ok := slog.Default().Handler().(*uiHandler); ok {
		h.clear()
	}
}

// inviteDisplayName 邀请显示名:旗标 > 主机名 > "p2pc"。
func inviteDisplayName(flag string) string {
	if s := strings.TrimSpace(flag); s != "" {
		return s
	}
	if h, err := os.Hostname(); err == nil && strings.TrimSpace(h) != "" {
		return h
	}
	return "p2pc"
}

// printCode 口令行格式契约：server supervisor（p2px.scanLines）与 desktop
// sidecar 都按 "口令: XXXX-XXXX-XXXX" 解析 stdout——本函数是格式单源，
// 变更必须同步下游解析器并 bump 说明（main_test.go 锁定）。
//
// 提示行**不含口令**：口令是唯一 bearer 凭据，抄进命令行会留在 shell 历史
// 与进程表里（2026-10-26 审计 P1）。口令走 PB_P2P_CODE env（argv 不留码）。
func printCode(code string) {
	fmt.Printf("口令: %s\n接收方执行: p2pc recv -（口令经 PB_P2P_CODE 环境变量传入，勿写进命令行）\n等待对端接入...\n", code)
}

// ---- --json NDJSON 事件流(2026-10-14 留位增量,spec §14) ----
// stdout 单流:{"event":"code"|"done"|"error", ...};缺省纯文本不变
// (desktop sidecar 解析纯文本零影响)。--json 下强制非交互(recv 自动 --yes)。

var jsonOut bool

// emitEvent JSON 模式发一行 NDJSON 事件(非 JSON 模式静默)。
// stdout 写串行化（后台 progress 日志协程与主流程事件不交错）。
var emitMu sync.Mutex

func emitEvent(kind string, fields map[string]any) {
	if !jsonOut {
		return
	}
	m := map[string]any{"event": kind}
	for k, v := range fields {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	emitMu.Lock()
	fmt.Println(string(b))
	emitMu.Unlock()
}

// emitErrorEvent 输出带稳定 code/可选 hint 的 error 事件（含 msg 键）。
func emitErrorEvent(err error, extra map[string]any) {
	cls := classifyError(err)
	fields := map[string]any{"msg": err.Error(), "code": cls.Code}
	if cls.Hint != "" {
		fields["hint"] = cls.Hint
	}
	for k, v := range extra {
		fields[k] = v
	}
	emitEvent("error", fields)
}

// failJSON 错误路径(JSON 模式发 error 事件后按 fail 语义退出)。
func failJSON(err error) {
	if jsonOut {
		emitErrorEvent(err, nil)
		runExitCleanup()
		os.Exit(1)
	}
	fail(err)
}

// resolveRecvCode 口令来源：位置参数直传；"-" = 从 PB_P2P_CODE env 读
// （argv 不留码，同机 ps 不可见——server supervisor 硬化通道，2026-10-14）。
func resolveRecvCode(args []string) (string, error) {
	if len(args) == 0 || args[0] == "-" {
		code := strings.ToUpper(strings.TrimSpace(os.Getenv("PB_P2P_CODE")))
		if code == "" {
			return "", fmt.Errorf("口令缺失：位置参数或 PB_P2P_CODE env 二选一（recv - 走 env）")
		}
		return code, nil
	}
	return strings.ToUpper(strings.TrimSpace(args[0])), nil
}

func receive(args []string) {
	fs := newFlagSet("p2pc recv")
	opt := commonFlags(fs)
	out, _ := os.Getwd()
	fs.StringVar(&out, "out", out, "接收目录")
	yes := fs.Bool("yes", false, "全部接受(跳过逐文件交互授权)")
	jsonFlag := fs.Bool("json", false, "NDJSON 事件流输出(机器可读:done/error;强制非交互)")
	pairForce := fs.Bool("pair", false, "配对码语义:无位置参数=反向亮码等待对方推送;带 4-8 位数字=只按配对码处理(不做口令回退)")
	pairStdin := fs.Bool("pair-stdin", false, "接受门改走 stdin 单行协议(y/n,EOF=拒绝;供 desktop/p2px 转发裁决,优先于 --yes/--json 自动语义)")
	rename := fs.Bool("rename", false, "同名文件已存在时另存为 name (1).ext（不覆盖）")
	overwrite := fs.Bool("overwrite", false, "同名文件已存在时覆盖（缺省行为；与 --rename 互斥）")
	stdoutFlag := fs.Bool("stdout", false, "把收到的单个文件写到标准输出（不落接收目录；强制非交互）")
	trust := fs.Bool("trust", false, "成功后把对端记入持久设备表（双方都加 --trust 才能共享长期链路密钥）")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	if *rename && *overwrite {
		fmt.Fprintln(os.Stderr, "✗ --rename 与 --overwrite 互斥")
		os.Exit(2)
	}
	if *stdoutFlag {
		if *jsonFlag {
			fmt.Fprintln(os.Stderr, "✗ --stdout 与 --json 互斥")
			os.Exit(2)
		}
		if *pairForce && fs.NArg() == 0 {
			fmt.Fprintln(os.Stderr, "✗ --stdout 不支持反向亮码（--pair 且无码）")
			os.Exit(2)
		}
	}
	opt.RecvRename = *rename
	jsonOut = *jsonFlag
	if jsonOut || *stdoutFlag {
		*yes = true // JSON/字节流不可被交互提示污染
	}
	// 文本消息接受门（wire v6）：--yes/--json/--stdout 自动接受；否则终端
	// 人工确认（缺省 N）。只回调展示，绝不自动写入系统剪贴板。
	var gotText *client.TextMessage
	opt.AcceptText = func(m client.TextMessage) (bool, string) {
		if *yes {
			gotText = &m
			return true, ""
		}
		label := "文本"
		if m.Kind == client.TextKindClipboard {
			label = "剪贴板"
		}
		name := ""
		if m.Name != "" {
			name = "「" + client.EscapeTextForDisplay(m.Name) + "」"
		}
		fmt.Printf("\n对方发送%s消息%s（%d 字节）:\n%s\n接受? [y/N] ",
			label, name, len(m.Text), client.EscapeTextForDisplay(m.Text))
		var ans string
		_, _ = fmt.Scanln(&ans)
		ans = strings.ToLower(strings.TrimSpace(ans))
		if ans == "y" || ans == "yes" {
			gotText = &m
			return true, ""
		}
		return false, "接收方拒绝"
	}
	// --stdout：先收到临时目录，成功后原样写到 stdout（不污染当前目录）
	if *stdoutFlag {
		tmp, terr := os.MkdirTemp("", "p2pc-stdout-")
		if terr != nil {
			fail(terr)
		}
		out = tmp
		exitCleanup = func() { _ = os.RemoveAll(tmp) }
	}

	// 终端人性化输出（TTY 限定;--json/管道不受影响;先于 client.New,理由同 send）
	setupLogger(logLevel, !jsonOut, "recv")
	attachPeerEvents(opt)
	if !*yes && !*jsonFlag && !*stdoutFlag && !*pairStdin && !stdinIsTTY() {
		fmt.Fprintln(os.Stderr, "提示: stdin 不是终端；非交互环境建议加 --yes（接受全部）或 --json（事件流/自动接受），避免交互门在 EOF 上误判")
	}
	if !*yes {
		opt.ChooseFiles = chooseInteractively
	}
	c, err := client.New(*opt)
	if err != nil {
		fail(err)
	}

	// 反向配对:接收方亮码,对方敲码后推送文件过来
	if *pairForce && fs.NArg() == 0 {
		files, perr := c.ReceivePairedAsCreator(out, pairCallbacks(*yes, *pairStdin))
		if perr == nil {
			if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
				failJSON(terr)
			}
		}
		finishRecvMaybeText(files, gotText, perr, *stdoutFlag)
		return
	}

	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "✗ 缺少口令参数")
		os.Exit(2)
	}
	code, err := resolveRecvCode(fs.Args())
	if err != nil {
		fmt.Fprintf(os.Stderr, "✗ %v\n", err)
		os.Exit(2)
	}
	// 配对码:4-8 位纯数字先按配对码认领;查无此码(非 --pair 强制)回退口令解析。
	// 回退时告知真实原因——被拒/过期的码只报「无该口令」是灾难级误导
	// (2026-10-19 易用性走查实测撞到)
	pairTried := false
	if client.IsPairingCode(code) || *pairForce {
		pairTried = true
		files, perr := c.ReceivePaired(code, out, pairCallbacks(*yes, *pairStdin))
		if perr == nil {
			if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
				failJSON(terr)
			}
			finishRecvMaybeText(files, gotText, nil, *stdoutFlag)
			return
		}
		if !errors.Is(perr, client.ErrPairUnknown) || *pairForce {
			clearUIProgress()
			if *pairForce && errors.Is(perr, client.ErrPairUnknown) {
				failJSON(fmt.Errorf("配对码 %s 不存在或已失效(可能已被对方拒绝、过期或已使用)——请让对方重新亮码", code))
			}
			failJSON(perr)
		}
		fmt.Fprintln(os.Stderr, "⚠ 配对码 "+code+" 不存在或已失效(可能已被拒绝、过期或已使用)——按口令直传解析…")
	}
	files, err := c.Receive(code, out)
	if err != nil && pairTried {
		err = fmt.Errorf("%w(提示: 配对码 %s 已失效——对方拒绝/过期/已使用;口令解析亦未命中,请让对方重新亮码或核对口令。口令形态: 12 位 XXXX-XXXX-XXXX)", err, code)
	}
	if err == nil {
		if terr := trustPeerAfterSuccess(c, opt, *trust, ""); terr != nil {
			failJSON(terr)
		}
	}
	finishRecvMaybeText(files, gotText, err, *stdoutFlag)
}

// directoryCmd 在线名录:JSON 输出 discoverable 节点列表。
func directoryCmd(args []string) {
	fs := newFlagSet("p2pc directory")
	opt := commonFlags(fs)
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	// JSON 走 stdout ⇒ 日志恒落 stderr 文本面(无 TTY 整形),级别随 --log-level。
	setupLogger(logLevel, false, "")
	peers, err := client.DirectoryPeers(*opt)
	if err != nil {
		fail(err)
	}
	printPrettyJSON(map[string]any{"nodes": peers})
}

// mailboxCmd 信箱取件:弹出(或 --watch 长驻轮询)密封邀请,开箱验真后
// NDJSON 输出 {"event":"invite",...}——core supervisor 与脚本同面。
func mailboxCmd(args []string) {
	fs := newFlagSet("p2pc mailbox")
	opt := commonFlags(fs)
	watch := fs.Bool("watch", false, "长驻轮询(core supervisor 形态;退出由父进程管理)")
	interval := fs.Duration("interval", 5*time.Second, "轮询间隔(--watch)")
	discoverable := fs.Bool("discoverable", false, "注册进在线名录(接收邀请的前提)")
	name := fs.String("name", "", "名录显示名(缺省 p2pc)")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	// NDJSON 走 stdout ⇒ 日志恒落 stderr 文本面,级别随 --log-level。
	setupLogger(logLevel, false, "")
	err := client.RunMailbox(client.MailboxOptions{
		Options:      *opt,
		Watch:        *watch,
		Interval:     *interval,
		Discoverable: *discoverable,
		DisplayName:  *name,
	}, printInviteEvent)
	if err != nil {
		fail(err)
	}
}

// printInviteEvent 邀请 NDJSON 单行(stdout 契约:p2px 信箱 watcher 解析)。
func printInviteEvent(inv client.InvitePayload) {
	b, _ := json.Marshal(map[string]any{
		"event": "invite",
		"code":  inv.Code,
		"from":  inv.NodeID,
		"name":  inv.Name,
		"note":  inv.Note,
	})
	fmt.Println(string(b))
}

// chooseInteractively 逐文件授权:回车=全部;输入序号(如 1,3-4)=部分。
func chooseInteractively(mf client.Manifest) []client.ManifestEntry {
	fmt.Printf("对方要发送 %d 个文件(共 %d 字节):\n", len(mf.Files), func() int64 {
		var t int64
		for _, e := range mf.Files {
			t += e.Size
		}
		return t
	}())
	for _, e := range mf.Files {
		fmt.Printf("  [%d] %s (%d 字节)\n", e.ID+1, e.Name, e.Size)
	}
	fmt.Print("回车全部接受,或输入要接受的序号(如 1,3-4)> ")
	var line string
	_, _ = fmt.Scanln(&line)
	line = strings.TrimSpace(line)
	if line == "" {
		return mf.Files
	}
	picked := parseSelection(line, mf.Files)
	if len(picked) == 0 {
		fmt.Println("未选中任何文件,全部接受。")
		return mf.Files
	}
	return picked
}

// parseSelection 解析交互式选文件输入("1,3-4")→ 选中的清单条目。//
// 返回按 **ID 升序**（= 发送侧 manifest 序）——2026-10-26 审计 P1：
// 接收侧必须与发送方同序处理文件（发送侧恒按 manifest 序发送，接收侧按
// accepted 列表顺序取条目并回执该条目的 ID）。此前按**用户输入顺序**追加，
// 降序输入（很自然，如先选大的 "3,1"）会让首个回执带上非首个文件的 ID ⇒
// 发送侧判「fileAck id 不符」⇒ 整场传输失败（文件其实已落盘并通过校验）。
//
// 序号是 1-based 展示序号（对应清单 ID+1）；越界/非法项忽略；重复项去重。
func parseSelection(line string, files []client.ManifestEntry) []client.ManifestEntry {
	var picked []client.ManifestEntry
	seen := map[int]bool{}
	add := func(e client.ManifestEntry) {
		if seen[e.ID] {
			return
		}
		seen[e.ID] = true
		picked = append(picked, e)
	}
	for _, part := range strings.Split(line, ",") {
		part = strings.TrimSpace(part)
		if i := strings.Index(part, "-"); i > 0 {
			lo, e1 := strconv.Atoi(strings.TrimSpace(part[:i]))
			hi, e2 := strconv.Atoi(strings.TrimSpace(part[i+1:]))
			if e1 != nil || e2 != nil || lo < 1 || hi < lo || hi > len(files) {
				continue
			}
			for n := lo; n <= hi; n++ {
				add(files[n-1])
			}
			continue
		}
		if n, e := strconv.Atoi(part); e == nil && n >= 1 && n <= len(files) {
			add(files[n-1])
		}
	}
	sort.Slice(picked, func(i, j int) bool { return picked[i].ID < picked[j].ID })
	return picked
}

// pairCallbacks 配对编排回调（send 亮码/recv 敲码/recv 反向亮码三形态共用）。
// 接受门三形态：stdinGate=true 走 stdin 单行协议(y/n,EOF=拒绝——desktop/p2px
// 等程序调用方转发裁决)；否则 jsonOut 恒自动接受（语义经 pair_request 事件
// 上抛）；再否则 autoAccept 自动、无旗标走 TTY 问询。
func pairCallbacks(autoAccept, stdinGate bool) client.PairCallbacks {
	return client.PairCallbacks{
		OnCode: func(code string, ttl time.Duration) {
			if jsonOut {
				emitEvent("pair_code", map[string]any{"code": code, "ttl_seconds": int64(ttl.Seconds())})
				return
			}
			fmt.Printf("配对码: %s（%s内有效）\n请在另一台设备输入该配对码（或执行: p2pc recv %s）...\n",
				code, humanTTL(ttl), code)
		},
		OnRequest: func(req client.PairRequestView) bool {
			if jsonOut {
				// short_id（p2p#90）：新增字段 only，旧字段 from/name 原样——
				// 旧消费者解析不受影响；值与人读行/网页屏显同源（client.ShortNodeID）。
				emitEvent("pair_request", map[string]any{"from": req.NodeID, "name": req.Name, "short_id": shortNodeID(req.NodeID)})
			} else {
				fmt.Printf("设备 %s（%s…）请求连接\n", pairPeerName(req), shortNodeID(req.NodeID))
			}
			if stdinGate {
				if !jsonOut {
					fmt.Println("等待裁决（stdin 单行 y/n，EOF=拒绝）…")
				}
				return readGateDecision(os.Stdin)
			}
			if jsonOut {
				return true
			}
			if autoAccept {
				fmt.Printf("已自动接受设备 %s（%s…）的连接\n", pairPeerName(req), shortNodeID(req.NodeID))
				return true
			}
			return askApprove(req)
		},
		OnDenied: func(req client.PairRequestView) {
			if jsonOut {
				emitEvent("pair_denied", map[string]any{"from": req.NodeID})
				return
			}
			fmt.Printf("已拒绝设备 %s，配对码作废，重新生成中…\n", pairPeerName(req))
		},
		OnExpired: func() {
			if jsonOut {
				emitEvent("pair_expired", nil)
				return
			}
			fmt.Println("配对码已过期，重新生成中…")
		},
		OnPending: func() {
			if !jsonOut {
				fmt.Println("等待对方确认…")
			}
		},
	}
}

// readGateDecision stdin 单行裁决：持久行读跨多次裁决复用（拒绝→重铸→新
// 请求各读一行），y/空行=接受，其余/EOF=拒绝（fail closed）。与 p2pcweb
// 子模式 stdin 协议同语义。
func readGateDecision(r io.Reader) bool {
	if gateReader == nil {
		gateReader = bufio.NewReader(r)
	}
	line, err := gateReader.ReadString('\n')
	if err != nil && strings.TrimSpace(line) == "" {
		return false // EOF=拒绝
	}
	return gateDecision(line)
}

var gateReader *bufio.Reader

// gateDecision 单行判定（纯函数，可测）：空/y/yes=接受，其余=拒绝。
func gateDecision(line string) bool {
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "", "y", "yes":
		return true
	}
	return false
}

// askApprove 接受门问询：回车/y 接受，其余拒绝（管道 stdin 无输入=自动接受，
// 与 --yes/--json 的非交互语义一致）。
func askApprove(req client.PairRequestView) bool {
	fmt.Printf("设备 %s（%s…）请求连接，接受? [Y/n] > ", pairPeerName(req), shortNodeID(req.NodeID))
	var line string
	_, _ = fmt.Scanln(&line)
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "", "y", "yes":
		return true
	}
	return false
}

func pairPeerName(req client.PairRequestView) string {
	if name := strings.TrimSpace(req.Name); name != "" {
		return name
	}
	return "未知设备"
}

// shortNodeID 短格式委托 client.ShortNodeID（p2p#90）：算法单源在
// internal/client，CLI 屏显与 p2pc-web 事件字段逐字同串。
func shortNodeID(id string) string {
	return client.ShortNodeID(id)
}

// humanTTL 时长人话(5m0s → "5 分钟";Go duration 直出对人不友好)。
func humanTTL(d time.Duration) string {
	d = d.Round(time.Second)
	m := int(d / time.Minute)
	sec := int(d/time.Second) % 60
	switch {
	case m > 0 && sec == 0:
		return fmt.Sprintf("%d 分钟", m)
	case m > 0:
		return fmt.Sprintf("%d 分 %d 秒", m, sec)
	default:
		return fmt.Sprintf("%d 秒", sec)
	}
}

// finishRecv 接收收尾统一出口（配对/口令/反向三路径共用）。
func finishRecv(files []string, err error) {
	clearUIProgress()
	if err != nil {
		if len(files) > 0 {
			fmt.Fprintf(os.Stderr, "✗ 部分失败(已收 %d 个): %v\n", len(files), err)
		}
		if jsonOut {
			emitErrorEvent(err, map[string]any{"files": len(files)})
			os.Exit(1)
		}
		fail(err)
	}
	if jsonOut {
		abs := make([]string, 0, len(files))
		for _, f := range files {
			if a, aerr := filepath.Abs(f); aerr == nil {
				abs = append(abs, a)
			} else {
				abs = append(abs, f)
			}
		}
		emitEvent("done", map[string]any{"kind": "recv", "files": len(files), "paths": abs})
		return
	}
	fmt.Printf("\n✓ 接收完成(%d 个文件):\n", len(files))
	for _, f := range files {
		if abs, aerr := filepath.Abs(f); aerr == nil {
			fmt.Println("  " + abs)
		} else {
			fmt.Println("  " + f)
		}
	}
}

// finishRecvMaybeText 文本消息/文件接收统一收尾：收到文本时按模式展示
// （终端控制字符转义；--stdout 原样输出；--json 发 text 事件后补 done）。
func finishRecvMaybeText(files []string, text *client.TextMessage, err error, toStdout bool) {
	if err != nil || text == nil {
		finishRecvOut(files, err, toStdout)
		return
	}
	m := *text
	clearUIProgress()
	if toStdout {
		if _, werr := io.WriteString(os.Stdout, m.Text); werr != nil {
			fail(fmt.Errorf("写标准输出: %w", werr))
		}
		runExitCleanup()
		return
	}
	if jsonOut {
		emitEvent("text", map[string]any{"kind": m.Kind, "name": m.Name, "text": m.Text})
		finishRecv(nil, nil)
		return
	}
	label := "文本"
	if m.Kind == client.TextKindClipboard {
		label = "剪贴板"
	}
	if m.Name != "" {
		fmt.Printf("\n✓ 收到%s消息「%s」(%d 字节):\n%s\n", label, client.EscapeTextForDisplay(m.Name), len(m.Text), client.EscapeTextForDisplay(m.Text))
	} else {
		fmt.Printf("\n✓ 收到%s消息(%d 字节):\n%s\n", label, len(m.Text), client.EscapeTextForDisplay(m.Text))
	}
	fmt.Println("（未自动写入系统剪贴板；需要时请手动复制）")
}

// parseArgs 位置无关的 flag 解析:Go flag 包遇首个非 flag 参数即停,
// 导致 "p2pc send 文件 --code X" 里文件后的旗标全被忽略(215 实测踩坑)。
// 循环 Parse:每轮摘出一个位置参数继续解析;结束后以纯位置参数收尾,
// 已设旗标值保持不变,fs.Args() 即全部位置参数。
func parseArgs(fs *flag.FlagSet, args []string) error {
	var positional []string
	rest := args
	for {
		if err := fs.Parse(rest); err != nil {
			return err
		}
		remaining := fs.Args()
		if len(remaining) == 0 {
			break
		}
		positional = append(positional, remaining[0])
		rest = remaining[1:]
	}
	_ = fs.Parse(positional)
	return nil
}

func fail(err error) {
	runExitCleanup()
	fmt.Fprintf(os.Stderr, "✗ %v\n", err)
	if hint := classifyError(err).Hint; hint != "" {
		fmt.Fprintf(os.Stderr, "  提示: %s\n", hint)
	}
	os.Exit(1)
}

// exitCleanup 进程级一次性清理（--stdin 暂存目录 / --stdout 临时接收目录）。
// 正常返回由 main 的 defer 触发；失败路径 os.Exit 跳过 defer ⇒ fail/failJSON
// 显式调用 runExitCleanup。
var exitCleanup func()

func runExitCleanup() {
	if exitCleanup != nil {
		exitCleanup()
		exitCleanup = nil
	}
}

// splitCSVList 逗号分隔旗标 → trim 去空切片（保留原始大小写；规范化在 client 侧）。
func splitCSVList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// spoolStdinReader 把标准输入内容落到临时目录下的单层文件名文件（send --stdin）。
// 返回的 cleanup 由 runExitCleanup 统一调用；不新增协议/依赖。
func spoolStdinReader(r io.Reader, name string) (path string, cleanup func(), err error) {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "stdin.bin"
	}
	if name == "." || name == ".." || strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return "", nil, fmt.Errorf("--name 非法（仅支持单层文件名）: %q", name)
	}
	dir, err := os.MkdirTemp("", "p2pc-stdin-")
	if err != nil {
		return "", nil, err
	}
	cleanup = func() { _ = os.RemoveAll(dir) }
	path = filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		cleanup()
		return "", nil, err
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		cleanup()
		return "", nil, fmt.Errorf("读标准输入: %w", err)
	}
	if err := f.Close(); err != nil {
		cleanup()
		return "", nil, err
	}
	return path, cleanup, nil
}

// finishRecvOut --stdout 时把收到的单文件原样写到 stdout（不打印任何人读文案，
// 日志/进度仍在 stderr）；否则走 finishRecv 既有语义。
func finishRecvOut(files []string, err error, toStdout bool) {
	if !toStdout {
		finishRecv(files, err)
		return
	}
	clearUIProgress()
	if err != nil {
		fail(err)
	}
	if len(files) != 1 {
		fail(fmt.Errorf("--stdout 仅支持单文件（本次收到 %d 个）", len(files)))
	}
	f, oerr := os.Open(files[0])
	if oerr != nil {
		fail(oerr)
	}
	_, cerr := io.Copy(os.Stdout, f)
	_ = f.Close()
	runExitCleanup()
	if cerr != nil {
		fail(fmt.Errorf("写标准输出: %w", cerr))
	}
}

// envNoSyncStreams 读 PB_P2P_NO_SYNC_STREAMS（strconv.ParseBool 宽松解析，非法按 false）。
func envNoSyncStreams() bool {
	v, _ := strconv.ParseBool(strings.TrimSpace(os.Getenv("PB_P2P_NO_SYNC_STREAMS")))
	return v
}
