package main

// 机器可读入口：capabilities / version（供 AI agent 与脚本发现能力、协议版本、
// 事件/错误码/退出码/环境变量契约；稳定 schema 版本化，纯静态无网络无副作用）。

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/oekit/core/version"
	"github.com/pigeonbox/p2p/internal/client"
)

type versionInfo struct {
	Name                   string `json:"name"`
	Version                string `json:"version"`
	Commit                 string `json:"commit"`
	Built                  string `json:"built"`
	WireVersion            int    `json:"wire_version"`
	SyncSubprotocolVersion int    `json:"sync_subprotocol_version"`
}

func currentVersionInfo() versionInfo {
	return versionInfo{
		Name:                   "p2pc",
		Version:                version.Version,
		Commit:                 version.BuildCommit,
		Built:                  version.BuildTime,
		WireVersion:            client.WireProtocolVersion(),
		SyncSubprotocolVersion: client.SyncSubprotocolVersion,
	}
}

type capabilityCommand struct {
	Name            string `json:"name"`
	Summary         string `json:"summary"`
	MachineReadable string `json:"machine_readable,omitempty"` // ndjson | json | ""
	Usage           string `json:"usage"`
}

type capabilityEnv struct {
	Name    string `json:"name"`
	Summary string `json:"summary"`
}

type capabilitiesInfo struct {
	Schema          string              `json:"schema"`
	SchemaVersion   int                 `json:"schema_version"`
	Name            string              `json:"name"`
	Version         versionInfo         `json:"version"`
	WireVersion     int                 `json:"wire_version"`
	SyncSV          int                 `json:"sync_subprotocol_version"`
	Commands        []capabilityCommand `json:"commands"`
	JSONEvents      []string            `json:"json_events"`
	JSONEventSchema int                 `json:"json_event_schema"`
	ErrorEvent      struct {
		Fields []string `json:"fields"`
		Codes  []string `json:"codes"`
	} `json:"error_event"`
	ExitCodes     map[string]string `json:"exit_codes"`
	Env           []capabilityEnv   `json:"env"`
	SecurityNotes []string          `json:"security_notes"`
	Docs          []string          `json:"docs"`
}

func currentCapabilities() capabilitiesInfo {
	vi := currentVersionInfo()
	doc := capabilitiesInfo{
		Schema:        "p2pc.capabilities/v1",
		SchemaVersion: 1,
		Name:          "p2pc",
		Version:       vi,
		WireVersion:   vi.WireVersion,
		SyncSV:        vi.SyncSubprotocolVersion,
		Commands: []capabilityCommand{
			{Name: "send", Summary: "发送文件/目录/stdin/文本消息；--json 输出 NDJSON 事件", MachineReadable: "ndjson", Usage: "p2pc send <文件|目录>... [--trust] [--pair] [--stdin] [--text 文本] [--json]"},
			{Name: "recv", Summary: "接收文件/文本消息；缺省交互接受门，--yes/--json/--stdout 非交互", MachineReadable: "ndjson", Usage: "p2pc recv <口令|配对码|-> [--out DIR] [--yes] [--json] [--stdout] [--trust]"},
			{Name: "devices", Summary: "持久设备表：list/show/revoke/remove/audit", MachineReadable: "json", Usage: "p2pc devices list|show|revoke|remove|audit [--verify] [...] [--json]"},
			{Name: "sync", Summary: "常驻守护：租约续租 + 心跳重读设备表 + 断网指数退避重连（--json 输出 daemon_* 生命周期事件）", MachineReadable: "ndjson", Usage: "p2pc sync [--registry URL] [--heartbeat 30s] [--lease-ttl 1h] [--json]"},
			{Name: "sync-folder", Summary: "与已信任对端同步共享目录（扫描索引 + 索引交换 + 块交换；块帧双方声明后 zstd 压缩；根目录 .p2pignore 本地排除；--interval >0 周期循环直到信号停止；--json 输出 sync_scan/peer/done/sync_error/sync_stopped 事件）", MachineReadable: "ndjson", Usage: "p2pc sync-folder --peer <id|短ID> --folder-id <32hex> --root <目录> [--interval 30s] [--json]"},
			{Name: "sync-plan", Summary: "持久同步计划与多目录编排：add/list/remove/run；list 显示对端信任态与只读索引摘要；run 每计划周期循环、同对端串行、不同对端并行，--watch 监听本地变更提前触发（含移入目录/错误兜底）", MachineReadable: "ndjson", Usage: "p2pc sync-plan add|list|remove|run [...] [--json]"},
			{Name: "doctor", Summary: "只读环境自检（key/identity/registry/reflector/relay/crossnet + 本地 devices/audit/sync 状态校验；identity=持久同步状态而密钥在易失 cache 位时 warn）", MachineReadable: "json", Usage: "p2pc doctor [--registry URL] [--json]"},
			{Name: "directory", Summary: "列出在线名录节点（输出 JSON）", MachineReadable: "json", Usage: "p2pc directory [--registry URL]"},
			{Name: "mailbox", Summary: "弹出/轮询密封邀请（输出 NDJSON）", MachineReadable: "ndjson", Usage: "p2pc mailbox [--registry URL] [--watch] [--discoverable] [--name 显示名]"},
			{Name: "capabilities", Summary: "本机能力/协议/事件/错误码/退出码机器可读说明", MachineReadable: "json", Usage: "p2pc capabilities [--json]"},
			{Name: "version", Summary: "版本与协议信息", MachineReadable: "json", Usage: "p2pc version [--json]"},
		},
		JSONEvents: []string{
			"code", "pair_code", "pair_request", "pair_denied", "pair_expired", "peer",
			"progress", "trust", "text", "invite", "invite_sent", "invite_error",
			"daemon_starting", "daemon_started", "daemon_reconnecting", "daemon_reconnected", "daemon_stopped",
			"sync_scan", "sync_error", "sync_stopped", "done", "error",
		},
		JSONEventSchema: 1,
		ExitCodes: map[string]string{
			"0": "成功（doctor 无 fail 项同码）",
			"1": "运行时失败/阻断（doctor 存在 fail 项同码）",
			"2": "参数/用法错误",
		},
		Env: []capabilityEnv{
			{Name: "PB_P2P_CODE", Summary: "口令经 env 传入（配 p2pc recv -）；argv 不留码，同机 ps 不可见"},
			{Name: "PB_P2P_REGISTRIES", Summary: "附加注册中心列表（逗号分隔，多源 failover）"},
			{Name: "PB_P2P_PROXY", Summary: "SOCKS5/HTTP 代理（socks5://[u:p@]host:port 或 http://[u:p@]host:port）"},
			{Name: "PB_P2P_DEVICES_FILE", Summary: "持久设备表路径（缺省随 node.key 目录 devices.json；显式时 node.key 亦缺省同目录——身份随状态走）"},
			{Name: "PB_P2P_LOG_LEVEL", Summary: "日志级别 debug|info|warn|error（缺省 info）"},
			{Name: "PB_P2P_BEACON_ENABLED", Summary: "本地发现开关（0/false/off 关闭；缺省启用）"},
			{Name: "PB_P2P_BEACON_PORT", Summary: "本地发现 UDP 端口（缺省 41027）"},
			{Name: "PB_P2P_RELAY_MBPS_PER_CHANNEL", Summary: "p2pd 单中继信道带宽上限（Mbps，0=不限）"},
		},
		SecurityNotes: []string{
			"口令是 bearer 凭据：优先用 PB_P2P_CODE env + p2pc recv -；勿把口令写入 argv/日志",
			"文本消息接受门缺省拒绝/人工确认；绝不自动写入系统剪贴板",
			"信任需双方显式 --trust 后才共享 PAKE 派生长期链路密钥；撤销墓碑不可自动复活",
			"wire 严格等值协商：双端须同版本，异版在协商层给可读错误",
			"默认仅回环/本机工具不自动接受连接；presence 默认关",
		},
		Docs: []string{"README.md", "docs/AI-USAGE.md", "docs/TROUBLESHOOTING.md"},
	}
	doc.ErrorEvent.Fields = []string{"event", "code", "msg", "hint"}
	doc.ErrorEvent.Codes = append([]string(nil), errorCodes...)
	return doc
}

// printPrettyJSON 输出人读 JSON（不转义 < > &，便于文档/脚本阅读）。
func printPrettyJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		fail(err)
	}
}

func versionCmd(args []string) {
	fs := newFlagSet("p2pc version")
	jsonFlag := fs.Bool("json", false, "JSON 输出")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	if *jsonFlag {
		printPrettyJSON(currentVersionInfo())
		return
	}
	fmt.Printf("p2pc %s (commit %s, built %s)\n", version.Version, version.BuildCommit, version.BuildTime)
}

func capabilitiesCmd(args []string) {
	fs := newFlagSet("p2pc capabilities")
	jsonFlag := fs.Bool("json", false, "JSON 输出（机器可读契约）")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	doc := currentCapabilities()
	if *jsonFlag {
		printPrettyJSON(doc)
		return
	}
	v := doc.Version
	fmt.Printf("p2pc %s (commit %s, built %s)\n", v.Version, v.Commit, v.Built)
	fmt.Printf("wire v%d · sync subprotocol sv%d · JSON event schema v%d\n\n", doc.WireVersion, doc.SyncSV, doc.JSONEventSchema)
	fmt.Println("命令:")
	for _, c := range doc.Commands {
		mr := ""
		if c.MachineReadable != "" {
			mr = " [" + c.MachineReadable + "]"
		}
		fmt.Printf("  %-13s %s%s\n", c.Name, c.Summary, mr)
	}
	fmt.Println("\n机器可读入口: p2pc capabilities --json · p2pc version --json · p2pc doctor --json")
	fmt.Println("AI / 自动化使用指南: docs/AI-USAGE.md（stdout=数据，stderr=日志；退出码 0/1/2）")
}
