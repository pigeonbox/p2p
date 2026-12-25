package main

// devices.go — P1 设备表 CLI（p2pc devices）与常驻守护（p2pc sync）及 --trust 记录。
// 对应 Layer B P1 地基切片（#93）：设备表/信任/撤销/审计/租约心跳/断网退避重连。
// 不改 v5 wire；默认行为不变（只有显式 --trust / 手动 devices revoke 才读写设备表）。

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

func effectiveDevicesPath(opt *client.Options) string {
	if opt.DevicesPath != "" {
		return opt.DevicesPath
	}
	return client.ResolveDeviceStorePath(opt.NodeKeyPath)
}

// trustPeerAfterSuccess --trust 落地：仅在会话成功且 PAKE 已核对对端身份后调用。
func trustPeerAfterSuccess(c *client.Client, opt *client.Options, enabled bool, name string) error {
	if !enabled {
		return nil
	}
	rec, err := client.TrustPeerFromSession(c, effectiveDevicesPath(opt), name)
	if err != nil {
		return fmt.Errorf("--trust: %w", err)
	}
	if jsonOut {
		emitEvent("trust", map[string]any{
			"node_id":  rec.NodeID,
			"short_id": client.ShortNodeID(rec.NodeID),
		})
	} else {
		// 走 stderr：recv --stdout 时 stdout 只承载文件字节。
		fmt.Fprintf(os.Stderr, "✓ 已信任设备 %s（%s…）\n", client.ShortNodeID(rec.NodeID), rec.NodeID[:12])
	}
	return nil
}

func allHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func findDevice(st *client.DeviceStore, arg string) (client.DeviceRecord, error) {
	raw := strings.ToLower(strings.TrimSpace(arg))
	if raw == "" {
		return client.DeviceRecord{}, fmt.Errorf("缺少 node_id 或短 ID")
	}
	// 完整 64 hex：即使未登记也允许（revoke 可给未知设备落墓碑；remove 会返回不存在）
	if allHex64(raw) {
		for _, r := range st.Snapshot() {
			if r.NodeID == raw {
				return r, nil
			}
		}
		return client.DeviceRecord{NodeID: raw}, nil
	}
	var hits []client.DeviceRecord
	for _, r := range st.Snapshot() {
		if strings.HasPrefix(r.NodeID, raw) || strings.EqualFold(client.ShortNodeID(r.NodeID), strings.TrimSpace(arg)) {
			hits = append(hits, r)
		}
	}
	switch len(hits) {
	case 0:
		return client.DeviceRecord{}, fmt.Errorf("未找到设备: %s", arg)
	case 1:
		return hits[0], nil
	default:
		return client.DeviceRecord{}, fmt.Errorf("短 ID/前缀 %s 命中 %d 台设备，请用更长前缀或完整 node_id", arg, len(hits))
	}
}

type deviceJSON struct {
	NodeID       string `json:"node_id"`
	ShortID      string `json:"short_id"`
	Name         string `json:"name,omitempty"`
	State        string `json:"state"`
	AddedAt      string `json:"added_at,omitempty"`
	TrustedAt    string `json:"trusted_at,omitempty"`
	RevokedAt    string `json:"revoked_at,omitempty"`
	RevokeReason string `json:"revoke_reason,omitempty"`
	HasLinkKey   bool   `json:"has_link_key"`
}

func toDeviceJSON(rec client.DeviceRecord) deviceJSON {
	fmtT := func(t time.Time) string {
		if t.IsZero() {
			return ""
		}
		return t.UTC().Format(time.RFC3339)
	}
	return deviceJSON{
		NodeID:       rec.NodeID,
		ShortID:      client.ShortNodeID(rec.NodeID),
		Name:         rec.Name,
		State:        rec.State,
		AddedAt:      fmtT(rec.AddedAt),
		TrustedAt:    fmtT(rec.TrustedAt),
		RevokedAt:    fmtT(rec.RevokedAt),
		RevokeReason: rec.RevokeReason,
		HasLinkKey:   rec.LinkKey != "",
	}
}

func printDevice(rec client.DeviceRecord) {
	d := toDeviceJSON(rec)
	fmt.Printf("%-9s  %-8s  %-18s  %s", d.ShortID, d.State, d.Name, d.NodeID)
	if d.RevokeReason != "" {
		fmt.Printf("  (撤销原因: %s)", d.RevokeReason)
	}
	fmt.Println()
}

func devicesUsage() {
	fmt.Print(`用法:
  p2pc devices list [--key PATH] [--devices PATH] [--json]
  p2pc devices show <node_id|短ID|前缀> [--devices PATH] [--json]
  p2pc devices revoke <node_id|短ID|前缀> [--reason 原因] [--devices PATH]
  p2pc devices remove <node_id|短ID|前缀> [--devices PATH]   （撤销墓碑的重新配对前置）
  p2pc devices audit [--limit 20] [--verify] [--devices PATH] [--json]
                   查看最近审计事件；--verify 校验审计哈希链完整性
                   （device_trusted/revoked/removed/peer_denied/daemon_*）

设备表缺省 ~/.fcb-p2p/devices.json（随 --key 目录；env PB_P2P_DEVICES_FILE 可覆盖）。
信任由 p2pc send/recv --trust 在会话成功后写入（双方都加 --trust 才能共享链路密钥）。
`)
}

func devicesCmd(args []string) {
	if len(args) < 1 {
		devicesUsage()
		os.Exit(2)
	}
	action := args[0]
	fs := newFlagSet("p2pc devices " + action)
	keyPath := client.DefaultNodeKeyPath()
	devicesPath := ""
	jsonFlag := false
	reason := ""
	limit := 20
	verify := false
	fs.StringVar(&keyPath, "key", keyPath, "节点身份密钥路径（设备表缺省跟随其目录）")
	fs.StringVar(&devicesPath, "devices", "", "设备表路径（缺省跟随 --key 目录 / env PB_P2P_DEVICES_FILE）")
	fs.BoolVar(&jsonFlag, "json", false, "JSON 输出")
	fs.StringVar(&reason, "reason", "", "撤销原因（revoke 用）")
	fs.IntVar(&limit, "limit", 20, "audit 返回最近 N 条（1..200）")
	fs.BoolVar(&verify, "verify", false, "audit 时校验审计哈希链完整性")
	if err := parseArgs(fs.FlagSet, args[1:]); err != nil {
		os.Exit(2)
	}
	jsonOut = jsonFlag
	defer func() { jsonOut = false }()
	path := devicesPath
	if path == "" {
		path = client.ResolveDeviceStorePath(keyPath)
	}
	if action == "audit" {
		lim := limit
		if lim < 1 {
			lim = 20
		}
		if lim > 200 {
			lim = 200
		}
		auditPath := client.DefaultAuditLogPath(path)
		events := client.ReadAuditTail(auditPath, lim)
		var verifyRes *client.AuditVerifyResult
		if verify {
			vr, verr := client.VerifyAuditFile(auditPath)
			if verr != nil {
				failJSON(fmt.Errorf("审计校验失败: %w", verr))
			}
			verifyRes = &vr
		}
		if jsonFlag {
			obj := map[string]any{"path": auditPath, "events": events}
			if verifyRes != nil {
				obj["verify"] = verifyRes
			}
			b, _ := json.MarshalIndent(obj, "", "  ")
			fmt.Println(string(b))
			if verifyRes != nil && !verifyRes.OK {
				os.Exit(1)
			}
			return
		}
		if len(events) == 0 {
			fmt.Println("（暂无审计事件）")
		}
		for _, ev := range events {
			short := ""
			if ev.NodeID != "" {
				short = client.ShortNodeID(ev.NodeID)
			}
			if ev.Detail != "" {
				fmt.Printf("%s  %-16s  %-11s  %s\n", ev.Time.Local().Format(time.RFC3339), ev.Event, short, ev.Detail)
			} else {
				fmt.Printf("%s  %-16s  %s\n", ev.Time.Local().Format(time.RFC3339), ev.Event, short)
			}
		}
		if verifyRes != nil {
			if verifyRes.OK {
				fmt.Printf("✓ 审计链完整（已核 %d 条，旧无哈希前缀 %d 条）\n", verifyRes.Checked, verifyRes.Legacy)
			} else if verifyRes.Status == client.AuditStatusTornTail {
				// 尾部撕裂（#170）：未提交残段，AppendAudit 续链前自动移存截断——warn 不判红。
				fmt.Printf("⚠ 审计日志尾部撕裂（可自愈）: %s（断点 %s）\n", verifyRes.Reason, verifyRes.FirstBrokenID)
			} else {
				fmt.Printf("✗ 审计链破损: %s（断点 %s）\n", verifyRes.Reason, verifyRes.FirstBrokenID)
				os.Exit(1)
			}
		}
		return
	}
	st, err := client.OpenDeviceStore(path)
	if err != nil {
		failJSON(err)
	}
	switch action {
	case "list":
		recs := st.Snapshot()
		selfID, selfOK := client.ReadLocalNodeID(keyPath)
		if jsonFlag {
			out := make([]deviceJSON, 0, len(recs))
			for _, r := range recs {
				out = append(out, toDeviceJSON(r))
			}
			body := map[string]any{"devices": out, "path": path}
			if selfOK {
				body["self_node_id"] = selfID
				body["self_short_id"] = client.ShortNodeID(selfID)
			}
			printPrettyJSON(body)
			return
		}
		if selfOK {
			fmt.Printf("本机短 ID: %s（%s）\n", client.ShortNodeID(selfID), selfID)
		}
		if len(recs) == 0 {
			fmt.Println("（设备表为空）")
			return
		}
		fmt.Printf("%-9s  %-8s  %-18s  %s\n", "SHORT_ID", "STATE", "NAME", "NODE_ID")
		for _, r := range recs {
			printDevice(r)
		}
	case "show":
		if fs.NArg() < 1 {
			devicesUsage()
			os.Exit(2)
		}
		rec, err := findDevice(st, fs.Arg(0))
		if err != nil {
			failJSON(err)
		}
		if jsonFlag {
			b, _ := json.MarshalIndent(toDeviceJSON(rec), "", "  ")
			fmt.Println(string(b))
			return
		}
		printDevice(rec)
	case "revoke":
		if fs.NArg() < 1 {
			devicesUsage()
			os.Exit(2)
		}
		rec, err := findDevice(st, fs.Arg(0))
		if err != nil {
			failJSON(err)
		}
		updated, err := st.Revoke(rec.NodeID, reason)
		if err != nil {
			failJSON(err)
		}
		_ = client.AppendAudit(client.DefaultAuditLogPath(path), client.AuditEvent{
			Event: "device_revoked", NodeID: updated.NodeID, Detail: reason,
		})
		if jsonFlag {
			b, _ := json.MarshalIndent(toDeviceJSON(updated), "", "  ")
			fmt.Println(string(b))
			return
		}
		fmt.Printf("已撤销设备 %s（%s…）\n", client.ShortNodeID(updated.NodeID), updated.NodeID[:12])
		fmt.Println("旧会话在下一次新建连接/心跳周期即被拒；重新配对前需 p2pc devices remove。")
	case "remove":
		if fs.NArg() < 1 {
			devicesUsage()
			os.Exit(2)
		}
		rec, err := findDevice(st, fs.Arg(0))
		if err != nil {
			failJSON(err)
		}
		removed, err := st.Remove(rec.NodeID)
		if err != nil {
			failJSON(err)
		}
		if !removed {
			failJSON(fmt.Errorf("设备不在表中: %s", rec.NodeID[:12]))
		}
		_ = client.AppendAudit(client.DefaultAuditLogPath(path), client.AuditEvent{
			Event: "device_removed", NodeID: rec.NodeID,
		})
		if jsonFlag {
			b, _ := json.MarshalIndent(map[string]any{
				"removed": true, "node_id": rec.NodeID, "short_id": client.ShortNodeID(rec.NodeID),
			}, "", "  ")
			fmt.Println(string(b))
			return
		}
		fmt.Printf("已移除设备记录 %s（%s…）\n", client.ShortNodeID(rec.NodeID), rec.NodeID[:12])
	default:
		fmt.Fprintf(os.Stderr, "✗ 未知 devices 子命令: %s\n", action)
		devicesUsage()
		os.Exit(2)
	}
}

// syncCmd P1 守护形态：维持注册租约 + 心跳重读设备表 + 断网指数退避重连。
func syncCmd(args []string) {
	fs := newFlagSet("p2pc sync")
	opt := commonFlags(fs)
	name := fs.String("name", "", "节点显示名（缺省 p2pc）")
	heartbeat := fs.Duration("heartbeat", 30*time.Second, "心跳/续租/设备表重读间隔")
	leaseTTL := fs.Duration("lease-ttl", time.Hour, "注册租约 TTL")
	jsonFlag := fs.Bool("json", false, "NDJSON 生命周期事件（daemon_starting/started/reconnecting/reconnected/stopped）")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	jsonOut = *jsonFlag
	defer func() { jsonOut = false }()
	setupLogger(logLevel, false, "")
	devicesPath := effectiveDevicesPath(opt)
	// 启动前显式加载一次设备表：损坏 fail-closed（不静默带着坏表上线）。
	if _, err := client.OpenDeviceStore(devicesPath); err != nil {
		fail(fmt.Errorf("设备表校验失败: %w", err))
	}
	d, err := client.NewDaemon(*opt, client.DaemonOptions{
		Name:      *name,
		Heartbeat: *heartbeat,
		LeaseTTL:  *leaseTTL,
		OnEvent: func(ev client.DaemonEvent) {
			if !*jsonFlag {
				return
			}
			fields := map[string]any{}
			if ev.NodeID != "" {
				fields["node_id"] = ev.NodeID
			}
			if ev.ShortID != "" {
				fields["short_id"] = ev.ShortID
			}
			if ev.Heartbeat != "" {
				fields["heartbeat"] = ev.Heartbeat
			}
			if ev.LeaseTTL != "" {
				fields["lease_ttl"] = ev.LeaseTTL
			}
			if ev.Backoff != "" {
				fields["backoff"] = ev.Backoff
			}
			if ev.Err != "" {
				fields["err"] = ev.Err
			}
			emitEvent(ev.Event, fields)
		},
	})
	if err != nil {
		failJSON(err)
	}
	if !*jsonFlag {
		fmt.Printf("p2pc sync 守护启动: node_id=%s short_id=%s devices=%s heartbeat=%s lease_ttl=%s\n",
			d.NodeID(), d.ShortID(), d.DevicesPath(), heartbeat.String(), leaseTTL.String())
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := d.Run(ctx); err != nil {
		failJSON(err)
	}
}
