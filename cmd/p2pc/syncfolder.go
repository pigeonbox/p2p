package main

// syncfolder.go — 可信文件夹同步命令（p2pc sync-folder）。
//
// 复用 P1 设备表/链路密钥（Client.SyncWithPeer）与 P4 扫描索引：先扫描本地
// 根目录更新 FolderIndex，再与已信任对端跑索引交换 + 块交换。双方需同时
// 执行本命令（node_id 小者公告发起、大者解析响应）。--interval > 0 时
// 持续循环（周期调度入口），直到 SIGINT/SIGTERM；单周期失败记为可恢复
// sync_error 并等待下一周期。

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

func syncFolderUsage() {
	fmt.Print(`用法:
  p2pc sync-folder --peer <node_id|短ID|前缀> --folder-id <32位hex> --root <目录>
                   [--interval 30s] [--registry URL] [--key PATH] [--devices PATH]
                   [--relay HOST:PORT] [--no-punch] [--json] [--log-level 级别]

与已信任对端（双方先完成配对并 --trust）同步共享目录：
  1) 扫描本地根目录并更新同步索引（sync/<folder_id>.json）；
  2) 用设备表中的长期链路密钥派生 rendezvous code 完成公告/解析/PAKE；
  3) 跑索引交换 + 块交换（只拉缺失/损坏块，支持 .sync-part 续传；
     双方均支持时块帧自动 zstd 压缩，旧端自动回退原始帧）。
双方需同时运行本命令；文件夹 ID 为 32 位 hex，双方必须一致。
根目录 .p2pignore 可声明本地排除规则（gitignore-lite：每行 glob；无 / 按
basename 任意深度、含 / 或前导 / 按根相对路径、尾随 / 仅目录；# 注释；
.p2pignore 自身不同步）；被新忽略的既有共享文件下次扫描会墓碑化。
--interval 缺省 0 = 一次性；>0 时每周期（扫描→同步）循环执行，直到
SIGINT/SIGTERM 优雅停止（单周期失败输出 sync_error 并等待下一周期）。

--json 输出 NDJSON：sync_scan → peer → done（一次性；或每周期重复；
可恢复错误为 sync_error；循环停止为 sync_stopped），done.kind="sync-folder"。
`)
}

// runSyncFolderLoop 以固定间隔循环执行同步周期，直到 ctx 取消；单周期
// 错误经 onError 报告后继续等待下一周期（不终止循环）。返回执行周期数。
func runSyncFolderLoop(ctx context.Context, interval time.Duration, cycle func(int) error, onError func(int, error), onStop func(int)) int {
	n := 0
	for {
		n++
		if err := cycle(n); err != nil && onError != nil {
			onError(n, err)
		}
		select {
		case <-ctx.Done():
			if onStop != nil {
				onStop(n)
			}
			return n
		case <-time.After(interval):
		}
	}
}

func emitSyncCycleError(folderID string, cycle int, err error) {
	cls := classifyError(err)
	if jsonOut {
		fields := map[string]any{"cycle": cycle, "code": cls.Code, "msg": err.Error()}
		if folderID != "" {
			fields["folder_id"] = folderID
		}
		if cls.Hint != "" {
			fields["hint"] = cls.Hint
		}
		emitEvent("sync_error", fields)
		return
	}
	prefix := ""
	if folderID != "" {
		prefix = "[" + folderID[:8] + "] "
	}
	fmt.Fprintf(os.Stderr, "✗ %s[周期 %d] 同步失败: %v\n", prefix, cycle, err)
	if cls.Hint != "" {
		fmt.Fprintf(os.Stderr, "  提示: %s\n", cls.Hint)
	}
}

// prepareSyncRoot 校验/创建同步根目录（拒绝符号链接/非目录），返回绝对路径。
func prepareSyncRoot(raw string) (string, error) {
	absRoot, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("根目录解析: %w", err)
	}
	if fi, lerr := os.Lstat(absRoot); lerr == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("拒绝符号链接根目录: %s", absRoot)
		}
		if !fi.IsDir() {
			return "", fmt.Errorf("同步根不是目录: %s", absRoot)
		}
	} else if os.IsNotExist(lerr) {
		if mkerr := os.MkdirAll(absRoot, 0o755); mkerr != nil {
			return "", fmt.Errorf("创建同步根目录: %w", mkerr)
		}
	} else {
		return "", lerr
	}
	return absRoot, nil
}

func syncFolderCmd(args []string) {
	fs := newFlagSet("p2pc sync-folder")
	opt := commonFlags(fs)
	peerArg := fs.String("peer", "", "已信任对端 node_id / 短ID / 前缀（p2pc devices list 可查）")
	folderID := fs.String("folder-id", "", "共享文件夹 ID（32 位 hex，双方一致）")
	root := fs.String("root", "", "本地共享根目录（不存在会创建；双方各自指定）")
	interval := fs.Duration("interval", 0, "周期同步间隔（0=一次性；>0 持续循环直到 SIGINT/SIGTERM）")
	jsonFlag := fs.Bool("json", false, "NDJSON 事件流（sync_scan/peer/done/sync_error/sync_stopped/error）")
	if err := parseArgs(fs.FlagSet, args); err != nil {
		os.Exit(2)
	}
	jsonOut = *jsonFlag
	defer func() { jsonOut = false }()
	if *peerArg == "" || *folderID == "" || *root == "" {
		fmt.Fprintln(os.Stderr, "✗ sync-folder 需要 --peer、--folder-id、--root")
		syncFolderUsage()
		os.Exit(2)
	}
	if *interval < 0 {
		fmt.Fprintln(os.Stderr, "✗ --interval 不能为负")
		os.Exit(2)
	}
	setupLogger(logLevel, false, "")
	attachPeerEvents(opt)

	devicesPath := effectiveDevicesPath(opt)
	st, err := client.OpenDeviceStore(devicesPath)
	if err != nil {
		failJSON(fmt.Errorf("设备表校验失败: %w", err))
	}
	rec, err := findDevice(st, *peerArg)
	if err != nil {
		failJSON(fmt.Errorf("对端设备未信任: %w", err))
	}
	if rec.State == client.DeviceStateRevoked {
		failJSON(fmt.Errorf("%w: %s（%s…）", client.ErrDeviceRevoked, client.ShortNodeID(rec.NodeID), rec.NodeID[:12]))
	}
	if rec.State != client.DeviceStateTrusted || rec.LinkKey == "" {
		failJSON(fmt.Errorf("对端设备未信任: %s（%s…）需双方先完成配对并 --trust", client.ShortNodeID(rec.NodeID), rec.NodeID[:12]))
	}

	absRoot, err := prepareSyncRoot(*root)
	if err != nil {
		failJSON(err)
	}

	c, err := client.New(*opt)
	if err != nil {
		failJSON(err)
	}
	prefix, err := client.DevicePrefixFromNodeID(c.NodeID())
	if err != nil {
		failJSON(err)
	}
	idx, err := client.OpenFolderIndex(devicesPath, *folderID)
	if err != nil {
		failJSON(err)
	}
	fid := idx.FolderID()
	peerShort := client.ShortNodeID(rec.NodeID)

	runCycle := func(cycle int) error {
		label := ""
		if *interval > 0 {
			label = fmt.Sprintf("[周期 %d] ", cycle)
		}
		scanned, serr := client.ScanFolder(absRoot, client.SyncScanOptions{DevicePrefix: prefix})
		if serr != nil {
			return fmt.Errorf("扫描失败: %w", serr)
		}
		scanRes, uerr := idx.UpdateFromScan(prefix, scanned)
		if uerr != nil {
			return fmt.Errorf("更新同步索引: %w", uerr)
		}
		if jsonOut {
			emitEvent("sync_scan", map[string]any{
				"cycle": cycle, "folder_id": fid, "root": absRoot,
				"added": scanRes.Added, "updated": scanRes.Updated,
				"deleted": scanRes.Deleted, "unchanged": scanRes.Unchanged,
			})
		} else {
			fmt.Printf("%s扫描完成: 新增 %d · 更新 %d · 删除 %d · 未变 %d\n", label,
				scanRes.Added, scanRes.Updated, scanRes.Deleted, scanRes.Unchanged)
		}

		res, syllerr := c.SyncWithPeer(rec.NodeID, fid, idx, absRoot)
		if syllerr != nil {
			return fmt.Errorf("同步失败: %w", syllerr)
		}
		var stats client.SyncFolderTransferStats
		if res != nil && len(res.Folders) > 0 {
			stats = res.Folders[0]
		}
		if jsonOut {
			emitEvent("done", map[string]any{
				"kind": "sync-folder", "cycle": cycle, "folder_id": fid, "root": absRoot,
				"peer_node_id": rec.NodeID, "peer_short_id": peerShort,
				"files_updated": stats.FilesUpdated, "files_skipped": stats.FilesSkipped,
				"blocks_requested": stats.BlocksRequested, "blocks_received": stats.BlocksReceived,
				"bytes_received": stats.BytesReceived, "wire_bytes_received": stats.WireBytesReceived,
				"blocks_served": stats.BlocksServed, "bytes_served": stats.BytesServed, "wire_bytes_served": stats.WireBytesServed,
				"conflicts": stats.Conflicts, "streams": stats.Streams,
			})
			return nil
		}
		fmt.Printf("%s✓ 同步完成: 对端 %s（%s…）· 文件夹 %s\n",
			label, peerShort, rec.NodeID[:12], fid)
		fmt.Println(formatSyncHumanStats(stats))
		return nil
	}

	if *interval == 0 {
		if err := runCycle(1); err != nil {
			failJSON(err)
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runSyncFolderLoop(ctx, *interval, runCycle,
		func(cycle int, err error) { emitSyncCycleError(fid, cycle, err) },
		func(cycles int) {
			if jsonOut {
				emitEvent("sync_stopped", map[string]any{"folder_id": fid, "cycles": cycles})
				return
			}
			fmt.Printf("同步循环已停止（完成 %d 个周期）\n", cycles)
		},
	)
}

// formatSyncHumanStats 人读同步统计行：含冲突副本数与块压缩节省字节。
func formatSyncHumanStats(stats client.SyncFolderTransferStats) string {
	line := fmt.Sprintf("  拉取: %d 文件 / %d 字节 · 提供: %d 字节",
		stats.FilesUpdated, stats.BytesReceived, stats.BytesServed)
	if stats.Conflicts > 0 {
		line += fmt.Sprintf(" · 冲突副本: %d", stats.Conflicts)
	}
	var saved int64
	if stats.WireBytesReceived > 0 && stats.WireBytesReceived < stats.BytesReceived {
		saved += stats.BytesReceived - stats.WireBytesReceived
	}
	if stats.WireBytesServed > 0 && stats.WireBytesServed < stats.BytesServed {
		saved += stats.BytesServed - stats.WireBytesServed
	}
	if saved > 0 {
		line += fmt.Sprintf(" · 块压缩节省: %d 字节", saved)
	}
	if stats.Streams > 1 {
		line += fmt.Sprintf(" · 并行段流: %d", stats.Streams)
	}
	return line
}
