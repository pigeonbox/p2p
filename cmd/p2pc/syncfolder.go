package main

// syncfolder.go — 一次性可信文件夹同步命令（p2pc sync-folder）。
//
// 复用 P1 设备表/链路密钥（Client.SyncWithPeer）与 P4 扫描索引：先扫描本地
// 根目录更新 FolderIndex，再与已信任对端跑索引交换 + 块交换。双方需同时
// 执行本命令（node_id 小者公告发起、大者解析响应）。

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/pigeonbox/p2p/internal/client"
)

func syncFolderUsage() {
	fmt.Print(`用法:
  p2pc sync-folder --peer <node_id|短ID|前缀> --folder-id <32位hex> --root <目录>
                   [--registry URL] [--key PATH] [--devices PATH] [--relay HOST:PORT]
                   [--no-punch] [--json] [--log-level 级别]

与已信任对端（双方先完成配对并 --trust）一次性同步共享目录：
  1) 扫描本地根目录并更新同步索引（sync/<folder_id>.json）；
  2) 用设备表中的长期链路密钥派生 rendezvous code 完成公告/解析/PAKE；
  3) 跑索引交换 + 块交换（只拉缺失/损坏块，支持 .sync-part 续传）。
双方需同时运行本命令；文件夹 ID 为 32 位 hex，双方必须一致。

--json 输出 NDJSON：sync_scan → peer → done（或 error），done.kind="sync-folder"。
`)
}

func syncFolderCmd(args []string) {
	fs := newFlagSet("p2pc sync-folder")
	opt := commonFlags(fs)
	peerArg := fs.String("peer", "", "已信任对端 node_id / 短ID / 前缀（p2pc devices list 可查）")
	folderID := fs.String("folder-id", "", "共享文件夹 ID（32 位 hex，双方一致）")
	root := fs.String("root", "", "本地共享根目录（不存在会创建；双方各自指定）")
	jsonFlag := fs.Bool("json", false, "NDJSON 事件流（sync_scan/peer/done/error）")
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

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		failJSON(fmt.Errorf("根目录解析: %w", err))
	}
	if fi, lerr := os.Lstat(absRoot); lerr == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			failJSON(fmt.Errorf("拒绝符号链接根目录: %s", absRoot))
		}
		if !fi.IsDir() {
			failJSON(fmt.Errorf("同步根不是目录: %s", absRoot))
		}
	} else if os.IsNotExist(lerr) {
		if mkerr := os.MkdirAll(absRoot, 0o755); mkerr != nil {
			failJSON(fmt.Errorf("创建同步根目录: %w", mkerr))
		}
	} else {
		failJSON(lerr)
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

	scanned, err := client.ScanFolder(absRoot, client.SyncScanOptions{DevicePrefix: prefix})
	if err != nil {
		failJSON(fmt.Errorf("扫描失败: %w", err))
	}
	scanRes, err := idx.UpdateFromScan(prefix, scanned)
	if err != nil {
		failJSON(fmt.Errorf("更新同步索引: %w", err))
	}
	if jsonOut {
		emitEvent("sync_scan", map[string]any{
			"folder_id": fid, "root": absRoot,
			"added": scanRes.Added, "updated": scanRes.Updated,
			"deleted": scanRes.Deleted, "unchanged": scanRes.Unchanged,
		})
	} else {
		fmt.Printf("扫描完成: 新增 %d · 更新 %d · 删除 %d · 未变 %d\n",
			scanRes.Added, scanRes.Updated, scanRes.Deleted, scanRes.Unchanged)
	}

	res, err := c.SyncWithPeer(rec.NodeID, fid, idx, absRoot)
	if err != nil {
		failJSON(fmt.Errorf("同步失败: %w", err))
	}
	var stats client.SyncFolderTransferStats
	if res != nil && len(res.Folders) > 0 {
		stats = res.Folders[0]
	}
	peerShort := client.ShortNodeID(rec.NodeID)
	if jsonOut {
		emitEvent("done", map[string]any{
			"kind": "sync-folder", "folder_id": fid, "root": absRoot,
			"peer_node_id": rec.NodeID, "peer_short_id": peerShort,
			"files_updated": stats.FilesUpdated, "files_skipped": stats.FilesSkipped,
			"blocks_requested": stats.BlocksRequested, "blocks_received": stats.BlocksReceived,
			"bytes_received": stats.BytesReceived,
			"blocks_served":  stats.BlocksServed, "bytes_served": stats.BytesServed,
		})
		return
	}
	fmt.Printf("✓ 同步完成: 对端 %s（%s…）· 文件夹 %s\n", peerShort, rec.NodeID[:12], fid)
	fmt.Printf("  拉取: %d 文件 / %d 字节 · 提供: %d 字节\n",
		stats.FilesUpdated, stats.BytesReceived, stats.BytesServed)
}
