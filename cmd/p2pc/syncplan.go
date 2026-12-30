package main

// syncplan.go — 持久同步计划与多目录编排（p2pc sync-plan）。
//
// 计划持久化在 sync/plans.json（client.SyncPlanStore），记录 folder_id /
// peer_node_id / root / interval / watch。`run` 为每条计划启动独立周期循环
// （同对端多目录按 peer 串行，避免共用 rendezvous code 冲突；不同对端并行）；
// watch=true 时用 fsnotify 递归监听本地目录（防抖）提前触发周期，周期全扫
// 仍保留兜底。

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/pigeonbox/p2p/internal/client"
)

type syncPlanJSON struct {
	FolderID    string                        `json:"folder_id"`
	PeerNodeID  string                        `json:"peer_node_id"`
	PeerShortID string                        `json:"peer_short_id"`
	PeerName    string                        `json:"peer_name,omitempty"`
	PeerState   string                        `json:"peer_state,omitempty"` // trusted | revoked | missing
	Root        string                        `json:"root"`
	Interval    string                        `json:"interval"`
	Watch       bool                          `json:"watch"`
	Index       client.SyncFolderIndexSummary `json:"index"`
}

func toSyncPlanJSON(p client.SyncPlan, dst *client.DeviceStore, devicesPath string) syncPlanJSON {
	v := syncPlanJSON{
		FolderID: p.FolderID, PeerNodeID: p.PeerNodeID,
		PeerShortID: client.ShortNodeID(p.PeerNodeID),
		Root:        p.Root, Interval: p.Interval, Watch: p.Watch,
		Index: client.SummarizeSyncFolderIndex(devicesPath, p.FolderID),
	}
	if dst != nil {
		v.PeerState = "missing"
		if rec, ok := dst.Get(p.PeerNodeID); ok {
			v.PeerName = rec.Name
			v.PeerState = rec.State
			if rec.State == client.DeviceStateTrusted && rec.LinkKey == "" {
				v.PeerState = "missing"
			}
		}
	}
	return v
}

func peerStateLabel(state string) string {
	switch state {
	case client.DeviceStateTrusted:
		return "trusted"
	case client.DeviceStateRevoked:
		return "revoked"
	default:
		return state
	}
}

func syncPlanUsage() {
	fmt.Print(`用法:
  p2pc sync-plan add --peer <id|短ID|前缀> --folder-id <32位hex> --root <目录>
                     [--interval 30s] [--watch] [--devices PATH] [--key PATH] [--json]
  p2pc sync-plan list [--devices PATH] [--key PATH] [--json]   (含对端状态/索引摘要)
  p2pc sync-plan remove <folder_id|前缀> [--devices PATH] [--key PATH] [--json]
  p2pc sync-plan run [--registry URL] [--key PATH] [--devices PATH] [--relay HOST:PORT]
                     [--no-punch] [--json] [--log-level 级别]

持久同步计划（sync/plans.json，0600 原子写，损坏 fail-closed）：
  - add    新增一条计划（folder_id 唯一；对端须已 trusted 且具备链路密钥；
           root 不存在自动创建；interval 缺省 30s 且必须 >0）；
  - list   列出计划（含对端短 ID）；
  - remove 按 folder_id 或唯一前缀移除；
  - run    运行全部计划直到 SIGINT/SIGTERM：每计划独立周期循环（同对端多目录
           串行、不同对端并行）；单周期失败输出 sync_error 不终止；--watch
           计划额外用 fsnotify 监听本地文件变更并尽快触发（防抖，周期全扫兜底）；
           扫描遵循根目录 .p2pignore 本地排除规则（见 sync-folder 用法）；
           优雅停止每个计划输出 sync_stopped（退出码 0）。
--json：add/list/remove 输出单个 JSON 对象；run 输出 NDJSON 事件流
（sync_scan/peer/done/sync_error/sync_stopped/error）。
`)
}

// runSyncPlans 并发运行多计划周期循环：每计划按自身 interval 循环；同一
// 计划 ctx 取消即优雅停止；单周期错误经 onError 上报后继续等待下一周期。
// triggers 按 folder_id 提供可选变更触发通道（nil=仅周期）。
func runSyncPlans(ctx context.Context, plans []client.SyncPlan, cycle func(client.SyncPlan, int) error, triggers map[string]<-chan struct{}, onError func(client.SyncPlan, int, error), onStop func(client.SyncPlan, int)) {
	var wg sync.WaitGroup
	for _, p := range plans {
		p := p
		interval, err := p.IntervalDuration()
		if err != nil {
			if onError != nil {
				onError(p, 0, err)
			}
			continue
		}
		tr := triggers[p.FolderID]
		wg.Add(1)
		async.GoSafeLabeled("sync-plan-"+p.FolderID[:8], func() {
			defer wg.Done()
			n := 0
			for {
				n++
				if cerr := cycle(p, n); cerr != nil && onError != nil {
					onError(p, n, cerr)
				}
				timer := time.NewTimer(interval)
				if tr != nil {
					select {
					case <-ctx.Done():
						timer.Stop()
						if onStop != nil {
							onStop(p, n)
						}
						return
					case <-tr:
						timer.Stop()
					case <-timer.C:
					}
				} else {
					select {
					case <-ctx.Done():
						timer.Stop()
						if onStop != nil {
							onStop(p, n)
						}
						return
					case <-timer.C:
					}
				}
			}
		})
	}
	wg.Wait()
}

func syncPlanCmd(args []string) {
	if len(args) < 1 {
		syncPlanUsage()
		os.Exit(2)
	}
	action := args[0]
	fs := newFlagSet("p2pc sync-plan " + action)
	opt := commonFlags(fs)
	peerArg := fs.String("peer", "", "已信任对端 node_id / 短ID / 前缀（add 用）")
	folderID := fs.String("folder-id", "", "共享文件夹 ID（32 位 hex，add 用）")
	root := fs.String("root", "", "本地共享根目录（add 用；不存在会创建）")
	interval := fs.String("interval", "30s", "同步周期（Go duration，必须 >0；add 用）")
	watch := fs.Bool("watch", false, "监听本地文件变更尽快触发同步（fsnotify；周期全扫兜底；add 用）")
	jsonFlag := fs.Bool("json", false, "JSON 输出（add/list/remove）或 NDJSON 事件流（run）")
	if err := parseArgs(fs.FlagSet, args[1:]); err != nil {
		os.Exit(2)
	}
	jsonOut = *jsonFlag
	defer func() { jsonOut = false }()
	devicesPath := effectiveDevicesPath(opt)

	switch action {
	case "add":
		if *peerArg == "" || *folderID == "" || *root == "" {
			fmt.Fprintln(os.Stderr, "✗ sync-plan add 需要 --peer、--folder-id、--root")
			syncPlanUsage()
			os.Exit(2)
		}
		dst, err := client.OpenDeviceStore(devicesPath)
		if err != nil {
			failJSON(fmt.Errorf("设备表校验失败: %w", err))
		}
		rec, err := findDevice(dst, *peerArg)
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
		store, err := client.OpenSyncPlanStore(devicesPath)
		if err != nil {
			failJSON(fmt.Errorf("同步计划校验失败: %w", err))
		}
		added, err := store.Add(client.SyncPlan{
			FolderID: *folderID, PeerNodeID: rec.NodeID, Root: absRoot,
			Interval: *interval, Watch: *watch,
		})
		if err != nil {
			failJSON(err)
		}
		if jsonOut {
			printPrettyJSON(map[string]any{"plan": toSyncPlanJSON(added, dst, devicesPath), "path": store.Path()})
			return
		}
		fmt.Printf("已添加同步计划: folder=%s peer=%s（%s…） root=%s interval=%s watch=%v\n",
			added.FolderID, client.ShortNodeID(added.PeerNodeID), added.PeerNodeID[:12], added.Root, added.Interval, added.Watch)

	case "list":
		store, err := client.OpenSyncPlanStore(devicesPath)
		if err != nil {
			failJSON(fmt.Errorf("同步计划校验失败: %w", err))
		}
		plans := store.List()
		dst, derr := client.OpenDeviceStore(devicesPath)
		if derr != nil && jsonOut {
			failJSON(fmt.Errorf("设备表校验失败: %w", derr))
		}
		if jsonOut {
			out := make([]syncPlanJSON, 0, len(plans))
			for _, p := range plans {
				out = append(out, toSyncPlanJSON(p, dst, devicesPath))
			}
			printPrettyJSON(map[string]any{"path": store.Path(), "plans": out})
			return
		}
		if len(plans) == 0 {
			fmt.Println("（暂无同步计划）")
			return
		}
		fmt.Printf("%-34s  %-10s  %-8s  %-7s  %-9s  %s\n", "FOLDER_ID", "PEER", "INTERVAL", "WATCH", "PEER", "ROOT")
		for _, p := range plans {
			v := toSyncPlanJSON(p, dst, devicesPath)
			state := peerStateLabel(v.PeerState)
			if state == "" {
				state = "-"
			}
			fmt.Printf("%-34s  %-10s  %-8s  %-7v  %-9s  %s\n",
				p.FolderID, client.ShortNodeID(p.PeerNodeID), p.Interval, p.Watch, state, p.Root)
			if v.Index.Error != "" {
				fmt.Printf("    索引错误: %s\n", v.Index.Error)
			} else {
				modified := v.Index.Modified
				if modified == "" {
					modified = "未创建"
				}
				fmt.Printf("    索引: 条目 %d · 墓碑 %d · 冲突 %d · seq %d · 更新 %s\n",
					v.Index.Entries, v.Index.Tombstones, v.Index.Conflicts, v.Index.Seq, modified)
			}
		}

	case "remove":
		if fs.NArg() < 1 {
			syncPlanUsage()
			os.Exit(2)
		}
		store, err := client.OpenSyncPlanStore(devicesPath)
		if err != nil {
			failJSON(fmt.Errorf("同步计划校验失败: %w", err))
		}
		removed, ok, err := store.Remove(fs.Arg(0))
		if err != nil {
			failJSON(err)
		}
		if !ok {
			failJSON(fmt.Errorf("未找到同步计划: %s", fs.Arg(0)))
		}
		if jsonOut {
			printPrettyJSON(map[string]any{"removed": true, "plan": toSyncPlanJSON(removed, nil, devicesPath)})
			return
		}
		fmt.Printf("已移除同步计划: folder=%s peer=%s\n", removed.FolderID, client.ShortNodeID(removed.PeerNodeID))

	case "run":
		store, err := client.OpenSyncPlanStore(devicesPath)
		if err != nil {
			failJSON(fmt.Errorf("同步计划校验失败: %w", err))
		}
		plans := store.List()
		if len(plans) == 0 {
			failJSON(fmt.Errorf("同步计划为空——先用 p2pc sync-plan add 添加"))
		}
		dst, err := client.OpenDeviceStore(devicesPath)
		if err != nil {
			failJSON(fmt.Errorf("设备表校验失败: %w", err))
		}
		for i := range plans {
			p := &plans[i]
			rec, ok := dst.Get(p.PeerNodeID)
			if !ok {
				failJSON(fmt.Errorf("计划 %s 的对端设备未信任: %s", p.FolderID[:8], p.PeerNodeID[:12]))
			}
			if rec.State == client.DeviceStateRevoked {
				failJSON(fmt.Errorf("计划 %s 的对端已撤销: %w", p.FolderID[:8], client.ErrDeviceRevoked))
			}
			if rec.State != client.DeviceStateTrusted || rec.LinkKey == "" {
				failJSON(fmt.Errorf("计划 %s 的对端缺少可信链路密钥: %s", p.FolderID[:8], p.PeerNodeID[:12]))
			}
			absRoot, rerr := prepareSyncRoot(p.Root)
			if rerr != nil {
				failJSON(fmt.Errorf("计划 %s: %w", p.FolderID[:8], rerr))
			}
			p.Root = absRoot
			if _, ierr := p.IntervalDuration(); ierr != nil {
				failJSON(ierr)
			}
		}
		setupLogger(logLevel, false, "")
		attachPeerEvents(opt)
		c, err := client.New(*opt)
		if err != nil {
			failJSON(err)
		}
		prefix, err := client.DevicePrefixFromNodeID(c.NodeID())
		if err != nil {
			failJSON(err)
		}

		type planRuntime struct {
			plan     client.SyncPlan
			idx      *client.FolderIndex
			triggers <-chan struct{}
			lock     *sync.Mutex
		}
		var watchers []*client.FolderWatch
		defer func() {
			for _, w := range watchers {
				_ = w.Close()
			}
		}()
		var peerLocksMu sync.Mutex
		peerLocks := map[string]*sync.Mutex{}
		lockFor := func(peer string) *sync.Mutex {
			peerLocksMu.Lock()
			defer peerLocksMu.Unlock()
			l := peerLocks[peer]
			if l == nil {
				l = &sync.Mutex{}
				peerLocks[peer] = l
			}
			return l
		}
		runtimes := make(map[string]*planRuntime, len(plans))
		triggers := make(map[string]<-chan struct{}, len(plans))
		for _, p := range plans {
			idx, oerr := client.OpenFolderIndex(devicesPath, p.FolderID)
			if oerr != nil {
				failJSON(fmt.Errorf("计划 %s 打开索引: %w", p.FolderID[:8], oerr))
			}
			var tr <-chan struct{}
			if p.Watch {
				fw, werr := client.WatchFolder(p.Root, 300*time.Millisecond)
				if werr != nil {
					failJSON(fmt.Errorf("计划 %s 监听目录: %w", p.FolderID[:8], werr))
				}
				watchers = append(watchers, fw)
				tr = fw.Changes
				triggers[p.FolderID] = tr
			}
			runtimes[p.FolderID] = &planRuntime{plan: p, idx: idx, triggers: tr, lock: lockFor(p.PeerNodeID)}
		}
		runCycle := func(p client.SyncPlan, cycle int) error {
			rt := runtimes[p.FolderID]
			label := fmt.Sprintf("[%s #%d] ", p.FolderID[:8], cycle)
			peerShort := client.ShortNodeID(p.PeerNodeID)
			scanned, serr := client.ScanFolder(p.Root, client.SyncScanOptions{DevicePrefix: prefix})
			if serr != nil {
				return fmt.Errorf("扫描失败: %w", serr)
			}
			scanRes, uerr := rt.idx.UpdateFromScan(prefix, scanned)
			if uerr != nil {
				return fmt.Errorf("更新同步索引: %w", uerr)
			}
			if jsonOut {
				emitEvent("sync_scan", map[string]any{
					"cycle": cycle, "folder_id": p.FolderID, "root": p.Root,
					"peer_node_id": p.PeerNodeID, "peer_short_id": peerShort,
					"added": scanRes.Added, "updated": scanRes.Updated,
					"deleted": scanRes.Deleted, "unchanged": scanRes.Unchanged,
				})
			} else {
				fmt.Printf("%s扫描完成: 新增 %d · 更新 %d · 删除 %d · 未变 %d\n", label,
					scanRes.Added, scanRes.Updated, scanRes.Deleted, scanRes.Unchanged)
			}
			rt.lock.Lock()
			res, syllerr := c.SyncWithPeer(p.PeerNodeID, p.FolderID, rt.idx, p.Root)
			rt.lock.Unlock()
			if syllerr != nil {
				return fmt.Errorf("同步失败: %w", syllerr)
			}
			var stats client.SyncFolderTransferStats
			if res != nil && len(res.Folders) > 0 {
				stats = res.Folders[0]
			}
			if jsonOut {
				emitEvent("done", map[string]any{
					"kind": "sync-folder", "cycle": cycle, "folder_id": p.FolderID, "root": p.Root,
					"peer_node_id": p.PeerNodeID, "peer_short_id": peerShort,
					"files_updated": stats.FilesUpdated, "files_skipped": stats.FilesSkipped,
					"blocks_requested": stats.BlocksRequested, "blocks_received": stats.BlocksReceived,
					"bytes_received": stats.BytesReceived, "wire_bytes_received": stats.WireBytesReceived,
					"blocks_served": stats.BlocksServed, "bytes_served": stats.BytesServed, "wire_bytes_served": stats.WireBytesServed,
					"conflicts": stats.Conflicts, "streams": stats.Streams,
				})
				return nil
			}
			fmt.Printf("%s✓ 同步完成: 对端 %s（%s…）· 文件夹 %s\n",
				label, peerShort, p.PeerNodeID[:12], p.FolderID)
			fmt.Println(formatSyncHumanStats(stats))
			return nil
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		runSyncPlans(ctx, plans, runCycle, triggers,
			func(p client.SyncPlan, cycle int, err error) { emitSyncCycleError(p.FolderID, cycle, err) },
			func(p client.SyncPlan, cycles int) {
				if jsonOut {
					emitEvent("sync_stopped", map[string]any{"folder_id": p.FolderID, "cycles": cycles})
				} else {
					fmt.Printf("[%s] 同步循环已停止（完成 %d 个周期）\n", p.FolderID[:8], cycles)
				}
			},
		)

	default:
		fmt.Fprintf(os.Stderr, "✗ 未知 sync-plan 子命令: %s\n", action)
		syncPlanUsage()
		os.Exit(2)
	}
}
