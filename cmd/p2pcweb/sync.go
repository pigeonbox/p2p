package main

// P5 目录同步面板后端：复用 sync/plans.json（client.SyncPlanStore）与
// sv2 合并引擎（client.SyncFolderCycle），通过现有 SSE 事件流推送同步事件
// （sync_scan / sync_done / sync_error）。网页端可管理计划并立即触发一轮
// 同步；长期周期同步仍由 CLI `p2pc sync-plan run` / supervisor 承载。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/pigeonbox/p2p/internal/client"
)

type syncIndexView struct {
	IndexID    string `json:"index_id,omitempty"`
	Seq        uint64 `json:"seq"`
	Entries    int    `json:"entries"`
	Tombstones int    `json:"tombstones"`
	Conflicts  int    `json:"conflicts"`
	Modified   string `json:"modified,omitempty"`
	Error      string `json:"error,omitempty"`
}

type syncPlanView struct {
	FolderID    string        `json:"folder_id"`
	PeerNodeID  string        `json:"peer_node_id"`
	PeerShortID string        `json:"peer_short_id"`
	PeerName    string        `json:"peer_name,omitempty"`
	PeerState   string        `json:"peer_state,omitempty"` // trusted | revoked | missing
	Root        string        `json:"root"`
	Interval    string        `json:"interval"`
	Watch       bool          `json:"watch"`
	Index       syncIndexView `json:"index"`
}

type syncPeerView struct {
	NodeID  string `json:"node_id"`
	ShortID string `json:"short_id"`
	Name    string `json:"name,omitempty"`
}

func (s *Server) syncDevicesPath() string { return s.devicesPathResolved() }

func (s *Server) buildSyncPlanView(plan client.SyncPlan, dst *client.DeviceStore, devPath string) syncPlanView {
	v := syncPlanView{
		FolderID: plan.FolderID, PeerNodeID: plan.PeerNodeID,
		PeerShortID: client.ShortNodeID(plan.PeerNodeID),
		Root:        plan.Root, Interval: plan.Interval, Watch: plan.Watch,
		PeerState: "missing",
	}
	if rec, ok := dst.Get(plan.PeerNodeID); ok {
		v.PeerName = rec.Name
		v.PeerState = rec.State
		if rec.State == client.DeviceStateTrusted && rec.LinkKey == "" {
			v.PeerState = "missing"
		}
	}
	idx, err := client.OpenFolderIndex(devPath, plan.FolderID)
	if err != nil {
		v.Index.Error = err.Error()
		return v
	}
	entries := idx.Snapshot()
	v.Index.IndexID = idx.IndexID()
	v.Index.Seq = idx.Seq()
	v.Index.Entries = len(entries)
	for _, e := range entries {
		if e.Deleted {
			v.Index.Tombstones++
		}
		if strings.Contains(e.Name, ".sync-conflict-") {
			v.Index.Conflicts++
		}
	}
	if fi, serr := os.Stat(idx.Path()); serr == nil {
		v.Index.Modified = fi.ModTime().UTC().Format(time.RFC3339)
	}
	return v
}

func (s *Server) handleSyncList(w http.ResponseWriter, _ *http.Request) {
	devPath := s.syncDevicesPath()
	dst, err := client.OpenDeviceStore(devPath)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "设备表读取失败: "+err.Error())
		return
	}
	pst, err := client.OpenSyncPlanStore(devPath)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "同步计划读取失败: "+err.Error())
		return
	}
	plans := pst.List()
	views := make([]syncPlanView, 0, len(plans))
	for _, p := range plans {
		views = append(views, s.buildSyncPlanView(p, dst, devPath))
	}
	peers := make([]syncPeerView, 0)
	for _, rec := range dst.Snapshot() {
		if rec.State == client.DeviceStateTrusted && rec.LinkKey != "" {
			peers = append(peers, syncPeerView{
				NodeID: rec.NodeID, ShortID: client.ShortNodeID(rec.NodeID), Name: rec.Name,
			})
		}
	}
	s.syncMu.Lock()
	running := s.syncRunning
	s.syncMu.Unlock()
	daemonEnabled := false
	if s.cfg != nil {
		daemonEnabled = s.cfg.get().SyncDaemon
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"path": pst.Path(), "plans": views, "peers": peers,
		"running": running, "daemon_enabled": daemonEnabled, "daemon_running": s.syncDaemonRunning(),
		"sync_subprotocol_version": client.SyncSubprotocolVersion,
	})
}

func (s *Server) handleSyncPlanAdd(w http.ResponseWriter, r *http.Request) {
	var in struct {
		FolderID   string `json:"folder_id"`
		PeerNodeID string `json:"peer_node_id"`
		Root       string `json:"root"`
		Interval   string `json:"interval"`
		Watch      bool   `json:"watch"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	devPath := s.syncDevicesPath()
	dst, err := client.OpenDeviceStore(devPath)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "设备表读取失败: "+err.Error())
		return
	}
	peer := strings.ToLower(strings.TrimSpace(in.PeerNodeID))
	rec, ok := dst.Get(peer)
	if !ok {
		writeErr(w, http.StatusBadRequest, "对端设备未信任：请先在「我的设备」完成配对信任")
		return
	}
	if rec.State == client.DeviceStateRevoked {
		writeErr(w, http.StatusBadRequest, "对端设备已撤销（需先移除记录并重新配对信任）")
		return
	}
	if rec.State != client.DeviceStateTrusted || rec.LinkKey == "" {
		writeErr(w, http.StatusBadRequest, "对端设备缺少可信链路密钥")
		return
	}
	rawRoot := strings.TrimSpace(in.Root)
	if rawRoot == "" {
		writeErr(w, http.StatusBadRequest, "缺少本地根目录")
		return
	}
	absRoot, err := filepath.Abs(rawRoot)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "根目录解析失败: "+err.Error())
		return
	}
	fi, lerr := os.Lstat(absRoot)
	if lerr != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		writeErr(w, http.StatusBadRequest, "本地根目录须为已存在的普通目录（拒绝符号链接/文件/不存在）: "+absRoot)
		return
	}
	pst, err := client.OpenSyncPlanStore(devPath)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "同步计划读取失败: "+err.Error())
		return
	}
	added, err := pst.Add(client.SyncPlan{
		FolderID: in.FolderID, PeerNodeID: rec.NodeID, Root: absRoot,
		Interval: in.Interval, Watch: in.Watch,
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	s.reloadSyncDaemonIfEnabled()
	writeJSON(w, http.StatusOK, map[string]any{
		"plan": s.buildSyncPlanView(added, dst, devPath), "path": pst.Path(),
	})
}

func (s *Server) handleSyncPlanRemove(w http.ResponseWriter, r *http.Request) {
	var in struct {
		FolderID string `json:"folder_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil || strings.TrimSpace(in.FolderID) == "" {
		writeErr(w, http.StatusBadRequest, "请求体非法：缺少 folder_id")
		return
	}
	pst, err := client.OpenSyncPlanStore(s.syncDevicesPath())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "同步计划读取失败: "+err.Error())
		return
	}
	removed, ok, err := pst.Remove(in.FolderID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !ok {
		writeErr(w, http.StatusNotFound, "同步计划不存在")
		return
	}
	s.reloadSyncDaemonIfEnabled()
	writeJSON(w, http.StatusOK, map[string]any{"removed": true, "plan": removed})
}

func (s *Server) publishSyncEvent(ev Event) {
	if s.mgr == nil {
		return
	}
	s.mgr.broadcast(ev)
}

func (s *Server) handleSyncRun(w http.ResponseWriter, r *http.Request) {
	var in struct {
		FolderID string `json:"folder_id"`
		Registry string `json:"registry"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&in); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	devPath := s.syncDevicesPath()
	pst, err := client.OpenSyncPlanStore(devPath)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "同步计划读取失败: "+err.Error())
		return
	}
	all := pst.List()
	if len(all) == 0 {
		writeErr(w, http.StatusBadRequest, "暂无同步计划：请先添加计划（或在 CLI 用 p2pc sync-plan add）")
		return
	}
	var selected []client.SyncPlan
	if fid := strings.ToLower(strings.TrimSpace(in.FolderID)); fid != "" {
		for _, p := range all {
			if p.FolderID == fid {
				selected = append(selected, p)
				break
			}
		}
		if len(selected) == 0 {
			writeErr(w, http.StatusNotFound, "同步计划不存在: "+fid)
			return
		}
	} else {
		selected = all
	}
	dst, err := client.OpenDeviceStore(devPath)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "设备表读取失败: "+err.Error())
		return
	}
	for _, p := range selected {
		rec, ok := dst.Get(p.PeerNodeID)
		if !ok || rec.State != client.DeviceStateTrusted || rec.LinkKey == "" {
			writeErr(w, http.StatusBadRequest, "计划 "+p.FolderID[:8]+" 的对端未信任/缺少链路密钥")
			return
		}
		if fi, serr := os.Lstat(p.Root); serr != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			writeErr(w, http.StatusBadRequest, "计划 "+p.FolderID[:8]+" 的本地根目录不可用: "+p.Root)
			return
		}
	}
	reg := strings.TrimSpace(in.Registry)
	if reg == "" && s.cfg != nil {
		reg = strings.TrimSpace(s.cfg.get().Registry)
	}
	if reg == "" {
		writeErr(w, http.StatusBadRequest, "未配置直传注册中心：请先在「设备直传 → 连接设置」保存注册中心地址")
		return
	}
	s.syncMu.Lock()
	if s.syncRunning {
		s.syncMu.Unlock()
		writeErr(w, http.StatusConflict, "已有同步任务进行中，请稍候")
		return
	}
	s.syncRunning = true
	s.syncMu.Unlock()

	folders := make([]string, 0, len(selected))
	for _, p := range selected {
		folders = append(folders, p.FolderID)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"started": true, "folders": folders})

	async.GoSafeLabeled("p2pcweb-sync-run", func() {
		defer func() {
			s.syncMu.Lock()
			s.syncRunning = false
			s.syncMu.Unlock()
		}()
		for i, p := range selected {
			_ = s.syncPlanOnce(p, i+1, strings.TrimSpace(in.Registry))
		}
	})
}

// syncPlanOnce 执行单个计划的一轮同步并推送 SSE 事件（手动运行与后台守护共用）。
func (s *Server) syncPlanOnce(p client.SyncPlan, cycle int, registryOverride string) error {
	devPath := s.syncDevicesPath()
	reg := strings.TrimSpace(registryOverride)
	if reg == "" && s.cfg != nil {
		reg = strings.TrimSpace(s.cfg.get().Registry)
	}
	if reg == "" {
		err := fmt.Errorf("未配置直传注册中心：请先在「设备直传 → 连接设置」保存注册中心地址")
		s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: client.ShortNodeID(p.PeerNodeID), Err: err.Error()})
		return err
	}
	opt := client.Options{
		Registry: reg, NodeKeyPath: s.nodeKeyPath, DevicesPath: devPath,
		RelayAddr: s.relay, DisablePunch: s.noPunch, Quiet: true,
	}
	c, err := client.New(opt)
	if err != nil {
		err = fmt.Errorf("初始化同步客户端: %w", err)
		s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: client.ShortNodeID(p.PeerNodeID), Err: err.Error()})
		return err
	}
	idx, err := client.OpenFolderIndex(devPath, p.FolderID)
	if err != nil {
		err = fmt.Errorf("打开索引: %w", err)
		s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: client.ShortNodeID(p.PeerNodeID), Err: err.Error()})
		return err
	}
	peerShort := client.ShortNodeID(p.PeerNodeID)
	cyc, err := c.SyncFolderCycle(p.PeerNodeID, p.FolderID, idx, p.Root, func(scan client.SyncScanUpdateResult) {
		s.publishSyncEvent(Event{
			Type: "sync_scan", FolderID: p.FolderID, PeerShortID: peerShort,
			Added: scan.Added, Updated: scan.Updated, Deleted: scan.Deleted, Unchanged: scan.Unchanged,
		})
	})
	if err != nil {
		s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: peerShort, Err: err.Error()})
		return err
	}
	s.publishSyncEvent(Event{
		Type: "sync_done", FolderID: p.FolderID, PeerShortID: peerShort,
		FilesUpdated: cyc.Stats.FilesUpdated, FilesSkipped: cyc.Stats.FilesSkipped,
		Conflicts:     cyc.Stats.Conflicts,
		BytesReceived: cyc.Stats.BytesReceived, BytesServed: cyc.Stats.BytesServed,
		WireBytesReceived: cyc.Stats.WireBytesReceived, WireBytesServed: cyc.Stats.WireBytesServed,
	})
	return nil
}

func (s *Server) syncDaemonRunning() bool {
	s.daemonMu.Lock()
	defer s.daemonMu.Unlock()
	return s.daemonRunning
}

// startSyncDaemon 启动后台计划守护（按 plans.json 每条计划周期/watch 循环）。
// ctx 取消后各计划 goroutine 在当前周期结束后退出并推 sync_stopped。
func (s *Server) startSyncDaemon() error {
	s.daemonMu.Lock()
	defer s.daemonMu.Unlock()
	if s.daemonRunning {
		return nil
	}
	if s.cfg == nil {
		return errors.New("配置不可用")
	}
	if strings.TrimSpace(s.cfg.get().Registry) == "" {
		return errors.New("未配置直传注册中心：请先在「设备直传 → 连接设置」保存注册中心地址")
	}
	devPath := s.syncDevicesPath()
	pst, err := client.OpenSyncPlanStore(devPath)
	if err != nil {
		return fmt.Errorf("同步计划读取失败: %w", err)
	}
	plans := pst.List()
	ctx, cancel := context.WithCancel(context.Background())
	s.daemonCancel = cancel
	s.daemonRunning = true
	if len(plans) == 0 {
		return nil
	}
	var locksMu sync.Mutex
	peerLocks := map[string]*sync.Mutex{}
	lockFor := func(peer string) *sync.Mutex {
		locksMu.Lock()
		defer locksMu.Unlock()
		l := peerLocks[peer]
		if l == nil {
			l = &sync.Mutex{}
			peerLocks[peer] = l
		}
		return l
	}
	for _, p := range plans {
		p := p
		async.GoSafeLabeled("p2pcweb-sync-daemon-"+p.FolderID[:8], func() {
			interval, ierr := p.IntervalDuration()
			if ierr != nil {
				s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: client.ShortNodeID(p.PeerNodeID), Err: ierr.Error()})
				return
			}
			peerShort := client.ShortNodeID(p.PeerNodeID)
			var triggers <-chan struct{}
			if p.Watch {
				fw, werr := client.WatchFolder(p.Root, 300*time.Millisecond)
				if werr != nil {
					s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: peerShort, Err: "监听目录: " + werr.Error()})
				} else {
					defer func() { _ = fw.Close() }()
					triggers = fw.Changes
				}
			}
			lock := lockFor(p.PeerNodeID)
			n := 0
			for {
				n++
				lock.Lock()
				_ = s.syncPlanOnce(p, n, "")
				lock.Unlock()
				timer := time.NewTimer(interval)
				if triggers != nil {
					select {
					case <-ctx.Done():
						timer.Stop()
						s.publishSyncEvent(Event{Type: "sync_stopped", FolderID: p.FolderID, PeerShortID: peerShort})
						return
					case <-triggers:
						timer.Stop()
					case <-timer.C:
					}
				} else {
					select {
					case <-ctx.Done():
						timer.Stop()
						s.publishSyncEvent(Event{Type: "sync_stopped", FolderID: p.FolderID, PeerShortID: peerShort})
						return
					case <-timer.C:
					}
				}
			}
		})
	}
	return nil
}

func (s *Server) stopSyncDaemon() {
	s.daemonMu.Lock()
	cancel := s.daemonCancel
	s.daemonCancel = nil
	s.daemonRunning = false
	s.daemonMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Server) reloadSyncDaemonIfEnabled() {
	if s.cfg == nil || !s.cfg.get().SyncDaemon {
		return
	}
	s.stopSyncDaemon()
	if err := s.startSyncDaemon(); err != nil {
		logf("⚠ 后台同步守护重载失败: %v", err)
	}
}

func (s *Server) handleSyncDaemon(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	if s.cfg == nil {
		writeErr(w, http.StatusInternalServerError, "配置不可用")
		return
	}
	cfg := s.cfg.get()
	if in.Enabled {
		if err := s.startSyncDaemon(); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		cfg.SyncDaemon = true
		if err := s.cfg.set(cfg); err != nil {
			s.stopSyncDaemon()
			writeErr(w, http.StatusInternalServerError, "保存配置失败: "+err.Error())
			return
		}
	} else {
		s.stopSyncDaemon()
		cfg.SyncDaemon = false
		if err := s.cfg.set(cfg); err != nil {
			writeErr(w, http.StatusInternalServerError, "保存配置失败: "+err.Error())
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": in.Enabled, "running": s.syncDaemonRunning()})
}
