package main

// P5 目录同步面板后端：复用 sync/plans.json（client.SyncPlanStore）与
// sv2 合并引擎（client.SyncFolderCycle），通过现有 SSE 事件流推送同步事件
// （sync_scan / sync_done / sync_error）。网页端可管理计划并立即触发一轮
// 同步；长期周期同步仍由 CLI `p2pc sync-plan run` / supervisor 承载。

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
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
	writeJSON(w, http.StatusOK, map[string]any{
		"path": pst.Path(), "plans": views, "peers": peers,
		"running": running, "sync_subprotocol_version": client.SyncSubprotocolVersion,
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
	opt := client.Options{
		Registry: reg, NodeKeyPath: s.nodeKeyPath, DevicesPath: devPath,
		RelayAddr: s.relay, DisablePunch: s.noPunch, Quiet: true,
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
		c, cerr := client.New(opt)
		if cerr != nil {
			s.publishSyncEvent(Event{Type: "sync_error", FolderID: selected[0].FolderID, Err: "初始化同步客户端: " + cerr.Error()})
			return
		}
		for _, p := range selected {
			idx, oerr := client.OpenFolderIndex(devPath, p.FolderID)
			if oerr != nil {
				s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: client.ShortNodeID(p.PeerNodeID), Err: "打开索引: " + oerr.Error()})
				continue
			}
			peerShort := client.ShortNodeID(p.PeerNodeID)
			cyc, runErr := c.SyncFolderCycle(p.PeerNodeID, p.FolderID, idx, p.Root, func(scan client.SyncScanUpdateResult) {
				s.publishSyncEvent(Event{
					Type: "sync_scan", FolderID: p.FolderID, PeerShortID: peerShort,
					Added: scan.Added, Updated: scan.Updated, Deleted: scan.Deleted, Unchanged: scan.Unchanged,
				})
			})
			if runErr != nil {
				s.publishSyncEvent(Event{Type: "sync_error", FolderID: p.FolderID, PeerShortID: peerShort, Err: runErr.Error()})
				continue
			}
			s.publishSyncEvent(Event{
				Type: "sync_done", FolderID: p.FolderID, PeerShortID: peerShort,
				FilesUpdated: cyc.Stats.FilesUpdated, FilesSkipped: cyc.Stats.FilesSkipped,
				Conflicts:     cyc.Stats.Conflicts,
				BytesReceived: cyc.Stats.BytesReceived, BytesServed: cyc.Stats.BytesServed,
			})
		}
	})
}
