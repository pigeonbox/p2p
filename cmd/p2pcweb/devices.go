package main

// 我的设备（R2 呈现面，Layer B P1 扩 scope）：
//   - GET  /api/devices         设备表（truncated 字段不含 link_key）/ 近场 presence 快照 / 最近审计
//   - POST /api/devices/revoke  撤销设备（墓碑，清空链路密钥，写 device_revoked 审计）
//   - POST /api/devices/remove  移除设备记录（撤销墓碑重新配对前置）
//   - POST /api/presence        开启/关闭 opt-in 近场 presence（持久化到配置，默认关）
//
// 设备表损坏/高版本一律 fail-closed（500 + 可读错误），不静默当空表。

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

type deviceView struct {
	NodeID       string `json:"node_id"`
	ShortID      string `json:"short_id"`
	Name         string `json:"name,omitempty"`
	State        string `json:"state"`
	AddedAt      string `json:"added_at,omitempty"`
	TrustedAt    string `json:"trusted_at,omitempty"`
	LastSeen     string `json:"last_seen,omitempty"`
	RevokedAt    string `json:"revoked_at,omitempty"`
	RevokeReason string `json:"revoke_reason,omitempty"`
	HasLinkKey   bool   `json:"has_link_key"`
}

func rfc3339OrEmpty(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func toDeviceView(rec client.DeviceRecord) deviceView {
	return deviceView{
		NodeID:       rec.NodeID,
		ShortID:      client.ShortNodeID(rec.NodeID),
		Name:         rec.Name,
		State:        rec.State,
		AddedAt:      rfc3339OrEmpty(rec.AddedAt),
		TrustedAt:    rfc3339OrEmpty(rec.TrustedAt),
		LastSeen:     rfc3339OrEmpty(rec.LastSeen),
		RevokedAt:    rfc3339OrEmpty(rec.RevokedAt),
		RevokeReason: rec.RevokeReason,
		HasLinkKey:   rec.LinkKey != "",
	}
}

type nearbyView struct {
	NodeID   string `json:"node_id"`
	ShortID  string `json:"short_id"`
	Name     string `json:"name,omitempty"`
	State    string `json:"state,omitempty"` // trusted | revoked；空=设备表未登记
	Trusted  bool   `json:"trusted"`
	IP       string `json:"ip,omitempty"`
	LastSeen string `json:"last_seen"`
}

func (s *Server) devicesPathResolved() string {
	if strings.TrimSpace(s.devicesPath) != "" {
		return s.devicesPath
	}
	return client.ResolveDeviceStorePath("")
}

func (s *Server) handleDevicesList(w http.ResponseWriter, _ *http.Request) {
	path := s.devicesPathResolved()
	st, err := client.OpenDeviceStore(path)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "设备表读取失败: "+err.Error())
		return
	}
	recs := st.Snapshot()
	devices := make([]deviceView, 0, len(recs))
	for _, r := range recs {
		devices = append(devices, toDeviceView(r))
	}

	pres := map[string]any{"enabled": false, "port": 0, "nearby": []nearbyView{}}
	if s.presence != nil {
		enabled := s.presence.Enabled()
		pres["enabled"] = enabled
		pres["port"] = s.presence.Port()
		if enabled {
			peers := s.presence.Nearby()
			nearby := make([]nearbyView, 0, len(peers))
			for _, pr := range peers {
				nv := nearbyView{
					NodeID: pr.NodeID, ShortID: client.ShortNodeID(pr.NodeID),
					IP: pr.IP, LastSeen: rfc3339OrEmpty(pr.LastSeen),
				}
				if rec, ok := st.Get(pr.NodeID); ok {
					nv.Name = rec.Name
					nv.State = rec.State
					nv.Trusted = rec.State == client.DeviceStateTrusted
				}
				nearby = append(nearby, nv)
			}
			pres["nearby"] = nearby
		}
	}

	resp := map[string]any{
		"devices":  devices,
		"path":     path,
		"presence": pres,
		"audit":    readAuditTail(client.DefaultAuditLogPath(path), 20),
	}
	if id, ok := client.ReadLocalNodeID(s.nodeKeyPath); ok {
		resp["node_id"] = id
		resp["short_id"] = client.ShortNodeID(id)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDevicesRevoke(w http.ResponseWriter, r *http.Request) {
	var in struct {
		NodeID string `json:"node_id"`
		Reason string `json:"reason"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	in.NodeID = strings.ToLower(strings.TrimSpace(in.NodeID))
	if !client.IsValidNodeID(in.NodeID) {
		writeErr(w, http.StatusBadRequest, "node_id 须为 64 位 hex")
		return
	}
	path := s.devicesPathResolved()
	st, err := client.OpenDeviceStore(path)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "设备表读取失败: "+err.Error())
		return
	}
	rec, err := st.Revoke(in.NodeID, in.Reason)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "撤销失败: "+err.Error())
		return
	}
	_ = client.AppendAudit(client.DefaultAuditLogPath(path), client.AuditEvent{
		Event: "device_revoked", NodeID: rec.NodeID, Detail: rec.RevokeReason,
	})
	writeJSON(w, http.StatusOK, map[string]any{"device": toDeviceView(rec)})
}

func (s *Server) handleDevicesRemove(w http.ResponseWriter, r *http.Request) {
	var in struct {
		NodeID string `json:"node_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	in.NodeID = strings.ToLower(strings.TrimSpace(in.NodeID))
	if !client.IsValidNodeID(in.NodeID) {
		writeErr(w, http.StatusBadRequest, "node_id 须为 64 位 hex")
		return
	}
	path := s.devicesPathResolved()
	st, err := client.OpenDeviceStore(path)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "设备表读取失败: "+err.Error())
		return
	}
	removed, err := st.Remove(in.NodeID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "移除失败: "+err.Error())
		return
	}
	if !removed {
		writeErr(w, http.StatusNotFound, "设备不在表中")
		return
	}
	_ = client.AppendAudit(client.DefaultAuditLogPath(path), client.AuditEvent{
		Event: "device_removed", NodeID: in.NodeID,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handlePresence(w http.ResponseWriter, r *http.Request) {
	if s.presence == nil {
		writeErr(w, http.StatusServiceUnavailable, "近场发现不可用")
		return
	}
	if s.cfg == nil {
		writeErr(w, http.StatusInternalServerError, "配置不可用")
		return
	}
	var in struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	cfg := s.cfg.get()
	old := cfg.Presence
	cfg.Presence = in.Enabled
	if err := s.cfg.set(cfg); err != nil {
		writeErr(w, http.StatusInternalServerError, "保存配置失败: "+err.Error())
		return
	}
	if in.Enabled {
		if err := s.presence.Start(); err != nil {
			cfg.Presence = old
			_ = s.cfg.set(cfg)
			writeErr(w, http.StatusInternalServerError, "开启近场发现失败: "+err.Error())
			return
		}
	} else {
		s.presence.Stop()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled": s.presence.Enabled(),
		"port":    s.presence.Port(),
	})
}

// readAuditTail 读取审计日志尾部（最多 128KiB 窗口）并返回最后 limit 条合法事件；
// 文件缺失/损坏行按空/跳过处理（审计只作展示，不阻塞设备表 fail-closed 口径）。
func readAuditTail(path string, limit int) []client.AuditEvent {
	out := []client.AuditEvent{}
	if limit <= 0 || strings.TrimSpace(path) == "" {
		return out
	}
	f, err := os.Open(path)
	if err != nil {
		return out
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return out
	}
	const maxWindow = 128 << 10
	off := int64(0)
	if fi.Size() > maxWindow {
		off = fi.Size() - maxWindow
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return out
	}
	b, err := io.ReadAll(io.LimitReader(f, maxWindow))
	if err != nil {
		return out
	}
	lines := strings.Split(string(b), "\n")
	start := 0
	if off > 0 && len(lines) > 0 {
		start = 1 // 窗口起点可能截在行中间，丢首行
	}
	events := make([]client.AuditEvent, 0, limit)
	for _, ln := range lines[start:] {
		ln = strings.TrimSpace(ln)
		if ln == "" {
			continue
		}
		var ev client.AuditEvent
		if err := json.Unmarshal([]byte(ln), &ev); err != nil {
			continue
		}
		events = append(events, ev)
	}
	if len(events) > limit {
		events = events[len(events)-limit:]
	}
	return events
}
