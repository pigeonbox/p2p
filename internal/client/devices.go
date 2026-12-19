package client

// devices.go — Layer B P1 设备表与持久信任地基（#93）。
//
// 范围（本切片，不改 v5 wire）：
//   - 持久设备表 ~/.fcb-p2p/devices.json（0600，原子写；node_id/名称/信任状态/
//     撤销墓碑/时间戳/链路密钥）；
//   - 配对→持久信任：`p2pc send/recv --trust` 在会话成功后把对端 node_id 记入
//     设备表；长期链路密钥由 **PAKE 会话密钥**派生（HKDF 域分隔，双方各自推导
//     同一值，不额外走 wire），后续（P2）用作可信设备重连认证材料；
//   - 撤销：墓碑不可自动恢复（重新配对需显式 devices remove）；gateSend/gateRecv
//     在身份核对后、PAKE 前查设备表，已撤销对端直接可读拒绝；
//   - 审计：audit.log（JSONL，0600，追加写；不含口令/会话密钥/文件内容）。

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/oekit/pkg/stringx"
	"github.com/pigeonbox/p2p/internal/wire"
)

const (
	// DeviceStateTrusted 已信任设备。
	DeviceStateTrusted = "trusted"
	// DeviceStateRevoked 已撤销设备（墓碑；不自动移除/不接受自动重新信任）。
	DeviceStateRevoked = "revoked"
	// deviceFileVersion 设备表文件 schema 版本。
	deviceFileVersion = 1
)

// ErrDeviceRevoked 设备处于撤销墓碑（不可静默重新信任；需显式 Remove 后重新配对）。
var ErrDeviceRevoked = errors.New("设备已撤销（需显式 devices remove 后重新配对）")

// DeviceRecord 设备表条目。LinkKey 仅 trusted 状态有值；撤销即清空。
type DeviceRecord struct {
	NodeID       string    `json:"node_id"`
	Name         string    `json:"name,omitempty"`
	State        string    `json:"state"` // trusted | revoked
	AddedAt      time.Time `json:"added_at"`
	TrustedAt    time.Time `json:"trusted_at,omitempty"`
	LastSeen     time.Time `json:"last_seen,omitempty"`
	RevokedAt    time.Time `json:"revoked_at,omitempty"`
	RevokeReason string    `json:"revoke_reason,omitempty"`
	LinkKey      string    `json:"link_key,omitempty"` // hex(32B)；PAKE 会话派生的长期链路密钥
}

type deviceFile struct {
	Version int            `json:"version"`
	Devices []DeviceRecord `json:"devices"`
}

// DeviceStore 持久设备表（单写者语义：daemon/CLI 各自持锁；文件原子替换）。
type DeviceStore struct {
	path    string
	mu      sync.Mutex
	devices map[string]DeviceRecord
}

// DefaultDeviceStorePath 设备表缺省路径：与 node.key 同目录（~/.fcb-p2p/devices.json）。
func DefaultDeviceStorePath(nodeKeyPath string) string {
	if nodeKeyPath == "" {
		nodeKeyPath = DefaultNodeKeyPath()
	}
	return filepath.Join(filepath.Dir(nodeKeyPath), "devices.json")
}

// ResolveDeviceStorePath 生效设备表路径：env PB_P2P_DEVICES_FILE > 随 node.key 目录。
func ResolveDeviceStorePath(nodeKeyPath string) string {
	if p := strings.TrimSpace(os.Getenv("PB_P2P_DEVICES_FILE")); p != "" {
		return p
	}
	return DefaultDeviceStorePath(nodeKeyPath)
}

// DefaultAuditLogPath 审计日志路径：与设备表同目录 audit.log。
func DefaultAuditLogPath(devicesPath string) string {
	return filepath.Join(filepath.Dir(devicesPath), "audit.log")
}

// isValidNodeIDHex node_id 必须是 64 位 hex（Ed25519 公钥）。
func isValidNodeIDHex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

// IsValidNodeID 校验外部输入（LAN beacon/HTTP）的 node_id 形态：64 位 hex。
func IsValidNodeID(s string) bool {
	return isValidNodeIDHex(strings.ToLower(strings.TrimSpace(s)))
}

func normalizeNodeID(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if !isValidNodeIDHex(s) {
		return "", fmt.Errorf("非法 node_id: 须为 64 位 hex")
	}
	return s, nil
}

// sanitizeDeviceName 展示名：去首尾空白、控制字符替换为空格、限 64 rune。
func sanitizeDeviceName(s string) string {
	s = strings.TrimSpace(s)
	var b strings.Builder
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	out := strings.TrimSpace(b.String())
	// 按 rune 截断（oekit/pkg/stringx.TruncRunes 单源；不腰斩 UTF-8）。
	out, _ = stringx.TruncRunes(out, 64)
	return out
}

func sanitizeRevokeReason(s string) string {
	s = strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(s, "\n", " "), "\r", " "))
	// 原字节切片 s[:200] 在多字节字符处会腰斩 UTF-8；改为按 rune 截断。
	s, _ = stringx.TruncRunes(s, 200)
	return s
}

// OpenDeviceStore 打开设备表（文件不存在=空表；损坏/非法 schema=报错，fail-closed）。
func OpenDeviceStore(path string) (*DeviceStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("设备表路径为空")
	}
	s := &DeviceStore{path: path, devices: map[string]DeviceRecord{}}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, fmt.Errorf("读取设备表: %w", err)
	}
	if strings.TrimSpace(string(b)) == "" {
		return s, nil
	}
	var f deviceFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("设备表 JSON 非法: %w", err)
	}
	if f.Version == 0 {
		return nil, fmt.Errorf("设备表缺少 version 字段")
	}
	if f.Version > deviceFileVersion {
		return nil, fmt.Errorf("设备表版本 %d 高于本端支持 %d（请升级）", f.Version, deviceFileVersion)
	}
	for _, rec := range f.Devices {
		id, nerr := normalizeNodeID(rec.NodeID)
		if nerr != nil {
			return nil, fmt.Errorf("设备表条目 node_id 非法: %w", nerr)
		}
		rec.NodeID = id
		switch rec.State {
		case DeviceStateTrusted, DeviceStateRevoked:
		default:
			return nil, fmt.Errorf("设备表条目 %s 状态非法: %q", id[:12], rec.State)
		}
		if rec.LinkKey != "" {
			if raw, herr := hex.DecodeString(rec.LinkKey); herr != nil || len(raw) != 32 {
				return nil, fmt.Errorf("设备表条目 %s link_key 非法", id[:12])
			}
			rec.LinkKey = strings.ToLower(rec.LinkKey)
		}
		if _, dup := s.devices[id]; dup {
			return nil, fmt.Errorf("设备表重复 node_id: %s", id[:12])
		}
		s.devices[id] = rec
	}
	return s, nil
}

// Path 设备表文件路径。
func (s *DeviceStore) Path() string { return s.path }

func (s *DeviceStore) listLocked() []DeviceRecord {
	ids := make([]string, 0, len(s.devices))
	for id := range s.devices {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]DeviceRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.devices[id])
	}
	return out
}

// saveLocked 原子写：同目录临时文件（0600）+ fsync + rename（防半写/TOCTOU）。
func (s *DeviceStore) saveLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建设备表目录: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".devices-*.tmp")
	if err != nil {
		return fmt.Errorf("创建设备表临时文件: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("设备表权限: %w", err)
	}
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(deviceFile{Version: deviceFileVersion, Devices: s.listLocked()}); err != nil {
		cleanup()
		return fmt.Errorf("编码设备表: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("设备表落盘: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("设备表关闭: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("设备表替换: %w", err)
	}
	return nil
}

// Snapshot 返回当前内存快照（按 node_id 排序的拷贝；与后续写互不影响）。
func (s *DeviceStore) Snapshot() []DeviceRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.listLocked()
	return out
}

// Get 按 node_id 取记录（拷贝）。
func (s *DeviceStore) Get(nodeID string) (DeviceRecord, bool) {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return DeviceRecord{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.devices[id]
	return rec, ok
}

// IsRevoked 是否处于撤销墓碑。
func (s *DeviceStore) IsRevoked(nodeID string) bool {
	rec, ok := s.Get(nodeID)
	return ok && rec.State == DeviceStateRevoked
}

// IsTrusted 是否已信任。
func (s *DeviceStore) IsTrusted(nodeID string) bool {
	rec, ok := s.Get(nodeID)
	return ok && rec.State == DeviceStateTrusted
}

// Trust 记录/更新信任设备；已撤销墓碑拒绝（ErrDeviceRevoked）不静默复活。
// linkKey 必须 32 字节（由 PAKE 会话密钥派生）。
func (s *DeviceStore) Trust(nodeID, name string, linkKey []byte) (DeviceRecord, error) {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return DeviceRecord{}, err
	}
	if len(linkKey) != 32 {
		return DeviceRecord{}, fmt.Errorf("链路密钥须为 32 字节（got %d）", len(linkKey))
	}
	name = sanitizeDeviceName(name)
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	old, exists := s.devices[id]
	if exists && old.State == DeviceStateRevoked {
		return DeviceRecord{}, ErrDeviceRevoked
	}
	rec := old
	if !exists {
		rec = DeviceRecord{NodeID: id, AddedAt: now}
	}
	if name != "" {
		rec.Name = name
	}
	rec.State = DeviceStateTrusted
	rec.TrustedAt = now
	rec.LinkKey = hex.EncodeToString(linkKey)
	rec.RevokedAt = time.Time{}
	rec.RevokeReason = ""
	s.devices[id] = rec
	if err := s.saveLocked(); err != nil {
		// 回滚内存状态：保持与磁盘一致（失败不静默）
		if exists {
			s.devices[id] = old
		} else {
			delete(s.devices, id)
		}
		return DeviceRecord{}, err
	}
	return rec, nil
}

// Revoke 标记撤销（墓碑）；清空 LinkKey。未登记的设备也会落墓碑（防先撤销后配对绕过）。
func (s *DeviceStore) Revoke(nodeID, reason string) (DeviceRecord, error) {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return DeviceRecord{}, err
	}
	reason = sanitizeRevokeReason(reason)
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	old, exists := s.devices[id]
	rec := old
	if !exists {
		rec = DeviceRecord{NodeID: id, AddedAt: now}
	}
	rec.State = DeviceStateRevoked
	rec.RevokedAt = now
	rec.RevokeReason = reason
	rec.LinkKey = ""
	s.devices[id] = rec
	if err := s.saveLocked(); err != nil {
		if exists {
			s.devices[id] = old
		} else {
			delete(s.devices, id)
		}
		return DeviceRecord{}, err
	}
	return rec, nil
}

// Remove 显式删除记录（撤销墓碑的重新配对前置动作；返回是否存在）。
func (s *DeviceStore) Remove(nodeID string) (bool, error) {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, exists := s.devices[id]
	if !exists {
		return false, nil
	}
	delete(s.devices, id)
	if err := s.saveLocked(); err != nil {
		s.devices[id] = rec
		return false, err
	}
	return true, nil
}

// DeviceRevokedAt 直接读磁盘判断 node_id 是否处于撤销墓碑（供 gate 每会话 fresh 校验）。
// 文件不存在=false；文件损坏=返回错误（fail-closed，不静默当未撤销）。
func DeviceRevokedAt(devicesPath, nodeID string) (bool, error) {
	if strings.TrimSpace(devicesPath) == "" {
		return false, nil
	}
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return false, err
	}
	st, err := OpenDeviceStore(devicesPath)
	if err != nil {
		return false, err
	}
	return st.IsRevoked(id), nil
}

// DeriveDeviceLinkKey 从 PAKE 会话密钥派生两设备间长期链路密钥（双方可各自
// 独立推导同一 32B；标签含排序后的双方 node_id，域分隔防跨用途复用）。
func DeriveDeviceLinkKey(session []byte, selfNodeID, peerNodeID string) [32]byte {
	a := strings.ToLower(strings.TrimSpace(selfNodeID))
	b := strings.ToLower(strings.TrimSpace(peerNodeID))
	if b < a {
		a, b = b, a
	}
	return wire.DeriveKey(session, "device-link/v1:"+a+":"+b)
}

// TrustPeerFromSession 把当前会话经身份核对的对端（PAKE 会话密钥 HKDF
// 派生的长期链路密钥）记入设备表并写 device_trusted 审计。
// 仅在会话成功后调用；devicesPath 为空时用 Client 自身设备表路径。
func TrustPeerFromSession(c *Client, devicesPath, name string) (DeviceRecord, error) {
	if c == nil {
		return DeviceRecord{}, fmt.Errorf("客户端为空")
	}
	nodeID, linkKey, ok := c.LastPeer()
	if !ok {
		return DeviceRecord{}, fmt.Errorf("未取得对端身份（会话未经过 PAKE 身份核对）")
	}
	if strings.TrimSpace(devicesPath) == "" {
		devicesPath = c.opt.DevicesPath
	}
	st, err := OpenDeviceStore(devicesPath)
	if err != nil {
		return DeviceRecord{}, fmt.Errorf("打开设备表: %w", err)
	}
	rec, err := st.Trust(nodeID, name, linkKey[:])
	if err != nil {
		return DeviceRecord{}, fmt.Errorf("记录设备信任: %w", err)
	}
	if err := AppendAudit(DefaultAuditLogPath(devicesPath), AuditEvent{
		Event:  "device_trusted",
		NodeID: rec.NodeID,
		Detail: "short_id=" + ShortNodeID(rec.NodeID),
	}); err != nil {
		return DeviceRecord{}, fmt.Errorf("写审计: %w", err)
	}
	return rec, nil
}

// LastPeer 返回本次会话经身份核对的对端 node_id 与长期链路密钥
// （仅在 PAKE 成功后有效；供 CLI --trust 或上层调用方记录设备信任）。
func (c *Client) LastPeer() (nodeID string, linkKey [32]byte, ok bool) {
	c.peerMu.Lock()
	defer c.peerMu.Unlock()
	if c.lastPeerID == "" {
		return "", [32]byte{}, false
	}
	return c.lastPeerID, c.lastLinkKey, true
}

// notifyPeer 身份核对成功后通知上层（仅在 node_id 合法时；回调 panic 不由本层吞）。
func (c *Client) notifyPeer(peerID string) {
	if c == nil || c.opt.OnPeer == nil || !IsValidNodeID(peerID) {
		return
	}
	id, err := normalizeNodeID(peerID)
	if err != nil {
		return
	}
	c.opt.OnPeer(id)
}

func (c *Client) recordPeer(peerID string, session []byte) {
	if c == nil || c.id == nil || len(session) == 0 {
		return
	}
	id, err := normalizeNodeID(peerID)
	if err != nil {
		return
	}
	lk := DeriveDeviceLinkKey(session, c.id.id, id)
	c.peerMu.Lock()
	c.lastPeerID = id
	c.lastLinkKey = lk
	c.peerMu.Unlock()
}

// checkPeerRevoked P1 撤销门：fresh 读设备表，已撤销返回可读错误并写审计；
// 设备表损坏 fail-closed（不静默当未撤销）。
func (c *Client) checkPeerRevoked(peerID string) error {
	if c == nil || peerID == "" || c.opt.DevicesPath == "" {
		return nil
	}
	if _, err := normalizeNodeID(peerID); err != nil {
		return nil // 非标准 node_id（测试假信道等）不做设备表校验
	}
	revoked, err := DeviceRevokedAt(c.opt.DevicesPath, peerID)
	if err != nil {
		return fmt.Errorf("设备表校验失败: %w", err)
	}
	if revoked {
		_ = AppendAudit(DefaultAuditLogPath(c.opt.DevicesPath), AuditEvent{
			Event: "peer_denied", NodeID: peerID, Detail: "device revoked",
		})
		c.log.Warn("设备已撤销，拒绝会话", "peer", peerID[:12], "short_id", ShortNodeID(peerID))
		return fmt.Errorf("设备已撤销，拒绝会话: %s（%s…）", ShortNodeID(peerID), peerID[:12])
	}
	return nil
}

// AuditEvent 审计日志单行（JSONL）。不含口令/会话密钥/文件内容。
type AuditEvent struct {
	Time   time.Time `json:"time"`
	Event  string    `json:"event"`
	NodeID string    `json:"node_id,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

// AppendAudit 追加一条审计事件（0600，O_APPEND，单行 JSON）。
func AppendAudit(auditPath string, ev AuditEvent) error {
	if strings.TrimSpace(auditPath) == "" {
		return fmt.Errorf("审计日志路径为空")
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	if ev.Event == "" {
		return fmt.Errorf("审计事件缺少 event")
	}
	if ev.NodeID != "" {
		if id, err := normalizeNodeID(ev.NodeID); err == nil {
			ev.NodeID = id
		}
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(auditPath), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(auditPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return nil
}
