package client

// 持久同步计划（多目录编排）：与 devices.json 同目录的 sync/plans.json
// （version=1，0600 原子写，损坏/高版本/非法条目 fail-closed）。
//
// 每条计划表示「一个共享文件夹（folder_id）↔ 一个已信任对端（peer_node_id）
// ↔ 本地根目录 + 周期 + 可选文件变更触发」。计划只存配置，不存密钥/口令；
// 对端信任与链路密钥仍以设备表为唯一真相源（运行前校验）。

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	syncPlanFileVersion = 1
	maxSyncPlans        = 128
	defaultPlanInterval = 30 * time.Second
)

// SyncPlan 一条持久同步计划（JSON 中 interval 为 Go duration 字符串，如 "30s"）。
type SyncPlan struct {
	FolderID   string `json:"folder_id"`
	PeerNodeID string `json:"peer_node_id"`
	Root       string `json:"root"`
	Interval   string `json:"interval"`
	Watch      bool   `json:"watch,omitempty"`
}

// IntervalDuration 解析并校验计划周期（必须 > 0）。
func (p SyncPlan) IntervalDuration() (time.Duration, error) {
	raw := strings.TrimSpace(p.Interval)
	if raw == "" {
		return 0, fmt.Errorf("计划 %s 缺少 interval", p.FolderID)
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("计划 %s interval 非法: %q", p.FolderID, p.Interval)
	}
	return d, nil
}

type syncPlanFile struct {
	Version int        `json:"version"`
	Plans   []SyncPlan `json:"plans"`
}

// SyncPlanStore 持久同步计划表（路径固定 sync/plans.json）。
type SyncPlanStore struct {
	path  string
	mu    sync.Mutex
	plans []SyncPlan
}

// SyncPlanPath 计划文件路径：与 devices.json 同目录下 sync/plans.json。
func SyncPlanPath(devicesPath string) string {
	if strings.TrimSpace(devicesPath) == "" {
		devicesPath = ResolveDeviceStorePath("")
	}
	return filepath.Join(filepath.Dir(devicesPath), "sync", "plans.json")
}

func normalizeSyncPlan(p SyncPlan) (SyncPlan, error) {
	fid, err := normalizeSyncFolderID(p.FolderID)
	if err != nil {
		return SyncPlan{}, fmt.Errorf("计划 folder_id 非法: %w", err)
	}
	peer, err := normalizeNodeID(p.PeerNodeID)
	if err != nil {
		return SyncPlan{}, fmt.Errorf("计划 peer_node_id 非法: %w", err)
	}
	root := strings.TrimSpace(p.Root)
	if root == "" {
		return SyncPlan{}, fmt.Errorf("计划 %s 缺少 root", fid)
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return SyncPlan{}, fmt.Errorf("计划 %s root 解析: %w", fid, err)
	}
	if strings.TrimSpace(p.Interval) == "" {
		p.Interval = defaultPlanInterval.String()
	}
	d, err := time.ParseDuration(strings.TrimSpace(p.Interval))
	if err != nil || d <= 0 {
		return SyncPlan{}, fmt.Errorf("计划 %s interval 非法: %q", fid, p.Interval)
	}
	return SyncPlan{
		FolderID: fid, PeerNodeID: peer, Root: filepath.Clean(abs),
		Interval: d.String(), Watch: p.Watch,
	}, nil
}

// OpenSyncPlanStore 打开计划表（文件不存在=空表；损坏/高版本/重复/非法条目 fail-closed）。
func OpenSyncPlanStore(devicesPath string) (*SyncPlanStore, error) {
	path := SyncPlanPath(devicesPath)
	st := &SyncPlanStore{path: path}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return st, nil
		}
		return nil, fmt.Errorf("读取同步计划: %w", err)
	}
	if strings.TrimSpace(string(b)) == "" {
		return nil, fmt.Errorf("同步计划文件为空(损坏): %s", path)
	}
	var f syncPlanFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("同步计划 JSON 非法: %w", err)
	}
	if f.Version == 0 {
		return nil, fmt.Errorf("同步计划缺少 version 字段")
	}
	if f.Version > syncPlanFileVersion {
		return nil, fmt.Errorf("同步计划版本 %d 高于本端支持 %d（请升级）", f.Version, syncPlanFileVersion)
	}
	if len(f.Plans) > maxSyncPlans {
		return nil, fmt.Errorf("同步计划条目 %d 超上限 %d", len(f.Plans), maxSyncPlans)
	}
	seen := make(map[string]bool, len(f.Plans))
	plans := make([]SyncPlan, 0, len(f.Plans))
	for _, p := range f.Plans {
		np, nerr := normalizeSyncPlan(p)
		if nerr != nil {
			return nil, nerr
		}
		if seen[np.FolderID] {
			return nil, fmt.Errorf("同步计划重复 folder_id: %s", np.FolderID)
		}
		seen[np.FolderID] = true
		plans = append(plans, np)
	}
	sort.Slice(plans, func(i, j int) bool { return plans[i].FolderID < plans[j].FolderID })
	st.plans = plans
	return st, nil
}

// Path 计划文件路径。
func (s *SyncPlanStore) Path() string { return s.path }

// List 返回当前计划快照（按 folder_id 排序的拷贝）。
func (s *SyncPlanStore) List() []SyncPlan {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SyncPlan, len(s.plans))
	copy(out, s.plans)
	return out
}

func (s *SyncPlanStore) saveLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建同步计划目录: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".plans-*.tmp")
	if err != nil {
		return fmt.Errorf("创建同步计划临时文件: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("同步计划权限: %w", err)
	}
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(syncPlanFile{Version: syncPlanFileVersion, Plans: s.plans}); err != nil {
		cleanup()
		return fmt.Errorf("编码同步计划: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("同步计划落盘: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("同步计划关闭: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("同步计划替换: %w", err)
	}
	return nil
}

// Add 添加一条计划（同 folder_id 已存在则报错；单次原子落盘）。
func (s *SyncPlanStore) Add(p SyncPlan) (SyncPlan, error) {
	np, err := normalizeSyncPlan(p)
	if err != nil {
		return SyncPlan{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, old := range s.plans {
		if old.FolderID == np.FolderID {
			return SyncPlan{}, fmt.Errorf("同步计划已存在 folder_id=%s（先 remove 再添加）", np.FolderID)
		}
	}
	if len(s.plans) >= maxSyncPlans {
		return SyncPlan{}, fmt.Errorf("同步计划数达上限 %d", maxSyncPlans)
	}
	old := append([]SyncPlan(nil), s.plans...)
	s.plans = append(s.plans, np)
	sort.Slice(s.plans, func(i, j int) bool { return s.plans[i].FolderID < s.plans[j].FolderID })
	if err := s.saveLocked(); err != nil {
		s.plans = old
		return SyncPlan{}, err
	}
	return np, nil
}

// Remove 按 folder_id（支持唯一前缀）移除计划；返回被移除计划与是否存在。
func (s *SyncPlanStore) Remove(ref string) (SyncPlan, bool, error) {
	raw := strings.ToLower(strings.TrimSpace(ref))
	if raw == "" {
		return SyncPlan{}, false, fmt.Errorf("缺少 folder_id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := -1
	for i, p := range s.plans {
		if p.FolderID == raw {
			idx = i
			break
		}
		if strings.HasPrefix(p.FolderID, raw) {
			if idx >= 0 {
				return SyncPlan{}, false, fmt.Errorf("folder_id 前缀 %s 命中多个计划，请用更长前缀或完整 ID", raw)
			}
			idx = i
		}
	}
	if idx < 0 {
		return SyncPlan{}, false, nil
	}
	removed := s.plans[idx]
	old := append([]SyncPlan(nil), s.plans...)
	s.plans = append(s.plans[:idx], s.plans[idx+1:]...)
	if err := s.saveLocked(); err != nil {
		s.plans = old
		return SyncPlan{}, false, err
	}
	return removed, true, nil
}
