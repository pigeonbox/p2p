package client

// Layer B P4 扫描与版本向量落地（周期全扫起步；watcher 需新依赖不在此列）。
//
// Scanner：Walk 本地共享根目录，只收普通文件（跳过符号链接与内部 .sync-part），
// 逐文件按 <2000 块规则计算块表；条目携带版本向量（64-bit 设备前缀 + 计数）。
// UpdateFromScan：与现有索引比对，只对内容变化/新增/删除的文件递增本地版本与 seq，
// 单次原子落盘；同内容重复扫描不涨版本（幂等）。

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

// SyncScanOptions 扫描参数。
type SyncScanOptions struct {
	DevicePrefix string // 16 hex（DevicePrefixFromNodeID）
	BlockSize    int    // 0=按 ChooseSyncBlockSize 每文件选档；测试可固定小档
}

// DevicePrefixFromNodeID 取 node_id 前 8 字节（16 hex）作为 64-bit 设备前缀。
func DevicePrefixFromNodeID(nodeID string) (string, error) {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return "", err
	}
	return id[:syncDevicePrefixHexLen], nil
}

func normalizeDevicePrefix(prefix string) (string, error) {
	p := strings.ToLower(strings.TrimSpace(prefix))
	if !isHexString(p, syncDevicePrefixHexLen) {
		return "", fmt.Errorf("device_prefix 须为 %d 位 hex", syncDevicePrefixHexLen)
	}
	return p, nil
}

// ScanFolder 扫描本地共享目录并返回条目（按相对路径排序；不含墓碑/符号链接/.sync-part）。
// Version 初始值为 {DevicePrefix, 1}；实际版本递增由 UpdateFromScan 基于旧条目完成。
func ScanFolder(root string, opt SyncScanOptions) ([]SyncEntry, error) {
	prefix, err := normalizeDevicePrefix(opt.DevicePrefix)
	if err != nil {
		return nil, err
	}
	if opt.BlockSize < 0 || opt.BlockSize > maxSyncBlockBytes {
		return nil, fmt.Errorf("块大小非法: %d", opt.BlockSize)
	}
	fi, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("扫描根目录: %w", err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("拒绝符号链接根目录: %s", root)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("扫描根不是目录: %s", root)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	var entries []SyncEntry
	err = filepath.WalkDir(absRoot, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil // 不跟随、不记录符号链接
		}
		if d.IsDir() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		if !info.Mode().IsRegular() {
			return nil // 跳过设备/FIFO/socket 等
		}
		rel, rerr := filepath.Rel(absRoot, p)
		if rerr != nil {
			return rerr
		}
		name := filepath.ToSlash(rel)
		if strings.HasSuffix(name, ".sync-part") {
			return nil // 内部临时文件
		}
		if err := validateSyncEntryName(name); err != nil {
			return err
		}
		bs := opt.BlockSize
		if bs <= 0 {
			bs = ChooseSyncBlockSize(info.Size())
		}
		blocks, cerr := ComputeSyncBlocks(p, bs)
		if cerr != nil {
			return cerr
		}
		entries = append(entries, SyncEntry{
			Name: name, Size: info.Size(), MtimeMS: info.ModTime().UnixMilli(),
			Blocks: blocks, Version: []SyncVersion{{DevicePrefix: prefix, Count: 1}},
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("扫描 %s: %w", absRoot, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

// SyncScanUpdateResult 扫描落索引的变更计数。
type SyncScanUpdateResult struct {
	Added     int
	Updated   int
	Deleted   int
	Unchanged int
}

// UpdateFromScan 用扫描结果更新本地索引（P4）：内容变化/新增/删除条目递增本地
// 版本计数与 seq；同内容重复扫描幂等；单次原子保存，失败回滚内存。
func (f *FolderIndex) UpdateFromScan(devicePrefix string, scanned []SyncEntry) (SyncScanUpdateResult, error) {
	prefix, err := normalizeDevicePrefix(devicePrefix)
	if err != nil {
		return SyncScanUpdateResult{}, err
	}
	list := make([]SyncEntry, len(scanned))
	copy(list, scanned)
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	seen := make(map[string]bool, len(list))
	for _, e := range list {
		if err := validateSyncEntryName(e.Name); err != nil {
			return SyncScanUpdateResult{}, err
		}
		if seen[e.Name] {
			return SyncScanUpdateResult{}, fmt.Errorf("扫描结果重复条目: %s", e.Name)
		}
		seen[e.Name] = true
		if e.Deleted {
			return SyncScanUpdateResult{}, fmt.Errorf("扫描结果不应含墓碑: %s", e.Name)
		}
		if e.Size < 0 || e.MtimeMS < 0 {
			return SyncScanUpdateResult{}, fmt.Errorf("条目 %q 大小/mtime 非法", e.Name)
		}
		if err := validateSyncBlocks(e.Name, e.Size, e.Blocks); err != nil {
			return SyncScanUpdateResult{}, err
		}
		if e.Size > 0 && len(e.Blocks) == 0 {
			return SyncScanUpdateResult{}, fmt.Errorf("扫描条目 %q 缺少块表", e.Name)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	oldEntries := f.entries
	oldSeq := f.seq
	next := make(map[string]SyncEntry, len(oldEntries)+len(list))
	for k, v := range oldEntries {
		next[k] = cloneSyncEntry(v)
	}
	var res SyncScanUpdateResult
	nextSeq := oldSeq
	for _, e := range list {
		old, exists := next[e.Name]
		if exists && !old.Deleted && old.Size == e.Size && slices.Equal(old.Blocks, e.Blocks) {
			res.Unchanged++
			continue
		}
		nextSeq++
		e.Seq = nextSeq
		e.Deleted = false
		e.Blocks = cloneSyncBlocks(e.Blocks)
		var base []SyncVersion
		if exists {
			base = old.Version
		}
		e.Version = IncrementSyncVersion(base, prefix)
		next[e.Name] = cloneSyncEntry(e)
		if exists {
			res.Updated++
		} else {
			res.Added++
		}
	}
	// 磁盘上已消失的旧条目 → 墓碑（已墓碑不重复更新）
	oldNames := make([]string, 0, len(oldEntries))
	for name := range oldEntries {
		oldNames = append(oldNames, name)
	}
	sort.Strings(oldNames)
	for _, name := range oldNames {
		if seen[name] {
			continue
		}
		old := oldEntries[name]
		if old.Deleted {
			continue
		}
		nextSeq++
		next[name] = SyncEntry{
			Name: name, Deleted: true, Seq: nextSeq,
			Version: IncrementSyncVersion(old.Version, prefix),
		}
		res.Deleted++
	}
	if res.Added+res.Updated+res.Deleted == 0 {
		return res, nil
	}
	f.entries = next
	f.seq = nextSeq
	if err := f.saveLocked(); err != nil {
		f.entries = oldEntries
		f.seq = oldSeq
		return SyncScanUpdateResult{}, err
	}
	return res, nil
}
