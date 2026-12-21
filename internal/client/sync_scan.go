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
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/oekit/concurrency/async"
)

// SyncScanOptions 扫描参数。
type SyncScanOptions struct {
	DevicePrefix string // 16 hex（DevicePrefixFromNodeID）
	BlockSize    int    // 0=按 ChooseSyncBlockSize 每文件选档；测试可固定小档
	// Workers 文件块哈希并发度：0=自动（min(NumCPU,4)）；1=串行；上限 32。
	Workers int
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

const (
	syncIgnoreFileName = ".p2pignore"
	maxSyncIgnoreBytes = 1 << 20
	maxSyncIgnoreRules = 10000
)

type syncIgnoreRule struct {
	pattern  string
	anchored bool // 含 / 或前导 /：相对根目录匹配；否则按 basename 任意深度匹配
	dirOnly  bool // 尾随 /：仅匹配目录（目录整棵跳过）
	baseOnly bool
}

type syncIgnoreMatcher struct{ rules []syncIgnoreRule }

// loadSyncIgnore 读取根目录 .p2pignore（gitignore-lite）：
//   - 每行一个路径 glob（path.Match），空行与 # 开头为注释；
//   - 无 / 的模式按 basename 任意深度匹配；含 / 或前导 / 的模式按相对根路径匹配；
//   - 尾随 / 仅匹配目录（跳过整棵子树）；
//   - .p2pignore 自身不参与同步；符号链接/超大/非法 glob fail-closed。
func loadSyncIgnore(root string) (*syncIgnoreMatcher, error) {
	p := filepath.Join(root, syncIgnoreFileName)
	fi, err := os.Lstat(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("读取 %s: %w", syncIgnoreFileName, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("拒绝符号链接 %s", syncIgnoreFileName)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s 不是普通文件", syncIgnoreFileName)
	}
	if fi.Size() > maxSyncIgnoreBytes {
		return nil, fmt.Errorf("%s 过大: %d 字节 > %d", syncIgnoreFileName, fi.Size(), maxSyncIgnoreBytes)
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, fmt.Errorf("读取 %s: %w", syncIgnoreFileName, err)
	}
	var rules []syncIgnoreRule
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(raw, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		r := syncIgnoreRule{}
		if strings.HasPrefix(line, "/") {
			r.anchored = true
			line = strings.TrimPrefix(line, "/")
		}
		if strings.HasSuffix(line, "/") {
			r.dirOnly = true
			line = strings.TrimSuffix(line, "/")
		}
		if line == "" {
			return nil, fmt.Errorf("%s 第 %d 行规则为空", syncIgnoreFileName, i+1)
		}
		if _, merr := path.Match(line, "x"); merr != nil {
			return nil, fmt.Errorf("%s 第 %d 行规则非法 %q: %w", syncIgnoreFileName, i+1, line, merr)
		}
		r.pattern = line
		if strings.Contains(line, "/") {
			r.anchored = true
		}
		r.baseOnly = !r.anchored
		rules = append(rules, r)
		if len(rules) > maxSyncIgnoreRules {
			return nil, fmt.Errorf("%s 规则超过上限 %d", syncIgnoreFileName, maxSyncIgnoreRules)
		}
	}
	if len(rules) == 0 {
		return nil, nil
	}
	return &syncIgnoreMatcher{rules: rules}, nil
}

// ignored 判断相对路径（ToSlash）是否被忽略；目录命中由调用方 SkipDir 整棵剪枝。
func (m *syncIgnoreMatcher) ignored(rel string, isDir bool) bool {
	if m == nil {
		return false
	}
	base := path.Base(rel)
	for _, r := range m.rules {
		if r.dirOnly && !isDir {
			continue
		}
		target := rel
		if r.baseOnly {
			target = base
		} else if !r.anchored {
			continue
		}
		if ok, _ := path.Match(r.pattern, target); ok {
			return true
		}
	}
	return false
}

// ScanFolder 扫描本地共享目录并返回条目（按相对路径排序；不含墓碑/符号链接/.sync-part）。
// 文件块哈希按 Workers 并发执行，输出顺序按路径排序确定性一致。
// Version 初始值为 {DevicePrefix, 1}；实际版本递增由 UpdateFromScan 基于旧条目完成。
func ScanFolder(root string, opt SyncScanOptions) ([]SyncEntry, error) {
	prefix, err := normalizeDevicePrefix(opt.DevicePrefix)
	if err != nil {
		return nil, err
	}
	if opt.BlockSize < 0 || opt.BlockSize > maxSyncBlockBytes {
		return nil, fmt.Errorf("块大小非法: %d", opt.BlockSize)
	}
	if opt.Workers < 0 {
		return nil, fmt.Errorf("扫描并发度非法: %d", opt.Workers)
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
	ignore, err := loadSyncIgnore(absRoot)
	if err != nil {
		return nil, fmt.Errorf("扫描 %s: %w", absRoot, err)
	}
	type scanCandidate struct {
		path, name string
		size       int64
		mtimeMS    int64
		blockSize  int
	}
	var candidates []scanCandidate
	err = filepath.WalkDir(absRoot, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil // 不跟随、不记录符号链接
		}
		rel, rerr := filepath.Rel(absRoot, p)
		if rerr != nil {
			return rerr
		}
		name := filepath.ToSlash(rel)
		if name == "." {
			return nil
		}
		if name == syncIgnoreFileName {
			return nil // 本地忽略规则不参与同步
		}
		if ignore.ignored(name, d.IsDir()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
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
		candidates = append(candidates, scanCandidate{
			path: p, name: name, size: info.Size(), mtimeMS: info.ModTime().UnixMilli(), blockSize: bs,
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("扫描 %s: %w", absRoot, err)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	workers := opt.Workers
	if workers == 0 {
		workers = runtime.NumCPU()
		if workers > 4 {
			workers = 4
		}
	}
	if workers > 32 {
		workers = 32
	}
	if workers > len(candidates) {
		workers = len(candidates)
	}
	entries := make([]SyncEntry, len(candidates))
	errs := make([]error, len(candidates))
	var next atomic.Int64
	var failed atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		async.GoSafeLabeled("p2p-scan-hash", func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= len(candidates) || failed.Load() {
					return
				}
				c := candidates[i]
				blocks, cerr := ComputeSyncBlocks(c.path, c.blockSize)
				if cerr != nil {
					errs[i] = cerr
					failed.Store(true)
					return
				}
				entries[i] = SyncEntry{
					Name: c.name, Size: c.size, MtimeMS: c.mtimeMS,
					Blocks: blocks, Version: []SyncVersion{{DevicePrefix: prefix, Count: 1}},
				}
			}
		})
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return nil, fmt.Errorf("扫描 %s: %w", absRoot, e)
		}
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
