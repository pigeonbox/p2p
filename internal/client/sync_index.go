package client

// Layer B P2 同步索引存储（wire v6 同步子协议 v0，docs/WIRE-V6-SYNC-DESIGN-DRAFT.md §4）。
//
// 每个共享文件夹一份 JSON 索引（随 P1 设备表目录下的 sync/<folder_id>.json）：
//   - version=1；folder_id=16B hex(32 字符)；index_id=64bit hex(16 字符)；seq 单文件夹
//     单调递增；entries 以 name 为键（含 deleted 墓碑）。
//   - 0600、临时文件+fsync+rename 原子写；损坏/高版本 fail-closed。
//   - P2 只做索引交换（条目 name/size/mtime_ms/deleted/seq）；块哈希/版本向量/冲突
//     副本归 P3/P4。

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

const (
	syncIndexFileVersion = 1
	syncFolderIDHexLen   = 32
	syncIndexIDHexLen    = 16
	maxSyncEntryNameLen  = 4096
	// P3 块交换上限：单块 ≤16MiB；单文件块数 ≤2000（<2000 规则）。
	maxSyncBlockBytes     = 16 << 20
	maxSyncBlocksPerEntry = 2000
	// P4 版本向量：64-bit 设备前缀（16 hex）+ 计数；单文件向量条目上限。
	syncDevicePrefixHexLen = 16
	maxSyncVersionEntries  = 256
)

// 限额/分片目标为变量（沿用 transfer.go 的测试可注入风格；包内顺序测试无并发改写）。
var (
	maxSyncEntries     = 100000
	maxSyncTotalBytes  = 64 << 20
	syncFragmentTarget = 512 << 10
)

// SyncBlock 文件块描述（P3）：offset 起 size 字节，sha256 为小写 hex。
type SyncBlock struct {
	Offset int64  `json:"offset"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// SyncVersion 版本向量条目（P4）：64-bit 设备前缀（node_id 前 16 hex）+ 计数。
type SyncVersion struct {
	DevicePrefix string `json:"device_prefix"`
	Count        uint64 `json:"count"`
}

// SyncEntry 同步索引条目（JSON 字段与设计稿 §4.2 对齐；Blocks 为可选块表，
// Version 为可选版本向量）。
type SyncEntry struct {
	Name    string        `json:"name"`
	Size    int64         `json:"size"`
	MtimeMS int64         `json:"mtime_ms"`
	Deleted bool          `json:"deleted,omitempty"`
	Seq     uint64        `json:"seq"`
	Blocks  []SyncBlock   `json:"blocks,omitempty"`
	Version []SyncVersion `json:"version,omitempty"`
}

func cloneSyncBlocks(blocks []SyncBlock) []SyncBlock {
	if len(blocks) == 0 {
		return nil
	}
	out := make([]SyncBlock, len(blocks))
	copy(out, blocks)
	return out
}

func cloneSyncVersions(v []SyncVersion) []SyncVersion {
	if len(v) == 0 {
		return nil
	}
	out := make([]SyncVersion, len(v))
	copy(out, v)
	return out
}

func cloneSyncEntry(e SyncEntry) SyncEntry {
	e.Blocks = cloneSyncBlocks(e.Blocks)
	e.Version = cloneSyncVersions(e.Version)
	return e
}

type syncIndexFile struct {
	Version  int         `json:"version"`
	FolderID string      `json:"folder_id"`
	IndexID  string      `json:"index_id"`
	Seq      uint64      `json:"seq"`
	Entries  []SyncEntry `json:"entries"`
}

// FolderIndex 单文件夹本地索引（内存 map + 原子落盘）。
type FolderIndex struct {
	path     string
	folderID string
	mu       sync.Mutex
	indexID  string
	seq      uint64
	entries  map[string]SyncEntry
}

func normalizeSyncFolderID(id string) (string, error) {
	id = strings.ToLower(strings.TrimSpace(id))
	if !isHexString(id, syncFolderIDHexLen) {
		return "", fmt.Errorf("folder_id 须为 %d 位 hex", syncFolderIDHexLen)
	}
	return id, nil
}

func normalizeSyncIndexID(id string) (string, error) {
	id = strings.ToLower(strings.TrimSpace(id))
	if !isHexString(id, syncIndexIDHexLen) {
		return "", fmt.Errorf("index_id 须为 %d 位 hex", syncIndexIDHexLen)
	}
	return id, nil
}

func isHexString(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func newSyncIndexID() (string, error) {
	var b [syncIndexIDHexLen / 2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("生成 index_id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// validateSyncEntryName 同步条目相对路径校验：沿用 sanitizeRel 口径并拒绝
// 控制字符/反斜杠/非规范化路径（"./a"、"a/../b" 等）。
func validateSyncEntryName(name string) error {
	if name == "" {
		return fmt.Errorf("同步条目名称为空")
	}
	if len(name) > maxSyncEntryNameLen {
		return fmt.Errorf("同步条目名称过长(%d 字节)", len(name))
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("同步条目名称非合法 UTF-8")
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("同步条目名称含控制字符: %q", name)
		}
	}
	if strings.ContainsRune(name, '\\') {
		return fmt.Errorf("同步条目名称含反斜杠: %q", name)
	}
	clean, err := sanitizeRel(name)
	if err != nil {
		return err
	}
	if clean != name {
		return fmt.Errorf("同步条目名称未规范化: %q (clean=%q)", name, clean)
	}
	return nil
}

// validateSyncBlocks 校验块表（若提供）：连续覆盖 [0,size)、sha256 小写 hex、
// 单块 ≤16MiB、块数 ≤2000；blocks 为空表示条目未带块表（块交换阶段跳过）。
func validateSyncBlocks(name string, size int64, blocks []SyncBlock) error {
	if len(blocks) == 0 {
		return nil
	}
	if len(blocks) > maxSyncBlocksPerEntry {
		return fmt.Errorf("同步条目 %q 块数 %d > 上限 %d", name, len(blocks), maxSyncBlocksPerEntry)
	}
	if size == 0 {
		return fmt.Errorf("同步条目 %q 大小 0 却带 %d 块", name, len(blocks))
	}
	var off int64
	for i, b := range blocks {
		if b.Size <= 0 || b.Size > maxSyncBlockBytes {
			return fmt.Errorf("同步条目 %q 第 %d 块大小非法: %d", name, i, b.Size)
		}
		if b.Offset != off {
			return fmt.Errorf("同步条目 %q 第 %d 块 offset=%d 不连续(期望 %d)", name, i, b.Offset, off)
		}
		if !isHexString(b.SHA256, 64) {
			return fmt.Errorf("同步条目 %q 第 %d 块 sha256 非法", name, i)
		}
		off += b.Size
	}
	if off != size {
		return fmt.Errorf("同步条目 %q 块表覆盖 %d ≠ 文件大小 %d", name, off, size)
	}
	return nil
}

// validateSyncVersions 校验版本向量（可选）：device_prefix 16 位小写 hex、
// count>0、按前缀严格升序且无重复；上限 256 个设备。
func validateSyncVersions(name string, versions []SyncVersion) error {
	if len(versions) == 0 {
		return nil
	}
	if len(versions) > maxSyncVersionEntries {
		return fmt.Errorf("同步条目 %q 版本向量过长: %d > %d", name, len(versions), maxSyncVersionEntries)
	}
	prev := ""
	for i, v := range versions {
		if !isHexString(v.DevicePrefix, syncDevicePrefixHexLen) {
			return fmt.Errorf("同步条目 %q 第 %d 个版本 device_prefix 非法: %q", name, i, v.DevicePrefix)
		}
		if v.Count == 0 {
			return fmt.Errorf("同步条目 %q 第 %d 个版本 count=0", name, i)
		}
		if i > 0 && v.DevicePrefix <= prev {
			return fmt.Errorf("同步条目 %q 版本向量未严格升序/重复: %q", name, v.DevicePrefix)
		}
		prev = v.DevicePrefix
	}
	return nil
}

func validateSyncEntry(e SyncEntry, seqTo uint64) error {
	if err := validateSyncEntryName(e.Name); err != nil {
		return err
	}
	if e.Size < 0 || e.MtimeMS < 0 {
		return fmt.Errorf("同步条目 %q 大小/mtime 非法: size=%d mtime=%d", e.Name, e.Size, e.MtimeMS)
	}
	if e.Seq == 0 || e.Seq > seqTo {
		return fmt.Errorf("同步条目 %q seq 越界: seq=%d seq_to=%d", e.Name, e.Seq, seqTo)
	}
	if e.Deleted && len(e.Blocks) > 0 {
		return fmt.Errorf("删除墓碑 %q 不应带块表", e.Name)
	}
	if err := validateSyncBlocks(e.Name, e.Size, e.Blocks); err != nil {
		return err
	}
	return validateSyncVersions(e.Name, e.Version)
}

// SyncIndexPath 索引文件路径：与 devices.json 同目录下 sync/<folder_id>.json。
func SyncIndexPath(devicesPath, folderID string) string {
	if strings.TrimSpace(devicesPath) == "" {
		devicesPath = ResolveDeviceStorePath("")
	}
	return filepath.Join(filepath.Dir(devicesPath), "sync", strings.ToLower(folderID)+".json")
}

// OpenFolderIndex 打开/新建文件夹索引。文件缺失返回空索引（随机 index_id，
// 首次写入/采纳对端快照时落盘）；损坏/高版本/重复条目/非法路径 fail-closed。
func OpenFolderIndex(devicesPath, folderID string) (*FolderIndex, error) {
	fid, err := normalizeSyncFolderID(folderID)
	if err != nil {
		return nil, err
	}
	path := SyncIndexPath(devicesPath, fid)
	f := &FolderIndex{path: path, folderID: fid, entries: map[string]SyncEntry{}}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			id, ierr := newSyncIndexID()
			if ierr != nil {
				return nil, ierr
			}
			f.indexID = id
			return f, nil
		}
		return nil, fmt.Errorf("读取同步索引: %w", err)
	}
	if strings.TrimSpace(string(b)) == "" {
		return nil, fmt.Errorf("同步索引文件为空(损坏): %s", path)
	}
	var sf syncIndexFile
	if err := json.Unmarshal(b, &sf); err != nil {
		return nil, fmt.Errorf("同步索引 JSON 非法: %w", err)
	}
	if sf.Version == 0 {
		return nil, fmt.Errorf("同步索引缺少 version 字段")
	}
	if sf.Version > syncIndexFileVersion {
		return nil, fmt.Errorf("同步索引版本 %d 高于本端支持 %d（请升级）", sf.Version, syncIndexFileVersion)
	}
	fileFID, err := normalizeSyncFolderID(sf.FolderID)
	if err != nil || fileFID != fid {
		return nil, fmt.Errorf("同步索引 folder_id 不符: %q", sf.FolderID)
	}
	iid, err := normalizeSyncIndexID(sf.IndexID)
	if err != nil {
		return nil, fmt.Errorf("同步索引 index_id 非法: %w", err)
	}
	f.indexID = iid
	f.seq = sf.Seq
	for _, e := range sf.Entries {
		if err := validateSyncEntry(e, sf.Seq); err != nil {
			return nil, fmt.Errorf("同步索引条目非法: %w", err)
		}
		if _, dup := f.entries[e.Name]; dup {
			return nil, fmt.Errorf("同步索引重复条目: %s", e.Name)
		}
		f.entries[e.Name] = cloneSyncEntry(e)
	}
	return f, nil
}

// Digest 返回索引状态确定性摘要（folder_id/index_id/seq + 按 name 排序的
// entries，含 blocks/version 的 SHA-256）。用于 sv2 Hello 可选的无变化快速
// 路径：双方摘要相同即跳过索引快照交换（块修复仍由 P3 阶段按本地文件缺失/
// 损坏块执行）。旧端不发送 digest 时自然回退到完整合并交换。
func (f *FolderIndex) Digest() string {
	if f == nil {
		return ""
	}
	iid, seq, entries := f.state()
	state := struct {
		V        int         `json:"v"`
		FolderID string      `json:"folder_id"`
		IndexID  string      `json:"index_id"`
		Seq      uint64      `json:"seq"`
		Entries  []SyncEntry `json:"entries"`
	}{V: 1, FolderID: f.folderID, IndexID: iid, Seq: seq, Entries: entries}
	b, err := json.Marshal(state)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Path 索引文件路径。
func (f *FolderIndex) Path() string { return f.path }

// FolderID 文件夹 ID。
func (f *FolderIndex) FolderID() string { return f.folderID }

// IndexID 当前索引身份（重建索引换新）。
func (f *FolderIndex) IndexID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.indexID
}

// Seq 当前最大 seq。
func (f *FolderIndex) Seq() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq
}

// Empty 索引是否为空（无条目且 seq=0）。
func (f *FolderIndex) Empty() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq == 0 && len(f.entries) == 0
}

// Snapshot 返回按 name 排序的条目拷贝。
func (f *FolderIndex) Snapshot() []SyncEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapshotLocked()
}

func (f *FolderIndex) snapshotLocked() []SyncEntry {
	out := make([]SyncEntry, 0, len(f.entries))
	for _, e := range f.entries {
		out = append(out, cloneSyncEntry(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (f *FolderIndex) stateLocked() (indexID string, seq uint64, entries []SyncEntry) {
	return f.indexID, f.seq, f.snapshotLocked()
}

func (f *FolderIndex) state() (string, uint64, []SyncEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stateLocked()
}

// saveLocked 原子落盘（0600 临时文件 + fsync + rename）。
func (f *FolderIndex) saveLocked() error {
	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建同步索引目录: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".sync-index-*.tmp")
	if err != nil {
		return fmt.Errorf("创建同步索引临时文件: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("同步索引权限: %w", err)
	}
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(syncIndexFile{
		Version: syncIndexFileVersion, FolderID: f.folderID, IndexID: f.indexID,
		Seq: f.seq, Entries: f.snapshotLocked(),
	}); err != nil {
		cleanup()
		return fmt.Errorf("编码同步索引: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("同步索引落盘: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("同步索引关闭: %w", err)
	}
	if err := os.Rename(tmpName, f.path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("同步索引替换: %w", err)
	}
	return nil
}

// Get 取单条目。
func (f *FolderIndex) Get(name string) (SyncEntry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.entries[name]
	if !ok {
		return SyncEntry{}, false
	}
	return cloneSyncEntry(e), true
}

// Upsert 记录文件条目（同值重复调用幂等不涨 seq）。返回条目（含新 seq）。
func (f *FolderIndex) Upsert(name string, size, mtimeMS int64) (SyncEntry, error) {
	return f.UpsertWithBlocks(name, size, mtimeMS, nil)
}

// UpsertWithBlocks 记录文件条目 + 块表（同值幂等；空 blocks 表示不带块表）。
func (f *FolderIndex) UpsertWithBlocks(name string, size, mtimeMS int64, blocks []SyncBlock) (SyncEntry, error) {
	if err := validateSyncEntryName(name); err != nil {
		return SyncEntry{}, err
	}
	if size < 0 || mtimeMS < 0 {
		return SyncEntry{}, fmt.Errorf("条目大小/mtime 非法: size=%d mtime=%d", size, mtimeMS)
	}
	if err := validateSyncBlocks(name, size, blocks); err != nil {
		return SyncEntry{}, err
	}
	blocks = cloneSyncBlocks(blocks)
	f.mu.Lock()
	defer f.mu.Unlock()
	if old, ok := f.entries[name]; ok && !old.Deleted && old.Size == size && old.MtimeMS == mtimeMS && slices.Equal(old.Blocks, blocks) {
		return cloneSyncEntry(old), nil
	}
	old, had := f.entries[name]
	oldSeq := f.seq
	var ver []SyncVersion
	if had {
		ver = cloneSyncVersions(old.Version) // Upsert API 不改变版本向量（扫描器写入走 UpdateFromScan）
	}
	rec := SyncEntry{Name: name, Size: size, MtimeMS: mtimeMS, Seq: oldSeq + 1, Blocks: blocks, Version: ver}
	f.entries[name] = rec
	f.seq = oldSeq + 1
	if err := f.saveLocked(); err != nil {
		f.seq = oldSeq
		if had {
			f.entries[name] = old
		} else {
			delete(f.entries, name)
		}
		return SyncEntry{}, err
	}
	return cloneSyncEntry(rec), nil
}

// Delete 记录删除墓碑（不存在也落墓碑；已墓碑幂等）。
func (f *FolderIndex) Delete(name string) (SyncEntry, error) {
	if err := validateSyncEntryName(name); err != nil {
		return SyncEntry{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if old, ok := f.entries[name]; ok && old.Deleted {
		return old, nil
	}
	old, had := f.entries[name]
	oldSeq := f.seq
	rec := SyncEntry{Name: name, Deleted: true, Seq: oldSeq + 1}
	f.entries[name] = rec
	f.seq = oldSeq + 1
	if err := f.saveLocked(); err != nil {
		f.seq = oldSeq
		if had {
			f.entries[name] = old
		} else {
			delete(f.entries, name)
		}
		return SyncEntry{}, err
	}
	return rec, nil
}

// Rename 本地改名：旧名墓碑 + 新名条目（同一原子落盘，seq 连续 +2）。
func (f *FolderIndex) Rename(oldName, newName string, size, mtimeMS int64) ([]SyncEntry, error) {
	if err := validateSyncEntryName(oldName); err != nil {
		return nil, err
	}
	if err := validateSyncEntryName(newName); err != nil {
		return nil, err
	}
	if oldName == newName {
		e, err := f.Upsert(newName, size, mtimeMS)
		if err != nil {
			return nil, err
		}
		return []SyncEntry{e}, nil
	}
	if size < 0 || mtimeMS < 0 {
		return nil, fmt.Errorf("条目大小/mtime 非法: size=%d mtime=%d", size, mtimeMS)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	oldA, hadA := f.entries[oldName]
	oldB, hadB := f.entries[newName]
	oldSeq := f.seq
	tomb := SyncEntry{Name: oldName, Deleted: true, Seq: oldSeq + 1}
	rec := SyncEntry{Name: newName, Size: size, MtimeMS: mtimeMS, Seq: oldSeq + 2}
	f.entries[oldName] = tomb
	f.entries[newName] = rec
	f.seq = oldSeq + 2
	if err := f.saveLocked(); err != nil {
		f.seq = oldSeq
		if hadA {
			f.entries[oldName] = oldA
		} else {
			delete(f.entries, oldName)
		}
		if hadB {
			f.entries[newName] = oldB
		} else {
			delete(f.entries, newName)
		}
		return nil, err
	}
	return []SyncEntry{tomb, rec}, nil
}

// PutBatch 批量记录本地条目（用于扫描/测试；每个条目递增 seq，单次原子落盘）。
// 输入条目的 Seq 被忽略；Deleted=true 的条目按其字段落墓碑。
func (f *FolderIndex) PutBatch(entries []SyncEntry) error {
	if len(entries) == 0 {
		return nil
	}
	for _, e := range entries {
		if err := validateSyncEntryName(e.Name); err != nil {
			return err
		}
		if e.Size < 0 || e.MtimeMS < 0 {
			return fmt.Errorf("条目 %q 大小/mtime 非法: size=%d mtime=%d", e.Name, e.Size, e.MtimeMS)
		}
		if e.Deleted {
			if len(e.Blocks) > 0 {
				return fmt.Errorf("删除墓碑 %q 不应带块表", e.Name)
			}
		} else if err := validateSyncBlocks(e.Name, e.Size, e.Blocks); err != nil {
			return err
		}
		if err := validateSyncVersions(e.Name, e.Version); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	oldEntries := make(map[string]SyncEntry, len(f.entries))
	for k, v := range f.entries {
		oldEntries[k] = v
	}
	baseSeq := f.seq
	next := baseSeq
	for _, e := range entries {
		next++
		e.Seq = next
		if e.Deleted {
			e.Size = 0
			e.MtimeMS = 0
			e.Blocks = nil
		} else {
			e.Blocks = cloneSyncBlocks(e.Blocks)
		}
		e.Version = cloneSyncVersions(e.Version)
		f.entries[e.Name] = e
	}
	f.seq = next
	if err := f.saveLocked(); err != nil {
		f.entries = oldEntries
		f.seq = baseSeq
		return err
	}
	return nil
}

// applyFullLocked 应用全量快照：空索引采纳对端 index_id；同 index_id 且
// seq_to>=本地 seq 时以快照替换；非空异 index_id/快照回退拒绝。
func (f *FolderIndex) applyFull(indexID string, seqTo uint64, entries []SyncEntry) error {
	iid, err := normalizeSyncIndexID(indexID)
	if err != nil {
		return err
	}
	newMap := make(map[string]SyncEntry, len(entries))
	for _, e := range entries {
		if err := validateSyncEntry(e, seqTo); err != nil {
			return err
		}
		if _, dup := newMap[e.Name]; dup {
			return fmt.Errorf("全量快照重复条目: %s", e.Name)
		}
		newMap[e.Name] = cloneSyncEntry(e)
	}
	if seqTo == 0 && len(newMap) > 0 {
		return fmt.Errorf("全量快照 seq_to=0 但含 %d 条条目", len(newMap))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	isEmpty := len(f.entries) == 0 && f.seq == 0
	if !isEmpty {
		if f.indexID != iid {
			return fmt.Errorf("index_id 失配: 本地 %s 对端 %s", f.indexID, iid)
		}
		if seqTo < f.seq {
			return fmt.Errorf("全量快照回退: 本地 seq=%d 快照 seq_to=%d", f.seq, seqTo)
		}
	}
	oldIndexID, oldSeq, oldMap := f.indexID, f.seq, f.entries
	f.indexID, f.seq, f.entries = iid, seqTo, newMap
	if err := f.saveLocked(); err != nil {
		f.indexID, f.seq, f.entries = oldIndexID, oldSeq, oldMap
		return err
	}
	return nil
}

// applyMerged 应用合并后的完整索引（版本向量合并协议）：条目 Seq 已由调用方
// 规范化为 1..N（与 seqTo=N 一致），校验后原子替换；失败回滚。
func (f *FolderIndex) applyMerged(indexID string, entries []SyncEntry) error {
	iid, err := normalizeSyncIndexID(indexID)
	if err != nil {
		return err
	}
	seqTo := uint64(len(entries))
	newMap := make(map[string]SyncEntry, len(entries))
	for _, e := range entries {
		if err := validateSyncEntry(e, seqTo); err != nil {
			return err
		}
		if _, dup := newMap[e.Name]; dup {
			return fmt.Errorf("合并索引重复条目: %s", e.Name)
		}
		newMap[e.Name] = cloneSyncEntry(e)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	oldIndexID, oldSeq, oldMap := f.indexID, f.seq, f.entries
	f.indexID, f.seq, f.entries = iid, seqTo, newMap
	if err := f.saveLocked(); err != nil {
		f.indexID, f.seq, f.entries = oldIndexID, oldSeq, oldMap
		return err
	}
	return nil
}

// applyUpdate 应用增量：要求 index_id 相同且 base_seq==本地 seq；条目 seq 必须
// 落在 (base_seq, seq_to] 且 name 唯一；落盘失败回滚。
func (f *FolderIndex) applyUpdate(indexID string, baseSeq, seqTo uint64, entries []SyncEntry) error {
	iid, err := normalizeSyncIndexID(indexID)
	if err != nil {
		return err
	}
	if seqTo < baseSeq {
		return fmt.Errorf("增量 seq_to(%d) < base_seq(%d)", seqTo, baseSeq)
	}
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		if e.Seq <= baseSeq || e.Seq > seqTo {
			return fmt.Errorf("增量条目 %q seq=%d 越界 base=%d seq_to=%d", e.Name, e.Seq, baseSeq, seqTo)
		}
		if err := validateSyncEntry(e, seqTo); err != nil {
			return err
		}
		if seen[e.Name] {
			return fmt.Errorf("增量重复条目: %s", e.Name)
		}
		seen[e.Name] = true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.indexID != iid {
		return fmt.Errorf("index_id 失配: 本地 %s 对端 %s", f.indexID, iid)
	}
	if baseSeq != f.seq {
		return fmt.Errorf("base_seq 失配: 本地 seq=%d base=%d", f.seq, baseSeq)
	}
	oldEntries := make(map[string]SyncEntry, len(f.entries))
	for k, v := range f.entries {
		oldEntries[k] = v
	}
	oldSeq := f.seq
	for _, e := range entries {
		f.entries[e.Name] = cloneSyncEntry(e)
	}
	f.seq = seqTo
	if err := f.saveLocked(); err != nil {
		f.entries = oldEntries
		f.seq = oldSeq
		return err
	}
	return nil
}
