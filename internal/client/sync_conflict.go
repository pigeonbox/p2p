package client

// Layer B P4 版本向量与冲突解决（引擎级；纯条目合并，不直接操作磁盘）。
//
// 规则（对齐 BEP 语义并明确取舍）：
//   - 版本向量 = map[device_prefix]counter；a 支配 b 当且仅当所有前缀计数 >= 且至少
//     一个 >（BEP dominates）；
//   - 一致/支配：新者胜；同版本但内容不一致 → 显式报错（不静默择一）；
//   - 并发（不可比）：
//       * 双方都删除：按版本规范串确定性择一墓碑，不产生冲突副本；
//       * 删除 vs 修改：**修改胜**（数据不丢，保持文件存在）；
//       * 双方都修改：按版本规范串确定性选 winner，loser 内容保留为冲突副本条目
//         `<name>.sync-conflict-<loser_prefix>-<loser_count>`（重名时追加 -2/-3…）；
//   - 合并结果与入参顺序无关（对称），双方独立执行得到相同合并表与冲突副本名。

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// VersionRelation 版本向量因果关系。
type VersionRelation int

const (
	VersionEqual      VersionRelation = iota
	VersionNewer                      // a 支配 b（a 更新）
	VersionOlder                      // b 支配 a
	VersionConcurrent                 // 不可比（并发修改）
)

// CompareSyncVersions 比较两个版本向量（忽略空/零计数；重复前缀取较大计数）。
func CompareSyncVersions(a, b []SyncVersion) VersionRelation {
	am := map[string]uint64{}
	bm := map[string]uint64{}
	for _, v := range a {
		if v.Count > am[v.DevicePrefix] {
			am[v.DevicePrefix] = v.Count
		}
	}
	for _, v := range b {
		if v.Count > bm[v.DevicePrefix] {
			bm[v.DevicePrefix] = v.Count
		}
	}
	keys := make(map[string]bool, len(am)+len(bm))
	for p := range am {
		keys[p] = true
	}
	for p := range bm {
		keys[p] = true
	}
	aWins, bWins := false, false
	for p := range keys {
		ca, cb := am[p], bm[p]
		if ca > cb {
			aWins = true
		} else if cb > ca {
			bWins = true
		}
	}
	switch {
	case aWins && bWins:
		return VersionConcurrent
	case aWins:
		return VersionNewer
	case bWins:
		return VersionOlder
	default:
		return VersionEqual
	}
}

// IncrementSyncVersion 本地修改：prefix 计数 +1（不存在从 1 起），返回排序新向量。
func IncrementSyncVersion(base []SyncVersion, devicePrefix string) []SyncVersion {
	prefix := strings.ToLower(strings.TrimSpace(devicePrefix))
	m := make(map[string]uint64, len(base)+1)
	for _, v := range base {
		if v.Count > m[v.DevicePrefix] {
			m[v.DevicePrefix] = v.Count
		}
	}
	m[prefix]++
	keys := make([]string, 0, len(m))
	for p := range m {
		keys = append(keys, p)
	}
	sort.Strings(keys)
	out := make([]SyncVersion, 0, len(keys))
	for _, p := range keys {
		out = append(out, SyncVersion{DevicePrefix: p, Count: m[p]})
	}
	return out
}

// CanonicalSyncVersion 版本向量规范串（排序后 `prefix:count,...`，用于确定性 tiebreak）。
func CanonicalSyncVersion(v []SyncVersion) string {
	m := make(map[string]uint64, len(v))
	for _, x := range v {
		if x.Count > m[x.DevicePrefix] {
			m[x.DevicePrefix] = x.Count
		}
	}
	keys := make([]string, 0, len(m))
	for p := range m {
		keys = append(keys, p)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, p := range keys {
		parts = append(parts, p+":"+strconv.FormatUint(m[p], 10))
	}
	return strings.Join(parts, ",")
}

// SyncConflict 冲突解决记录。
type SyncConflict struct {
	BaseName      string        `json:"base_name"`
	ConflictName  string        `json:"conflict_name"`
	WinnerVersion []SyncVersion `json:"winner_version"`
	LoserVersion  []SyncVersion `json:"loser_version"`
}

func syncVersionPrefixCount(v []SyncVersion) (string, uint64) {
	var bestP string
	var bestC uint64
	for _, x := range v {
		if x.Count > bestC || (x.Count == bestC && (bestP == "" || x.DevicePrefix < bestP)) {
			bestP, bestC = x.DevicePrefix, x.Count
		}
	}
	return bestP, bestC
}

func syncConflictName(base string, loserVersion []SyncVersion, existing map[string]bool) string {
	p, c := syncVersionPrefixCount(loserVersion)
	if p == "" {
		p, c = "unknown", 1
	}
	tag := p + "-" + strconv.FormatUint(c, 10)
	baseCandidate := base + ".sync-conflict-" + tag
	cand := baseCandidate
	for i := 2; existing[cand]; i++ {
		cand = baseCandidate + "-" + strconv.Itoa(i)
	}
	return cand
}

func validateMergeEntry(e SyncEntry, requireBlocks bool) error {
	if err := validateSyncEntryName(e.Name); err != nil {
		return err
	}
	if e.Size < 0 || e.MtimeMS < 0 {
		return fmt.Errorf("同步条目 %q 大小/mtime 非法", e.Name)
	}
	if e.Deleted && len(e.Blocks) > 0 {
		return fmt.Errorf("删除墓碑 %q 不应带块表", e.Name)
	}
	if err := validateSyncBlocks(e.Name, e.Size, e.Blocks); err != nil {
		return err
	}
	if err := validateSyncVersions(e.Name, e.Version); err != nil {
		return err
	}
	if len(e.Version) == 0 {
		return fmt.Errorf("同步条目 %q 缺少 version 向量（P4 合并需要版本向量）", e.Name)
	}
	if requireBlocks && !e.Deleted && e.Size > 0 && len(e.Blocks) == 0 {
		return fmt.Errorf("同步条目 %q 缺少块表", e.Name)
	}
	return nil
}

func syncEntryContentEqual(a, b SyncEntry) bool {
	if a.Deleted != b.Deleted || a.Size != b.Size || len(a.Blocks) != len(b.Blocks) {
		return false
	}
	if a.Deleted {
		return true
	}
	for i := range a.Blocks {
		if a.Blocks[i] != b.Blocks[i] {
			return false
		}
	}
	return true
}

// syntheticSyncVersion 为缺少版本向量的旧索引条目生成确定性合成版本
// （基于删除态/大小/块表指纹），让合并协议能处理未经过扫描器的条目：同内容
// 双方合成同一版本；不同内容版本并发 → 进入冲突副本流程。
func syntheticSyncVersion(e SyncEntry) []SyncVersion {
	key := fmt.Sprintf("sync-legacy-v1|%t|%d|%s", e.Deleted, e.Size, syncBlocksFingerprint(e.Blocks))
	sum := sha256.Sum256([]byte(key))
	return []SyncVersion{{DevicePrefix: hex.EncodeToString(sum[:8]), Count: 1}}
}

// MergeSyncEntries 合并两端条目表（P4 版本向量冲突解决，对称/确定性）。
// 输入条目须带 version 向量；输出按 name 排序。并发修改的 loser 会生成冲突副本条目
// （保留 loser 块表与版本，Seq 取合并表最大 Seq 之后递增）。
func MergeSyncEntries(a, b []SyncEntry) ([]SyncEntry, []SyncConflict, error) {
	return mergeSyncEntries(a, b, true)
}

func mergeSyncEntries(a, b []SyncEntry, requireBlocks bool) ([]SyncEntry, []SyncConflict, error) {
	am := make(map[string]SyncEntry, len(a))
	bm := make(map[string]SyncEntry, len(b))
	maxSeq := uint64(0)
	add := func(dst map[string]SyncEntry, list []SyncEntry) error {
		for _, e := range list {
			if err := validateMergeEntry(e, requireBlocks); err != nil {
				return err
			}
			if _, dup := dst[e.Name]; dup {
				return fmt.Errorf("单端合并输入重复条目: %s", e.Name)
			}
			dst[e.Name] = cloneSyncEntry(e)
			if e.Seq > maxSeq {
				maxSeq = e.Seq
			}
		}
		return nil
	}
	if err := add(am, a); err != nil {
		return nil, nil, err
	}
	if err := add(bm, b); err != nil {
		return nil, nil, err
	}
	namesSet := make(map[string]bool, len(am)+len(bm))
	for n := range am {
		namesSet[n] = true
	}
	for n := range bm {
		namesSet[n] = true
	}
	names := make([]string, 0, len(namesSet))
	for n := range namesSet {
		names = append(names, n)
	}
	sort.Strings(names)

	merged := make([]SyncEntry, 0, len(names))
	conflicts := []SyncConflict{}
	for _, name := range names {
		ea, okA := am[name]
		eb, okB := bm[name]
		switch {
		case okA && !okB:
			merged = append(merged, cloneSyncEntry(ea))
			continue
		case !okA && okB:
			merged = append(merged, cloneSyncEntry(eb))
			continue
		}
		rel := CompareSyncVersions(ea.Version, eb.Version)
		switch rel {
		case VersionEqual:
			if !syncEntryContentEqual(ea, eb) {
				return nil, nil, fmt.Errorf("同版本向量但内容不一致: %s", name)
			}
			merged = append(merged, cloneSyncEntry(ea))
		case VersionNewer:
			merged = append(merged, cloneSyncEntry(ea))
		case VersionOlder:
			merged = append(merged, cloneSyncEntry(eb))
		case VersionConcurrent:
			if ea.Deleted && eb.Deleted {
				// 并发删除：确定性择一墓碑
				if CanonicalSyncVersion(ea.Version) >= CanonicalSyncVersion(eb.Version) {
					merged = append(merged, cloneSyncEntry(ea))
				} else {
					merged = append(merged, cloneSyncEntry(eb))
				}
				continue
			}
			if ea.Deleted != eb.Deleted {
				// 删除 vs 修改：修改胜（数据不丢）
				if ea.Deleted {
					merged = append(merged, cloneSyncEntry(eb))
				} else {
					merged = append(merged, cloneSyncEntry(ea))
				}
				continue
			}
			// 双方并发修改：确定性 winner（版本规范串大者；平局按块表串）
			winner, loser := ea, eb
			if CanonicalSyncVersion(ea.Version) < CanonicalSyncVersion(eb.Version) {
				winner, loser = eb, ea
			} else if CanonicalSyncVersion(ea.Version) == CanonicalSyncVersion(eb.Version) {
				if syncBlocksFingerprint(ea.Blocks) < syncBlocksFingerprint(eb.Blocks) {
					winner, loser = eb, ea
				}
			}
			conflictName := syncConflictName(name, loser.Version, namesSet)
			if err := validateSyncEntryName(conflictName); err != nil {
				return nil, nil, fmt.Errorf("冲突副本名非法: %w", err)
			}
			namesSet[conflictName] = true
			maxSeq++
			ce := cloneSyncEntry(loser)
			ce.Name = conflictName
			ce.Seq = maxSeq
			merged = append(merged, cloneSyncEntry(winner), ce)
			conflicts = append(conflicts, SyncConflict{
				BaseName: name, ConflictName: conflictName,
				WinnerVersion: cloneSyncVersions(winner.Version),
				LoserVersion:  cloneSyncVersions(loser.Version),
			})
		}
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i].Name < merged[j].Name })
	sort.Slice(conflicts, func(i, j int) bool { return conflicts[i].BaseName < conflicts[j].BaseName })
	return merged, conflicts, nil
}

func syncBlocksFingerprint(blocks []SyncBlock) string {
	var b strings.Builder
	for _, x := range blocks {
		b.WriteString(strconv.FormatInt(x.Offset, 10))
		b.WriteByte(':')
		b.WriteString(strconv.FormatInt(x.Size, 10))
		b.WriteByte(':')
		b.WriteString(x.SHA256)
		b.WriteByte(';')
	}
	return b.String()
}
