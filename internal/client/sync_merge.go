package client

// 版本向量合并与冲突副本文件层物化（P2/P3/P4 接线）。
//
// 同步子协议 sv2 的每文件夹合并步骤：
//   1) 双方各自发送完整本地索引快照（entries 含 version/blocks）；
//   2) 双方用同一确定性函数 mergeSyncFolder(local, remote) 计算合并索引
//      （MergeSyncEntries 对称合并 + 冲突副本条目 + 规范化 index_id/seq）；
//   3) 每端得到本地物化计划：本地为 loser 的并发修改把原文件复制为
//      <name>.sync-conflict-<prefix>-<count>；合并后墓碑对应的本地旧文件删除；
//   4) 物化完成后应用合并索引；随后 P3 块交换补齐 winner/冲突副本内容。
//
// 合并是确定性的：两端输入顺序相反但输出 index_id/entries/冲突副本名一致；
// 同版本不同内容显式报错（不静默择一）。

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// SyncLocalCopy 本地冲突副本物化动作（From 原文件 → To 冲突副本路径，相对 root）。
// Size/Blocks 为本地扫描时该条目的期望内容指纹：应用前复核本地文件未被
// 并发修改，防「扫描后本地改文件 → 冲突复制/墓碑删除丢新数据」。
type SyncLocalCopy struct {
	From   string      `json:"from"`
	To     string      `json:"to"`
	Size   int64       `json:"size,omitempty"`
	Blocks []SyncBlock `json:"blocks,omitempty"`
}

// SyncLocalDelete 墓碑传播删除动作 + 扫描时期望内容指纹（应用前复核）。
type SyncLocalDelete struct {
	Name   string      `json:"name"`
	Size   int64       `json:"size,omitempty"`
	Blocks []SyncBlock `json:"blocks,omitempty"`
}

// SyncFolderConflictPlan 单文件夹合并后的本地物化计划（每端各自计算）。
type SyncFolderConflictPlan struct {
	FolderID     string            `json:"folder_id"`
	Conflicts    []SyncConflict    `json:"conflicts,omitempty"`
	LocalCopies  []SyncLocalCopy   `json:"local_copies,omitempty"`
	LocalDeletes []SyncLocalDelete `json:"local_deletes,omitempty"`
}

func mergedSyncIndexID(localID, remoteID string, localEmpty, remoteEmpty bool) string {
	if localEmpty && remoteEmpty {
		if localID <= remoteID {
			return localID
		}
		return remoteID
	}
	if localEmpty {
		return remoteID
	}
	if remoteEmpty {
		return localID
	}
	if localID == remoteID {
		return localID
	}
	a, b := localID, remoteID
	if b < a {
		a, b = b, a
	}
	// 复用 wire.DeriveKey 风格会引入密钥语义；这里用 sha256 派生 64-bit id。
	return mergeIndexIDHash(a, b)
}

// mergeSyncFolder 合并本地/远端索引状态，返回规范化的合并索引（条目按 name
// 排序且 Seq=1..N）与本端物化计划。local/remote 顺序不影响结果。
func mergeSyncFolder(folderID, localID string, localSeq uint64, localEntries []SyncEntry,
	remoteID string, remoteSeq uint64, remoteEntries []SyncEntry) (string, []SyncEntry, *SyncFolderConflictPlan, error) {
	localEmpty := len(localEntries) == 0 && localSeq == 0
	remoteEmpty := len(remoteEntries) == 0 && remoteSeq == 0

	normalize := func(list []SyncEntry) ([]SyncEntry, map[string]SyncEntry, error) {
		out := make([]SyncEntry, len(list))
		byName := make(map[string]SyncEntry, len(list))
		for i, e := range list {
			ne := cloneSyncEntry(e)
			if len(ne.Version) == 0 {
				ne.Version = syntheticSyncVersion(ne)
			}
			out[i] = ne
			byName[ne.Name] = ne
		}
		return out, byName, nil
	}
	localNorm, localByName, err := normalize(localEntries)
	if err != nil {
		return "", nil, nil, err
	}
	remoteNorm, _, err := normalize(remoteEntries)
	if err != nil {
		return "", nil, nil, err
	}
	merged, conflicts, err := mergeSyncEntries(localNorm, remoteNorm, false)
	if err != nil {
		return "", nil, nil, fmt.Errorf("合并索引: %w", err)
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i].Name < merged[j].Name })
	for i := range merged {
		merged[i].Seq = uint64(i + 1)
		merged[i] = cloneSyncEntry(merged[i])
	}
	plan := &SyncFolderConflictPlan{FolderID: folderID, Conflicts: conflicts}
	for _, c := range conflicts {
		le, ok := localByName[c.BaseName]
		if !ok {
			continue
		}
		if CompareSyncVersions(le.Version, c.LoserVersion) == VersionEqual {
			plan.LocalCopies = append(plan.LocalCopies, SyncLocalCopy{
				From: c.BaseName, To: c.ConflictName,
				Size: le.Size, Blocks: cloneSyncBlocks(le.Blocks),
			})
		}
	}
	for _, e := range merged {
		if !e.Deleted {
			continue
		}
		if old, ok := localByName[e.Name]; ok && !old.Deleted {
			plan.LocalDeletes = append(plan.LocalDeletes, SyncLocalDelete{
				Name: e.Name, Size: old.Size, Blocks: cloneSyncBlocks(old.Blocks),
			})
		}
	}
	sort.Slice(plan.LocalCopies, func(i, j int) bool { return plan.LocalCopies[i].From < plan.LocalCopies[j].From })
	sort.Slice(plan.LocalDeletes, func(i, j int) bool { return plan.LocalDeletes[i].Name < plan.LocalDeletes[j].Name })
	if len(merged) > maxSyncEntries {
		return "", nil, nil, fmt.Errorf("合并后条目 %d 超上限 %d", len(merged), maxSyncEntries)
	}
	mergedID := mergedSyncIndexID(localID, remoteID, localEmpty, remoteEmpty)
	return mergedID, merged, plan, nil
}

// verifyLocalFileMatches 校验本地文件仍与扫描时内容指纹一致（普通文件、
// 大小一致、块表哈希无缺失）。用于物化冲突副本/墓碑删除前的 TOCTOU 防护。
func verifyLocalFileMatches(path, name string, size int64, blocks []SyncBlock) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("文件缺失: %w", err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("拒绝符号链接: %s", name)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("非普通文件: %s", name)
	}
	if fi.Size() != size {
		return fmt.Errorf("大小已变化（扫描 %d，当前 %d）", size, fi.Size())
	}
	if len(blocks) > 0 {
		missing, err := inspectMissingBlocks(path, blocks)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			return fmt.Errorf("内容已变化（%d 块不匹配）", len(missing))
		}
	}
	return nil
}

// materializeSyncConflictPlan 在块交换前物化本地冲突/删除动作：
//   - LocalCopies：本地旧文件即 loser 内容 → 原子复制到确定性冲突副本路径
//     （先 copy 到 .sync-part 再改名；拒绝符号链接/越界路径）；
//   - LocalDeletes：合并墓碑且本地旧文件存在 → 删除普通文件（拒符号链接）。
func materializeSyncConflictPlan(root string, plan *SyncFolderConflictPlan) error {
	if plan == nil || root == "" {
		return nil
	}
	if fi, err := os.Stat(root); err != nil || !fi.IsDir() {
		return fmt.Errorf("冲突物化根目录不可用: %s", root)
	}
	// 扫描后本地文件可能已被用户修改：物化/删除均先复验扫描时期望指纹，
	// 不一致则 fail-closed 返回错误（不丢新数据，重新扫描后下一轮按新版本合并）。
	verify := func(target, name string, size int64, blocks []SyncBlock) error {
		return verifyLocalFileMatches(target, name, size, blocks)
	}
	for _, cp := range plan.LocalCopies {
		src, err := syncTargetPath(root, cp.From)
		if err != nil {
			return fmt.Errorf("冲突副本源路径: %w", err)
		}
		dst, err := syncTargetPath(root, cp.To)
		if err != nil {
			return fmt.Errorf("冲突副本目标路径: %w", err)
		}
		if err := verify(src, cp.From, cp.Size, cp.Blocks); err != nil {
			return fmt.Errorf("本地文件在扫描后已修改，拒绝物化冲突副本 %s: %w（请重新扫描同步）", cp.From, err)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return fmt.Errorf("冲突副本目录: %w", err)
		}
		part := dst + ".sync-part"
		_ = os.Remove(part)
		if err := copyLocalFile(src, part); err != nil {
			_ = os.Remove(part)
			return fmt.Errorf("物化冲突副本 %s: %w", cp.To, err)
		}
		if err := replaceLocalFile(part, dst); err != nil {
			_ = os.Remove(part)
			return fmt.Errorf("落盘冲突副本 %s: %w", cp.To, err)
		}
	}
	for _, del := range plan.LocalDeletes {
		target, err := syncTargetPath(root, del.Name)
		if err != nil {
			return fmt.Errorf("删除同步路径: %w", err)
		}
		if _, err := os.Lstat(target); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("检查同步删除 %s: %w", del.Name, err)
		}
		if err := verify(target, del.Name, del.Size, del.Blocks); err != nil {
			return fmt.Errorf("本地文件在扫描后已修改，拒绝按墓碑删除 %s: %w（请重新扫描同步）", del.Name, err)
		}
		if err := os.Remove(target); err != nil {
			return fmt.Errorf("删除同步文件 %s: %w", del.Name, err)
		}
		_ = os.Remove(target + ".sync-part")
	}

	return nil
}

func mergeIndexIDHash(a, b string) string {
	sum := sha256.Sum256([]byte("sync-merge-index/v1:" + a + ":" + b))
	return hex.EncodeToString(sum[:8])
}
