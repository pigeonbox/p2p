package client

// 同步索引只读摘要（CLI sync-plan list / p2pc-web 同步面板共用）。
// 与 OpenFolderIndex 的差异：索引文件缺失时返回零值摘要（不生成随机
// index_id、不落盘），供只读展示面安全读取。

import (
	"os"
	"strings"
	"time"
)

// SyncFolderIndexSummary 单文件夹同步索引只读摘要。
type SyncFolderIndexSummary struct {
	IndexID    string `json:"index_id,omitempty"`
	Seq        uint64 `json:"seq"`
	Entries    int    `json:"entries"`
	Tombstones int    `json:"tombstones"`
	Conflicts  int    `json:"conflicts"`
	Modified   string `json:"modified,omitempty"`
	Error      string `json:"error,omitempty"`
}

// SummarizeSyncFolderIndex 读取 folder 索引摘要；索引不存在返回零值（无错误），
// 损坏/高版本/非法 folder_id 在 Error 中返回可读原因（不阻断调用方展示其它计划）。
func SummarizeSyncFolderIndex(devicesPath, folderID string) SyncFolderIndexSummary {
	var sum SyncFolderIndexSummary
	fid, err := normalizeSyncFolderID(folderID)
	if err != nil {
		sum.Error = err.Error()
		return sum
	}
	path := SyncIndexPath(devicesPath, fid)
	fi, serr := os.Stat(path)
	if serr != nil {
		if os.IsNotExist(serr) {
			return sum
		}
		sum.Error = serr.Error()
		return sum
	}
	sum.Modified = fi.ModTime().UTC().Format(time.RFC3339)
	idx, oerr := OpenFolderIndex(devicesPath, fid)
	if oerr != nil {
		sum.Error = oerr.Error()
		return sum
	}
	sum.IndexID = idx.IndexID()
	sum.Seq = idx.Seq()
	for _, e := range idx.Snapshot() {
		if e.Deleted {
			sum.Tombstones++
			continue
		}
		sum.Entries++
		if strings.Contains(e.Name, ".sync-conflict-") {
			sum.Conflicts++
		}
	}
	return sum
}
