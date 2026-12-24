package main

// 上传前磁盘剩余空间保护（学 Aellus batchSpaceBudget/available_unix 思路）：
// 浏览器上传暂存与分享/收件落盘默认都在接收目录（同一卷），NAS/路由器/小磁盘
// 上大文件可能把卷写满导致系统异常。按 Content-Length 预估并在写盘前预留
// 64MiB 余量；未知 Content-Length 或拿不到剩余空间时不阻断（保持旧行为）。
import (
	"fmt"
	"os"
)

const uploadDiskReserve = 64 << 20 // 64MiB 保留余量

// checkDiskSpace 纯函数：free 为可用字节（<=0 表示未知/不检查）。
func checkDiskSpace(free, need int64) error {
	if need <= 0 || free <= 0 {
		return nil
	}
	if free < need+uploadDiskReserve {
		return fmt.Errorf("磁盘剩余空间不足: 需要约 %d 字节（含保留 %d），当前可用 %d", need+uploadDiskReserve, int64(uploadDiskReserve), free)
	}
	return nil
}

// (s *Server) freeSpace 取目录所在卷可用字节；测试可用 s.diskFree 注入。
func (s *Server) freeSpace(dir string) (int64, error) {
	if s != nil && s.diskFree != nil {
		return s.diskFree(dir)
	}
	return diskFreeBytes(dir)
}

// ensureUploadSpace 对上传目录做写前空间检查；拿到 Content-Length 才检查。
func (s *Server) ensureUploadSpace(dir string, contentLength int64) error {
	if contentLength <= 0 {
		return nil
	}
	free, err := s.freeSpace(dir)
	if err != nil || free <= 0 {
		return nil // 无法获取空间时不阻断（与旧行为一致）
	}
	return checkDiskSpace(free, contentLength)
}

// uploadSpaceDir 返回上传暂存所在卷：优先接收目录（与生产一致），未配置则系统临时目录。
func (s *Server) uploadSpaceDir() string {
	if s != nil && s.outDir != "" {
		return s.outDir
	}
	return os.TempDir()
}
