package main

// 上传暂存目录与唯一文件名（学 Aellus：临时文件放保存/接收目录内隐藏子目录，
// 同盘、不占 /tmp（NAS/路由器上常是 tmpfs 或小分区）；隐藏目录拒符号链接；
// 启动清理陈旧暂存；重复文件名自动加序号避免静默覆盖丢数据）。

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	uploadTmpDirName  = ".p2pcweb-tmp"
	uploadTmpStaleAge = 24 * time.Hour
	maxUploadFiles    = 1000
)

// uploadTempBase 返回接收目录下的隐藏暂存根（不存在则创建 0700）；
// 拒绝符号链接/非目录。outDir 为空（单测 Server 字面量）时返回空，让
// newUploadTempDir 回退系统临时目录保持既有测试语义。
func (s *Server) uploadTempBase() (string, error) {
	if strings.TrimSpace(s.outDir) == "" {
		return "", nil
	}
	base := filepath.Join(s.outDir, uploadTmpDirName)
	if fi, err := os.Lstat(base); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			return "", fmt.Errorf("上传暂存目录异常（非普通目录或符号链接）: %s", base)
		}
		return base, nil
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("检查上传暂存目录: %w", err)
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		return "", fmt.Errorf("创建上传暂存目录: %w", err)
	}
	return base, nil
}

func (s *Server) newUploadTempDir(prefix string) (string, error) {
	base, err := s.uploadTempBase()
	if err != nil {
		return "", err
	}
	if base == "" {
		return os.MkdirTemp("", prefix)
	}
	return os.MkdirTemp(base, prefix)
}

// cleanupStaleUploadTemps 清理 outDir/.p2pcweb-tmp 下 mtime 早于 maxAge 的陈旧项
// （进程异常退出/取消后残留的暂存目录），返回清理数量。
func cleanupStaleUploadTemps(outDir string, maxAge time.Duration) int {
	if strings.TrimSpace(outDir) == "" {
		return 0
	}
	base := filepath.Join(outDir, uploadTmpDirName)
	entries, err := os.ReadDir(base)
	if err != nil {
		return 0
	}
	now := time.Now()
	removed := 0
	for _, en := range entries {
		info, ierr := en.Info()
		if ierr != nil {
			continue
		}
		if now.Sub(info.ModTime()) < maxAge {
			continue
		}
		if os.RemoveAll(filepath.Join(base, en.Name())) == nil {
			removed++
		}
	}
	return removed
}

// uniqueUploadName 在 dir 内为 base 选一个不冲突的名字（base、stem_1.ext…）。
func uniqueUploadName(dir, base string) string {
	pick := func(name string) bool {
		_, err := os.Lstat(filepath.Join(dir, name))
		return os.IsNotExist(err)
	}
	if pick(base) {
		return base
	}
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	for i := 1; i <= 9999; i++ {
		cand := fmt.Sprintf("%s_%d%s", stem, i, ext)
		if pick(cand) {
			return cand
		}
	}
	return fmt.Sprintf("%s_%d%s", stem, time.Now().UnixNano(), ext)
}
