//go:build !windows

package main

import "syscall"

// diskFreeBytes 返回路径所在文件系统对普通用户可用的字节数。
func diskFreeBytes(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}
