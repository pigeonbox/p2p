package client

// 目录变更监听（fsnotify，递归目录 + 防抖 + 忽略内部 .sync-part 文件）。
// 作为同步计划的可选触发面：文件变化后尽快触发一轮扫描→同步；周期全扫
// 仍保留兜底（防事件丢失/平台限制）。fsnotify 已在依赖图中（viper 间接
// 依赖），本切片将其提升为直接使用，不新增第三方模块。

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/oekit/concurrency/async"
)

// FolderWatch 目录变更监听句柄。
type FolderWatch struct {
	Changes <-chan struct{} // 防抖后的变更通知（容量 1，非阻塞合并）
	closeFn func() error
}

// Close 停止监听并释放底层 watcher（幂等）。
func (w *FolderWatch) Close() error {
	if w == nil || w.closeFn == nil {
		return nil
	}
	return w.closeFn()
}

func addWatchTree(fw *fsnotify.Watcher, root string) error {
	fi, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("拒绝符号链接目录监听: %s", root)
	}
	if !fi.IsDir() {
		return fmt.Errorf("监听根不是目录: %s", root)
	}
	if err := fw.Add(root); err != nil {
		return fmt.Errorf("监听根目录: %w", err)
	}
	return filepath.WalkDir(root, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return nil // 子目录不可读不阻断既有 watch
		}
		if d.IsDir() && p != root && d.Type()&os.ModeSymlink == 0 {
			if aerr := fw.Add(p); aerr != nil {
				return nil // 单子目录 watch 失败另有父目录/周期兜底
			}
		}
		return nil
	})
}

// WatchFolder 递归监听目录变更；变更事件经 debounce 合并后向 Changes 发出
// 通知（.sync-part 内部临时文件事件忽略；新建子目录自动补 watch）。
func WatchFolder(root string, debounce time.Duration) (*FolderWatch, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("监听根解析: %w", err)
	}
	if debounce <= 0 {
		debounce = 300 * time.Millisecond
	}
	fw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("创建目录监听: %w", err)
	}
	if err := addWatchTree(fw, abs); err != nil {
		_ = fw.Close()
		return nil, err
	}
	changes := make(chan struct{}, 1)
	stop := make(chan struct{})
	var once sync.Once
	async.GoSafeLabeled("p2p-folder-watch", func() {
		var timer *time.Timer
		var timerC <-chan time.Time
		reset := func() {
			if timer == nil {
				timer = time.NewTimer(debounce)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(debounce)
			}
			timerC = timer.C
		}
		for {
			select {
			case <-stop:
				if timer != nil {
					timer.Stop()
				}
				return
			case ev, ok := <-fw.Events:
				if !ok {
					return
				}
				if ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Rename|fsnotify.Remove) == 0 {
					continue
				}
				if strings.HasSuffix(ev.Name, ".sync-part") {
					continue
				}
				// Create 或 Rename 后目标若是目录（新建子目录 / 从外部移入）补递归 watch。
				if ev.Op&(fsnotify.Create|fsnotify.Rename) != 0 {
					if fi, serr := os.Lstat(ev.Name); serr == nil && fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
						_ = addWatchTree(fw, ev.Name)
					}
				}
				reset()
			case _, ok := <-fw.Errors:
				if !ok {
					return
				}
				// 监听错误（如 inotify 队列溢出/事件丢失）不终止：若当前没有
				// 待触发防抖定时器则安排一次尽快全扫；周期全扫仍兜底。用
				// timerC==nil 守卫防错误风暴反复重置饿死触发。
				if timerC == nil {
					reset()
				}
			case <-timerC:
				select {
				case changes <- struct{}{}:
				default:
				}
				timerC = nil
				timer = nil
			}
		}
	})
	closeFn := func() error {
		once.Do(func() {
			close(stop)
			_ = fw.Close()
		})
		return nil
	}
	return &FolderWatch{Changes: changes, closeFn: closeFn}, nil
}
