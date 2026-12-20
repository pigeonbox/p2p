package client

// 本地文件锁（跨进程互斥，针对同一台设备上的多个 p2pc/CLI/p2pc-web 进程）：
// O_CREATE|O_EXCL 原子建锁 + 持有者心跳刷新 mtime + 陈旧锁原子 rename 回收。
// 不引入新依赖；用于同步会话对端锁（F4）与审计日志追加锁（F5）。

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
)

type localFileLock struct {
	path  string
	token string
	stop  chan struct{}
	done  chan struct{}
	once  sync.Once
}

func localLockToken() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b)
}

// acquireLocalFileLock 获取本地互斥锁。wait 为等待上限，stale 为无心跳
// 陈旧锁判定阈值（持有者心跳间隔取 min(10s, stale/4)）。
func acquireLocalFileLock(path string, wait, stale time.Duration) (*localFileLock, error) {
	if wait <= 0 {
		wait = time.Second
	}
	if stale <= 0 {
		stale = 30 * time.Second
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("创建锁目录: %w", err)
	}
	deadline := time.Now().Add(wait)
	for {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			token := localLockToken()
			_, werr := f.WriteString(fmt.Sprintf("%d %s\n", os.Getpid(), token))
			cerr := f.Close()
			if werr != nil || cerr != nil {
				_ = os.Remove(path)
				if werr != nil {
					return nil, fmt.Errorf("写锁文件: %w", werr)
				}
				return nil, fmt.Errorf("关闭锁文件: %w", cerr)
			}
			l := &localFileLock{
				path: path, token: token,
				stop: make(chan struct{}), done: make(chan struct{}),
			}
			hb := stale / 4
			if hb > 10*time.Second {
				hb = 10 * time.Second
			}
			if hb < 20*time.Millisecond {
				hb = 20 * time.Millisecond
			}
			async.GoSafeLabeled("p2p-local-lock-heartbeat", func() {
				defer close(l.done)
				ticker := time.NewTicker(hb)
				defer ticker.Stop()
				for {
					select {
					case <-l.stop:
						return
					case now := <-ticker.C:
						_ = os.Chtimes(l.path, now, now)
					}
				}
			})
			return l, nil
		}
		if !os.IsExist(err) {
			return nil, fmt.Errorf("创建锁文件: %w", err)
		}
		// 陈旧锁：rename 走原子摘除，避免多个等待者并发误删新锁。
		if fi, serr := os.Stat(path); serr == nil && time.Since(fi.ModTime()) > stale {
			tmp := fmt.Sprintf("%s.stale.%d.%d", path, os.Getpid(), time.Now().UnixNano())
			if rerr := os.Rename(path, tmp); rerr == nil {
				_ = os.Remove(tmp)
			}
			continue
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("本地锁等待超时: %s", filepath.Base(path))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// release 停止心跳并仅当锁文件仍由本持有者写入时删除（幂等）。
func (l *localFileLock) release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		close(l.stop)
		<-l.done
		if b, err := os.ReadFile(l.path); err == nil && strings.Contains(string(b), l.token) {
			_ = os.Remove(l.path)
		}
	})
}
