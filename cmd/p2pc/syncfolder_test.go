package main

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

// TestRunSyncFolderLoopSchedulingAndErrors 周期循环：单周期错误上报后继续
// 下一周期；ctx 取消后触发 onStop 并返回已执行周期数。
func TestRunSyncFolderLoopSchedulingAndErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cycles []int
	var errs []string
	stopped := 0
	n := runSyncFolderLoop(ctx, 5*time.Millisecond, func(cycle int) error {
		cycles = append(cycles, cycle)
		if cycle == 1 {
			return errors.New("transient boom")
		}
		if cycle == 2 {
			cancel()
		}
		return nil
	}, func(_ int, err error) {
		errs = append(errs, err.Error())
	}, func(c int) {
		stopped = c
	})
	if n != 2 || stopped != 2 {
		t.Fatalf("周期计数异常: n=%d stopped=%d", n, stopped)
	}
	if !reflect.DeepEqual(cycles, []int{1, 2}) {
		t.Fatalf("cycles=%v", cycles)
	}
	if !reflect.DeepEqual(errs, []string{"transient boom"}) {
		t.Fatalf("errs=%v", errs)
	}
}

// TestRunSyncFolderLoopStopsOnPreCanceledContext 已取消 ctx 仍执行一个周期
// （调用方通常先检查 ctx；这里钉住循环不空转死锁）并立即停止。
func TestRunSyncFolderLoopStopsOnPreCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	runs := 0
	stopped := 0
	n := runSyncFolderLoop(ctx, time.Hour, func(int) error {
		runs++
		return nil
	}, nil, func(c int) { stopped = c })
	if runs != 1 || n != 1 || stopped != 1 {
		t.Fatalf("已取消 ctx 应立即停止: runs=%d n=%d stopped=%d", runs, n, stopped)
	}
}

// TestFormatSyncHumanStats 人读统计行含冲突副本与块压缩节省字节。
func TestFormatSyncHumanStats(t *testing.T) {
	line := formatSyncHumanStats(client.SyncFolderTransferStats{
		FilesUpdated: 2, BytesReceived: 1000, BytesServed: 500,
		WireBytesReceived: 400, WireBytesServed: 500, Conflicts: 3,
	})
	for _, want := range []string{"拉取: 2 文件 / 1000 字节", "提供: 500 字节", "冲突副本: 3", "块压缩节省: 600 字节"} {
		if !strings.Contains(line, want) {
			t.Fatalf("统计行缺 %q: %s", want, line)
		}
	}
	plain := formatSyncHumanStats(client.SyncFolderTransferStats{
		FilesUpdated: 1, BytesReceived: 100, BytesServed: 50, WireBytesReceived: 100, WireBytesServed: 50,
	})
	if strings.Contains(plain, "冲突") || strings.Contains(plain, "压缩") {
		t.Fatalf("无冲突/无压缩不应附加: %s", plain)
	}
}
