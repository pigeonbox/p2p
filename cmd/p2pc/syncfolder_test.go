package main

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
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
