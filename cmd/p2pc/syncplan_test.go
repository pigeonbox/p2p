package main

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

func TestSyncPlanCLIAddListRemove(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	keyPath := filepath.Join(dir, "node.key")
	root := filepath.Join(dir, "root")
	if _, err := client.LocalNodeID(keyPath); err != nil {
		t.Fatal(err)
	}
	peerID := strings.Repeat("b", 64)
	dst, err := client.OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Trust(peerID, "NAS", make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	folderID := strings.Repeat("ab", 16)

	out := captureStdout(t, func() {
		syncPlanCmd([]string{"add", "--peer", client.ShortNodeID(peerID), "--folder-id", folderID,
			"--root", root, "--interval", "15s", "--watch", "--devices", devPath, "--key", keyPath, "--json"})
	})
	var addDoc struct {
		Plan syncPlanJSON `json:"plan"`
		Path string       `json:"path"`
	}
	if err := json.Unmarshal([]byte(out), &addDoc); err != nil {
		t.Fatalf("add --json 非 JSON: %v\n%s", err, out)
	}
	wantRoot, _ := filepath.Abs(root)
	if addDoc.Path != client.SyncPlanPath(devPath) || addDoc.Plan.FolderID != folderID ||
		addDoc.Plan.PeerNodeID != peerID || addDoc.Plan.Root != wantRoot ||
		addDoc.Plan.Interval != "15s" || !addDoc.Plan.Watch {
		t.Fatalf("add 输出异常: %+v", addDoc)
	}

	out = captureStdout(t, func() {
		syncPlanCmd([]string{"list", "--devices", devPath, "--key", keyPath, "--json"})
	})
	var listDoc struct {
		Path  string         `json:"path"`
		Plans []syncPlanJSON `json:"plans"`
	}
	if err := json.Unmarshal([]byte(out), &listDoc); err != nil {
		t.Fatalf("list --json 非 JSON: %v\n%s", err, out)
	}
	if len(listDoc.Plans) != 1 || listDoc.Plans[0].FolderID != folderID ||
		listDoc.Plans[0].PeerState != client.DeviceStateTrusted || listDoc.Plans[0].Index.Entries != 0 {
		t.Fatalf("list 输出异常: %+v", listDoc)
	}

	out = captureStdout(t, func() {
		syncPlanCmd([]string{"remove", folderID[:8], "--devices", devPath, "--key", keyPath, "--json"})
	})
	var rmDoc struct {
		Removed bool         `json:"removed"`
		Plan    syncPlanJSON `json:"plan"`
	}
	if err := json.Unmarshal([]byte(out), &rmDoc); err != nil || !rmDoc.Removed || rmDoc.Plan.FolderID != folderID {
		t.Fatalf("remove 输出异常: %+v err=%v\n%s", rmDoc, err, out)
	}
	if jsonOut {
		t.Fatal("syncPlanCmd 返回后应恢复 jsonOut=false")
	}
}

func TestRunSyncPlansIndependentLoopsAndErrors(t *testing.T) {
	fidA := strings.Repeat("aa", 16)
	fidB := strings.Repeat("bb", 16)
	plans := []client.SyncPlan{
		{FolderID: fidA, PeerNodeID: strings.Repeat("1", 64), Root: "/tmp/a", Interval: "20ms"},
		{FolderID: fidB, PeerNodeID: strings.Repeat("2", 64), Root: "/tmp/b", Interval: "20ms"},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	counts := map[string]int{}
	errs, stops := 0, 0
	runSyncPlans(ctx, plans, func(p client.SyncPlan, n int) error {
		mu.Lock()
		counts[p.FolderID]++
		if p.FolderID == fidA && counts[p.FolderID] == 1 {
			mu.Unlock()
			return errors.New("transient boom")
		}
		if counts[fidA] >= 2 && counts[fidB] >= 2 {
			mu.Unlock()
			cancel()
			return nil
		}
		mu.Unlock()
		return nil
	}, nil,
		func(client.SyncPlan, int, error) { mu.Lock(); errs++; mu.Unlock() },
		func(client.SyncPlan, int) { mu.Lock(); stops++; mu.Unlock() },
	)
	mu.Lock()
	defer mu.Unlock()
	if counts[fidA] < 2 || counts[fidB] < 2 || errs != 1 || stops != 2 {
		t.Fatalf("多计划循环异常: counts=%v errs=%d stops=%d", counts, errs, stops)
	}
}

func TestRunSyncPlansWatchTrigger(t *testing.T) {
	fid := strings.Repeat("cc", 16)
	plan := client.SyncPlan{FolderID: fid, PeerNodeID: strings.Repeat("3", 64), Root: "/tmp/c", Interval: "1h"}
	tr := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := make(chan int, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runSyncPlans(ctx, []client.SyncPlan{plan}, func(_ client.SyncPlan, n int) error {
			ran <- n
			return nil
		}, map[string]<-chan struct{}{fid: tr}, nil, nil)
	}()
	waitRun := func(want int) {
		t.Helper()
		select {
		case got := <-ran:
			if got != want {
				t.Fatalf("周期=%d want %d", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("等待周期 %d 超时", want)
		}
	}
	waitRun(1)
	tr <- struct{}{}
	waitRun(2)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ctx 取消后调度循环未退出")
	}
}
