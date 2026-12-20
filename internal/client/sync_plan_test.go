package client

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSyncPlanStoreCRUDAndPersistence(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	st, err := OpenSyncPlanStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Path() != SyncPlanPath(devPath) || len(st.List()) != 0 {
		t.Fatalf("初始状态异常: path=%s plans=%v", st.Path(), st.List())
	}
	root := filepath.Join(dir, "root")
	peerA := testNodeID("plan-a")
	peerB := testNodeID("plan-b")
	fidA := strings.Repeat("aa", 16)
	fidB := strings.Repeat("bb", 16)

	pA, err := st.Add(SyncPlan{FolderID: fidA, PeerNodeID: peerA, Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if pA.Interval != "30s" || pA.Root != root || pA.FolderID != fidA {
		t.Fatalf("默认规范化异常: %+v", pA)
	}
	if _, err := st.Add(SyncPlan{FolderID: fidA, PeerNodeID: peerA, Root: root}); err == nil {
		t.Fatal("重复 folder_id 应拒")
	}
	if _, err := st.Add(SyncPlan{FolderID: "bad", PeerNodeID: peerA, Root: root}); err == nil {
		t.Fatal("非法 folder_id 应拒")
	}
	if _, err := st.Add(SyncPlan{FolderID: fidB, PeerNodeID: "bad", Root: root}); err == nil {
		t.Fatal("非法 peer_node_id 应拒")
	}
	if _, err := st.Add(SyncPlan{FolderID: fidB, PeerNodeID: peerB, Root: root, Interval: "0s"}); err == nil {
		t.Fatal("interval<=0 应拒")
	}
	pB, err := st.Add(SyncPlan{FolderID: fidB, PeerNodeID: peerB, Root: root, Interval: "2m", Watch: true})
	if err != nil || pB.Watch != true || pB.Interval != "2m0s" {
		t.Fatalf("添加 B 异常: %+v err=%v", pB, err)
	}

	// 重新打开：持久化 + 排序 + 0600
	st2, err := OpenSyncPlanStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	list := st2.List()
	if len(list) != 2 || list[0].FolderID != fidA || list[1].FolderID != fidB || !list[1].Watch {
		t.Fatalf("重开计划不符: %+v", list)
	}
	fi, err := os.Stat(SyncPlanPath(devPath))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("计划文件权限异常: %v err=%v", fi, err)
	}

	// 前缀移除：命中多个应报错；唯一前缀成功
	// 构造前缀冲突：fidA/fidB 不同首字符，用 "a" 唯一命中 A
	if _, _, err := st2.Remove(""); err == nil {
		t.Fatal("空 ref 应拒")
	}
	removed, ok, err := st2.Remove("aa")
	if err != nil || !ok || removed.FolderID != fidA {
		t.Fatalf("前缀移除异常: %+v ok=%v err=%v", removed, ok, err)
	}
	if _, ok, err := st2.Remove(fidA); err != nil || ok {
		t.Fatalf("重复移除应不存在: ok=%v err=%v", ok, err)
	}
	st3, err := OpenSyncPlanStore(devPath)
	if err != nil || len(st3.List()) != 1 || st3.List()[0].FolderID != fidB {
		t.Fatalf("移除后持久化异常: %+v err=%v", st3.List(), err)
	}
}

func TestSyncPlanStoreFailClosed(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	path := SyncPlanPath(devPath)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	cases := map[string]string{
		"empty":   "",
		"broken":  "{broken",
		"novers":  `{"plans":[]}`,
		"highver": `{"version":99,"plans":[]}`,
		"dup":     `{"version":1,"plans":[{"folder_id":"` + strings.Repeat("aa", 16) + `","peer_node_id":"` + testNodeID("dup") + `","root":"/tmp/a","interval":"30s"},{"folder_id":"` + strings.Repeat("aa", 16) + `","peer_node_id":"` + testNodeID("dup") + `","root":"/tmp/b","interval":"30s"}]}`,
		"badpeer": `{"version":1,"plans":[{"folder_id":"` + strings.Repeat("aa", 16) + `","peer_node_id":"bad","root":"/tmp/a","interval":"30s"}]}`,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenSyncPlanStore(devPath); err == nil {
				t.Fatalf("%s 应 fail-closed", name)
			}
		})
	}
	// badpeer 残留应继续 fail-closed
	if _, err := OpenSyncPlanStore(devPath); err == nil {
		t.Fatal("badpeer 残留应报错")
	}
}

func TestSyncPlanIntervalDuration(t *testing.T) {
	p := SyncPlan{FolderID: "x", Interval: "15s"}
	if d, err := p.IntervalDuration(); err != nil || d.String() != "15s" {
		t.Fatalf("IntervalDuration: %v err=%v", d, err)
	}
	for _, bad := range []string{"", "0s", "-1s", "bad"} {
		if _, err := (SyncPlan{Interval: bad}).IntervalDuration(); err == nil {
			t.Fatalf("interval=%q 应拒", bad)
		}
	}
}
