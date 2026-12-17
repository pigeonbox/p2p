package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/pigeonbox/p2p/internal/client"
)

func TestFindDevice(t *testing.T) {
	dir := t.TempDir()
	st, err := client.OpenDeviceStore(filepath.Join(dir, "devices.json"))
	if err != nil {
		t.Fatal(err)
	}
	idA := strings.Repeat("a", 64)
	idB := strings.Repeat("b", 64)
	if _, err := st.Trust(idA, "NAS", make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	// 完整 node_id
	rec, err := findDevice(st, idA)
	if err != nil || rec.NodeID != idA {
		t.Fatalf("完整 id 查询失败: rec=%+v err=%v", rec, err)
	}
	// 前缀
	rec, err = findDevice(st, "aaaaaa")
	if err != nil || rec.NodeID != idA {
		t.Fatalf("前缀查询失败: rec=%+v err=%v", rec, err)
	}
	// 短 ID（A4 口径）
	rec, err = findDevice(st, client.ShortNodeID(idA))
	if err != nil || rec.NodeID != idA {
		t.Fatalf("短 ID 查询失败: rec=%+v err=%v", rec, err)
	}
	// 未登记的完整 node_id：返回合成记录（revoke 可落墓碑）
	rec, err = findDevice(st, idB)
	if err != nil || rec.NodeID != idB {
		t.Fatalf("未登记完整 id 应可定位: rec=%+v err=%v", rec, err)
	}
	// 无命中 / 空参数
	if _, err := findDevice(st, "zzzz"); err == nil {
		t.Fatal("无命中前缀应报错")
	}
	if _, err := findDevice(st, ""); err == nil {
		t.Fatal("空参数应报错")
	}
}
