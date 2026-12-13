package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pigeonbox/p2p/internal/client"
)

// TestPairRequestJSONShortID pair_request 事件形态锁（p2p#90 / A4）：
// 旧字段 from/name 原样保留（旧消费者解析不受影响）+ 新增 short_id，
// 值与 client.ShortNodeID 同源（= 与 p2pcweb 屏显、人读行逐字同串）。
func TestPairRequestJSONShortID(t *testing.T) {
	jsonOut = true
	t.Cleanup(func() { jsonOut = false })

	id := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	got := captureStdout(t, func() {
		if !pairCallbacks(true, false).OnRequest(client.PairRequestView{NodeID: id, Name: "NAS"}) {
			t.Fatal("jsonOut 路径应直接接受（语义经事件上抛）")
		}
	})
	line := strings.TrimSpace(got)
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatalf("pair_request 非单行合法 JSON: %q (%v)", line, err)
	}
	if m["event"] != "pair_request" {
		t.Fatalf("event 字段漂移: %v", m["event"])
	}
	// 旧字段原样（向后兼容硬要求）
	if m["from"] != id {
		t.Fatalf("from 应为完整 node_id 原样: %v", m["from"])
	}
	if m["name"] != "NAS" {
		t.Fatalf("name 字段漂移: %v", m["name"])
	}
	// 新增字段与算法单源一致，且与 client 向量锁交叉（01234567… → 01234567W）
	if m["short_id"] != client.ShortNodeID(id) {
		t.Fatalf("short_id 应等于 client.ShortNodeID(from): %v vs %v", m["short_id"], client.ShortNodeID(id))
	}
	if m["short_id"] != "01234567W" {
		t.Fatalf("short_id 向量漂移: %v", m["short_id"])
	}
}

// TestShortNodeIDHumanLine 人读行形态锁：短串进「（…）」位（既有模板不变，
// 换的只是短串内容——8 位裸前缀 → 8+校验位）。
func TestShortNodeIDHumanLine(t *testing.T) {
	jsonOut = false
	got := captureStdout(t, func() {
		// autoAccept 文本路径打「已自动接受」行
		pairCallbacks(true, false).OnRequest(client.PairRequestView{
			NodeID: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
			Name:   "NAS",
		})
	})
	if !strings.Contains(got, "（deadbeefS…）") {
		t.Fatalf("人读行应含短 ID+校验位（deadbeefS…）: %q", got)
	}
}
