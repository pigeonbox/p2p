package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pigeonbox/p2p/internal/client"
)

// TestPairRequestEventShortID Event 序列化锁（p2p#90 / A4）：
// pair_request 带 short_id（服务端 client.ShortNodeID 下发，与敲门方 CLI 同串）；
// 无值时 omitempty 不出现（旧前端按缺字段回退 slice(0,8)，不受影响）。
func TestPairRequestEventShortID(t *testing.T) {
	id := "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
	b, err := json.Marshal(Event{Type: "pair_request", From: id, Name: "NAS", ShortID: client.ShortNodeID(id)})
	if err != nil {
		t.Fatalf("marshal 失败: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("事件非合法 JSON: %s (%v)", b, err)
	}
	if m["short_id"] != "deadbeefS" {
		t.Fatalf("short_id 漂移（应与 client 向量锁同值）: %v", m["short_id"])
	}
	if m["from"] != id || m["name"] != "NAS" {
		t.Fatalf("旧字段漂移: %v", m)
	}

	// 无值省略：旧消费者（缺 short_id 的前端）解析面不变
	b2, err := json.Marshal(Event{Type: "pair_request", From: id, Name: "NAS"})
	if err != nil {
		t.Fatalf("marshal 失败: %v", err)
	}
	if strings.Contains(string(b2), "short_id") {
		t.Fatalf("ShortID 空时应 omitempty: %s", b2)
	}
}
