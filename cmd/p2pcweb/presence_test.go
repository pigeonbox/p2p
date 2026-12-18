package main

import (
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/beacon"
	"github.com/pigeonbox/p2p/internal/client"
)

// TestPresenceServiceDiscovery 近场 presence 监听：注入 presence 公告 → 记录
// 对端；自身公告被忽略；TTL 到期清理；Stop 清空且幂等。
func TestPresenceServiceDiscovery(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "node.key")
	peerKey := filepath.Join(dir, "peer.key")
	if _, err := client.LocalNodeID(keyPath); err != nil {
		t.Fatal(err)
	}
	peerID, err := client.LocalNodeID(peerKey)
	if err != nil {
		t.Fatal(err)
	}
	selfID, _ := client.LocalNodeID(keyPath)
	port := freeUDPPort(t)
	svc := newPresenceService(keyPath, port, 50*time.Millisecond, 300*time.Millisecond)
	if svc.Enabled() || len(svc.Nearby()) != 0 {
		t.Fatal("未 Start 应关闭且无近场对端")
	}
	if err := svc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer svc.Stop()
	if err := svc.Start(); err != nil {
		t.Fatalf("幂等 Start: %v", err)
	}
	if !svc.Enabled() {
		t.Fatal("Start 后应 enabled")
	}

	// 从外部套接字向 presence 端口注入公告（模拟同网段对端）。
	conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	broadcast := func(nodeID string) {
		ann := beacon.Announce{
			NodeID: nodeID, Kind: beacon.KindPresence, Value: "-", TCPPort: 0,
			Nonce: beacon.NewNonce(), Instance: beacon.NewInstance(),
		}
		if _, err := conn.Write(beacon.Encode(ann)); err != nil {
			t.Errorf("注入公告失败: %v", err)
		}
	}
	// 自身公告必须被忽略；非法 node_id 也必须被忽略。
	broadcast(selfID)
	broadcast("not-a-node")
	broadcast(peerID)

	deadline := time.Now().Add(3 * time.Second)
	for {
		nb := svc.Nearby()
		if len(nb) == 1 && nb[0].NodeID == peerID {
			if nb[0].IP == "" || nb[0].LastSeen.IsZero() {
				t.Fatalf("近场对端字段不完整: %+v", nb[0])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("未在期限内发现注入对端: %+v", nb)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// TTL 过期（不再注入）：自动清理。
	deadline = time.Now().Add(2 * time.Second)
	for len(svc.Nearby()) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("TTL 过期后对端仍在: %+v", svc.Nearby())
		}
		time.Sleep(30 * time.Millisecond)
	}

	svc.Stop()
	if svc.Enabled() || len(svc.Nearby()) != 0 {
		t.Fatal("Stop 后应关闭并清空")
	}
	svc.Stop() // 幂等
}
