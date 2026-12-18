package main

// 近场 presence（opt-in，默认关；Layer B P1 R2 扩 scope）：
//   - 显式开启后，定期在局域网广播 fcb-beacon-v1 kind=presence（value="-",
//     tcp_port=0，**零口令/码材料**；独立 UDP 端口 41028，避免常驻监听占用
//     配对窗口的 41027 挡住 LAN 配对兜底）；
//   - 同时监听同端口 presence 公告，记录 node_id/IP/last_seen 供「我的设备」
//     页展示；只展示、不自动建立连接、不自动信任/接受；
//   - 关闭即停发停听并清空近场快照；缺省（未开启）零发包、零监听。

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"

	"github.com/pigeonbox/p2p/internal/beacon"
	"github.com/pigeonbox/p2p/internal/client"
)

const (
	defaultPresenceInterval = 10 * time.Second
	defaultPresenceTTL      = 35 * time.Second
)

type presencePeer struct {
	NodeID   string
	IP       string
	Instance string
	LastSeen time.Time
}

type presenceService struct {
	nodeKeyPath string
	port        int
	interval    time.Duration
	ttl         time.Duration

	lifeMu sync.Mutex // 串行 Start/Stop（HTTP 并发切换安全）
	mu     sync.Mutex
	// guarded by mu:
	enabled bool
	selfID  string
	cancel  context.CancelFunc
	peers   map[string]presencePeer
	wg      sync.WaitGroup
}

func newPresenceService(nodeKeyPath string, port int, interval, ttl time.Duration) *presenceService {
	if port <= 0 {
		port = beacon.DefaultPresencePort
	}
	if interval <= 0 {
		interval = defaultPresenceInterval
	}
	if ttl <= 0 {
		ttl = defaultPresenceTTL
	}
	return &presenceService{
		nodeKeyPath: nodeKeyPath,
		port:        port,
		interval:    interval,
		ttl:         ttl,
	}
}

func (p *presenceService) Port() int {
	if p == nil {
		return 0
	}
	return p.port
}

func (p *presenceService) Enabled() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.enabled
}

// Start 开启 presence（幂等）：加载/生成本机节点身份 → 起广播器 + 监听器。
func (p *presenceService) Start() error {
	if p == nil {
		return nil
	}
	p.lifeMu.Lock()
	defer p.lifeMu.Unlock()
	p.mu.Lock()
	if p.enabled {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()

	selfID, err := client.LocalNodeID(p.nodeKeyPath)
	if err != nil {
		return err
	}
	ann := beacon.Announce{
		NodeID:   selfID,
		Kind:     beacon.KindPresence,
		Value:    "-", // 零码材料（设计稿 §3）
		TCPPort:  0,   // presence 无拨入监听
		Nonce:    beacon.NewNonce(),
		Instance: beacon.NewInstance(),
	}
	b, err := beacon.NewBroadcaster(p.port, ann, p.interval)
	if err != nil {
		return err
	}
	l, err := beacon.NewListener(p.port)
	if err != nil {
		_ = b.Close()
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	p.mu.Lock()
	p.enabled = true
	p.selfID = selfID
	p.cancel = cancel
	p.peers = make(map[string]presencePeer)
	p.mu.Unlock()

	p.wg.Add(2)
	async.GoSafeLabeled("p2pcweb-presence-broadcast", func() {
		defer p.wg.Done()
		b.Run(ctx)
		_ = b.Close()
	})
	async.GoSafeLabeled("p2pcweb-presence-listen", func() {
		defer p.wg.Done()
		defer func() { _ = l.Close() }()
		p.listen(ctx, l, selfID)
	})
	return nil
}

// Stop 关闭 presence（幂等）：取消广播/监听并清空近场快照。
func (p *presenceService) Stop() {
	if p == nil {
		return
	}
	p.lifeMu.Lock()
	defer p.lifeMu.Unlock()
	p.mu.Lock()
	cancel := p.cancel
	p.cancel = nil
	p.enabled = false
	p.selfID = ""
	p.peers = nil
	p.mu.Unlock()
	if cancel != nil {
		cancel()
		p.wg.Wait()
	}
}

func (p *presenceService) listen(ctx context.Context, l *beacon.Listener, selfID string) {
	filter := func(a beacon.Announce) bool {
		if a.Kind != beacon.KindPresence || a.Value != "-" {
			return false
		}
		id := strings.ToLower(strings.TrimSpace(a.NodeID))
		return id != selfID && client.IsValidNodeID(id)
	}
	for {
		ann, err := l.Wait(ctx, filter)
		if err != nil {
			return
		}
		id := strings.ToLower(strings.TrimSpace(ann.NodeID))
		ip := ""
		if ann.SrcIP != nil {
			ip = ann.SrcIP.String()
		}
		now := time.Now().UTC()
		p.mu.Lock()
		if !p.enabled {
			p.mu.Unlock()
			return
		}
		p.pruneLocked(now)
		p.peers[id] = presencePeer{NodeID: id, IP: ip, Instance: ann.Instance, LastSeen: now}
		p.mu.Unlock()
	}
}

func (p *presenceService) pruneLocked(now time.Time) {
	for id, pr := range p.peers {
		if now.Sub(pr.LastSeen) > p.ttl {
			delete(p.peers, id)
		}
	}
}

// Nearby 返回未过期的近场对端快照（按 node_id 排序；未开启返回空）。
func (p *presenceService) Nearby() []presencePeer {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.enabled {
		return nil
	}
	p.pruneLocked(time.Now().UTC())
	out := make([]presencePeer, 0, len(p.peers))
	for _, pr := range p.peers {
		out = append(out, pr)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}
