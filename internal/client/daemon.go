package client

// daemon.go — Layer B P1 常驻守护地基（#93）。
//
// 本切片职责（P2 的同步会话将挂在此层之上）：
//   - 维持节点注册租约：周期续租（修复 F4：一次性会话无续租路径）；
//   - 断网/注册中心不可达：指数退避重试、恢复后自动重连（验收：断网后自动重连）；
//   - 设备表心跳：每心跳重读 devices.json，更新撤销/信任快照（撤销设备在
//     1 个心跳周期内反映到 IsRevoked/IsTrusted；TOCTOU 由原子文件+快照保证）；
//   - 审计：daemon_started / daemon_reconnected / daemon_stopped。

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// DaemonEvent 守护生命周期事件（CLI --json 转 NDJSON；OnEvent 可选）。
type DaemonEvent struct {
	Event     string `json:"event"` // daemon_starting|daemon_started|daemon_reconnecting|daemon_reconnected|daemon_stopped
	NodeID    string `json:"node_id,omitempty"`
	ShortID   string `json:"short_id,omitempty"`
	Heartbeat string `json:"heartbeat,omitempty"`
	LeaseTTL  string `json:"lease_ttl,omitempty"`
	Backoff   string `json:"backoff,omitempty"`
	Err       string `json:"err,omitempty"`
}

// DaemonOptions 常驻守护参数（零值自动补缺省）。
type DaemonOptions struct {
	Name        string
	LeaseTTL    time.Duration // 注册租约 TTL（缺省 1h）
	Heartbeat   time.Duration // 心跳/续租/设备表重读间隔（缺省 30s，≤ LeaseTTL/2）
	BackoffBase time.Duration // 失败重试初始退避（缺省 1s）
	BackoffMax  time.Duration // 退避上限（缺省 1m）
	OnEvent     func(DaemonEvent)
}

// Daemon 常驻守护（P1 设备表/租约；P2 同步会话在 Run 上扩展）。
type Daemon struct {
	client      *Client
	opt         DaemonOptions
	devicesPath string

	mu      sync.RWMutex
	revoked map[string]bool
	trusted map[string]bool

	heartbeats atomic.Int64
}

// NewDaemon 构建设备守护：加载设备表（损坏 fail-closed）、初始化节点身份。
func NewDaemon(opt Options, dop DaemonOptions) (*Daemon, error) {
	if opt.Registry == "" {
		return nil, fmt.Errorf("registry 地址必填")
	}
	// #167：与 client.New 同式——设备表显式时 key 随其同目录，身份随状态走。
	opt.NodeKeyPath = ResolveNodeKeyPath(opt.NodeKeyPath, opt.DevicesPath)
	if opt.DevicesPath == "" {
		opt.DevicesPath = ResolveDeviceStorePath(opt.NodeKeyPath)
	}
	if dop.LeaseTTL <= 0 {
		dop.LeaseTTL = time.Hour
	}
	if dop.Heartbeat <= 0 {
		dop.Heartbeat = 30 * time.Second
	}
	if dop.Heartbeat > dop.LeaseTTL/2 {
		dop.Heartbeat = dop.LeaseTTL / 2
	}
	if dop.Heartbeat <= 0 {
		dop.Heartbeat = time.Second
	}
	if dop.BackoffBase <= 0 {
		dop.BackoffBase = time.Second
	}
	if dop.BackoffMax < dop.BackoffBase {
		dop.BackoffMax = dop.BackoffBase
	}
	if dop.BackoffMax <= 0 {
		dop.BackoffMax = time.Minute
	}
	c, err := New(opt)
	if err != nil {
		return nil, err
	}
	d := &Daemon{
		client:      c,
		opt:         dop,
		devicesPath: opt.DevicesPath,
		revoked:     map[string]bool{},
		trusted:     map[string]bool{},
	}
	if err := d.reloadDevices(); err != nil {
		return nil, err
	}
	return d, nil
}

// NodeID 本机 node_id（hex）。
func (d *Daemon) NodeID() string { return d.client.id.id }

// ShortID 本机短 ID（A4 展示口径）。
func (d *Daemon) ShortID() string { return ShortNodeID(d.client.id.id) }

// DevicesPath 生效设备表路径。
func (d *Daemon) DevicesPath() string { return d.devicesPath }

// Heartbeats 已成功完成的心跳/续租次数（测试与排障用）。
func (d *Daemon) Heartbeats() int64 { return d.heartbeats.Load() }

func (d *Daemon) emitEvent(ev DaemonEvent) {
	if d.opt.OnEvent != nil {
		d.opt.OnEvent(ev)
	}
}

func (d *Daemon) reloadDevices() error {
	st, err := OpenDeviceStore(d.devicesPath)
	if err != nil {
		return fmt.Errorf("加载设备表 %s: %w", d.devicesPath, err)
	}
	revoked := map[string]bool{}
	trusted := map[string]bool{}
	for _, rec := range st.Snapshot() {
		switch rec.State {
		case DeviceStateRevoked:
			revoked[rec.NodeID] = true
		case DeviceStateTrusted:
			trusted[rec.NodeID] = true
		}
	}
	d.mu.Lock()
	d.revoked = revoked
	d.trusted = trusted
	d.mu.Unlock()
	return nil
}

// IsRevoked 当前心跳快照中该设备是否已撤销（1 心跳内生效）。
func (d *Daemon) IsRevoked(nodeID string) bool {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.revoked[id]
}

// IsTrusted 当前心跳快照中该设备是否已信任。
func (d *Daemon) IsTrusted(nodeID string) bool {
	id, err := normalizeNodeID(nodeID)
	if err != nil {
		return false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.trusted[id]
}

// Run 常驻循环：注册/续租 + 设备表心跳 + 失败指数退避重连；ctx 取消时注销租约并返回。
func (d *Daemon) Run(ctx context.Context) error {
	reg := newRegistryAPI(d.client.opt.Registry)
	name := d.opt.Name
	if name == "" {
		name = "p2pc"
	}
	audit := func(ev string, detail string) {
		if err := AppendAudit(DefaultAuditLogPath(d.devicesPath), AuditEvent{Event: ev, NodeID: d.client.id.id, Detail: detail}); err != nil {
			d.client.log.Debug("审计写入失败", "err", err)
		}
	}
	dereg := func() {
		dctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		reg.deregister(dctx, d.client.id)
	}
	backoff := d.opt.BackoffBase
	online := false
	hadFailure := false
	d.emitEvent(DaemonEvent{
		Event: "daemon_starting", NodeID: d.NodeID(), ShortID: d.ShortID(),
		Heartbeat: d.opt.Heartbeat.String(), LeaseTTL: d.opt.LeaseTTL.String(),
	})
	for {
		// 设备表心跳：每轮 fresh 重读（损坏保留上次快照，不打断租约维护）。
		if err := d.reloadDevices(); err != nil {
			d.client.log.Warn("设备表重载失败（保留上次快照）", "err", err)
		}
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := reg.register(rctx, d.client.id, name, d.opt.LeaseTTL)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				if online {
					dereg()
				}
				d.emitEvent(DaemonEvent{Event: "daemon_stopped", NodeID: d.NodeID(), ShortID: d.ShortID()})
				return nil
			}
			hadFailure = true
			online = false
			d.client.log.Warn("守护注册/续租失败，退避后重试", "err", err, "backoff", backoff.String())
			d.emitEvent(DaemonEvent{
				Event: "daemon_reconnecting", NodeID: d.NodeID(), ShortID: d.ShortID(),
				Backoff: backoff.String(), Err: err.Error(),
			})
			select {
			case <-ctx.Done():
				d.emitEvent(DaemonEvent{Event: "daemon_stopped", NodeID: d.NodeID(), ShortID: d.ShortID()})
				return nil
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > d.opt.BackoffMax {
				backoff = d.opt.BackoffMax
			}
			continue
		}
		backoff = d.opt.BackoffBase
		d.heartbeats.Add(1)
		if !online {
			ev := "daemon_started"
			if hadFailure {
				d.client.log.Info("守护重连成功", "node_id", d.client.id.id[:12], "heartbeat", d.opt.Heartbeat.String())
				audit("daemon_reconnected", "heartbeat="+d.opt.Heartbeat.String())
				ev = "daemon_reconnected"
			} else {
				d.client.log.Info("守护已上线", "node_id", d.client.id.id[:12], "heartbeat", d.opt.Heartbeat.String())
				audit("daemon_started", "heartbeat="+d.opt.Heartbeat.String())
			}
			d.emitEvent(DaemonEvent{
				Event: ev, NodeID: d.NodeID(), ShortID: d.ShortID(),
				Heartbeat: d.opt.Heartbeat.String(), LeaseTTL: d.opt.LeaseTTL.String(),
			})
			online = true
			hadFailure = false
		}
		select {
		case <-ctx.Done():
			dereg()
			audit("daemon_stopped", "")
			d.emitEvent(DaemonEvent{Event: "daemon_stopped", NodeID: d.NodeID(), ShortID: d.ShortID()})
			return nil
		case <-time.After(d.opt.Heartbeat):
		}
	}
}
