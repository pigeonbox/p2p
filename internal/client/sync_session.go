package client

// Layer B P4/P5 可信设备同步会话接线（wire v6 同步引擎 ↔ P1 设备表/链路密钥）。
//
// 信任来源仍是成功会话后的 --trust（DeriveDeviceLinkKey 落 devices.json）；
// 后续重连不再人工传口令：双方用设备表中的 32B 链路密钥 + 排序后的双方
// node_id 经 HKDF 派生同一高熵 rendezvous code（64 hex），registry 只看到
// SHA-256(code) 公告，信道再走协商 + PAKE + 身份钉定。传输通道复用既有
// 候选交换/打洞/中继/token 流程，通道上直接跑 RunSyncFileSession
//（索引交换 P2 + 块交换 P3）。
//
// 角色确定性：node_id 字典序小者为发送/公告侧（与 RunSyncSession 的发起者
// 一致），大者为接收/解析侧；双端并发调用 SyncWithPeer 即配对完成。

import (
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"encoding/json"
	"github.com/oekit/pkg/stringx"

	"github.com/pigeonbox/p2p/internal/wire"
)

const syncRendezvousLabel = "sync-rendezvous/v1"

// DeriveSyncRendezvousCode 从设备链路密钥派生可信同步 rendezvous code。
// linkKey 须为 32B；双方 node_id 排序后参与 HKDF 标签（域分隔，防与
// device-link/cand 等用途复用），返回 64 位小写 hex 口令。
func DeriveSyncRendezvousCode(linkKey []byte, selfNodeID, peerNodeID string) (string, error) {
	if len(linkKey) != 32 {
		return "", fmt.Errorf("链路密钥须为 32 字节（got %d）", len(linkKey))
	}
	a, err := normalizeNodeID(selfNodeID)
	if err != nil {
		return "", fmt.Errorf("本机 node_id 非法: %w", err)
	}
	b, err := normalizeNodeID(peerNodeID)
	if err != nil {
		return "", fmt.Errorf("对端 node_id 非法: %w", err)
	}
	if a == b {
		return "", fmt.Errorf("同步口令不能与自己配对")
	}
	if b < a {
		a, b = b, a
	}
	k := wire.DeriveKey(linkKey, syncRendezvousLabel+":"+a+":"+b)
	return hex.EncodeToString(k[:]), nil
}

// NodeID 返回本机 node_id（64 位 hex；New 构造后必非空）。
func (c *Client) NodeID() string {
	if c == nil || c.id == nil {
		return ""
	}
	return c.id.id
}

// SyncFolderCycleResult 一轮目录同步周期（扫描落索引 + 索引/块交换）结果。
type SyncFolderCycleResult struct {
	Scan   SyncScanUpdateResult
	Result *SyncFileSessionResult
	Stats  SyncFolderTransferStats
}

// SyncFolderCycle 扫描本地根目录更新索引（onScan 可选回调），再与已信任对端
// 跑一轮同步（SyncWithPeer）。供 CLI sync-folder / sync-plan 与 p2pc-web
// 同步面板共用同一周期语义。
func (c *Client) SyncFolderCycle(peerID, folderID string, idx *FolderIndex, root string, onScan func(SyncScanUpdateResult)) (*SyncFolderCycleResult, error) {
	if c == nil || c.id == nil {
		return nil, fmt.Errorf("客户端未初始化")
	}
	if idx == nil {
		return nil, fmt.Errorf("同步索引为空")
	}
	if normalizeFID, nerr := normalizeSyncFolderID(folderID); nerr != nil {
		return nil, nerr
	} else if normalizeFID != idx.FolderID() {
		return nil, fmt.Errorf("folder %s 与索引 folder_id %s 不符", normalizeFID, idx.FolderID())
	}
	prefix, err := DevicePrefixFromNodeID(c.NodeID())
	if err != nil {
		return nil, err
	}
	// 扫描-写入竞态（#176）：扫描期间文件被并发修改（真实用户「边改边同步」/
	// soak churn 实证）时，UpdateFromScan 的一致性校验会拦下该轮（块表覆盖 ≠
	// 文件大小等）。守卫本身正确（防脏索引），但每撞一次就出一个假失败事件。
	// 处置：应用失败即**立即重扫一轮**再应用——重扫廉价且幂等，竞态窗口极窄，
	// 文件稳定后自然通过；真损坏（超限/非法名等）重扫结果相同，照样 fail-closed。
	scanRes, err := syncCycleScanApply(idx, prefix, root, func(uerr error) {
		c.log.Warn("同步扫描与文件写入疑似竞态，立即重扫", "root", root, "err", uerr)
	})
	if err != nil {
		return nil, err
	}
	if onScan != nil {
		onScan(scanRes)
	}
	res, err := c.SyncWithPeer(peerID, idx.FolderID(), idx, root)
	if err != nil {
		return nil, err
	}
	var stats SyncFolderTransferStats
	if res != nil && len(res.Folders) > 0 {
		stats = res.Folders[0]
	}
	return &SyncFolderCycleResult{Scan: scanRes, Result: res, Stats: stats}, nil
}

// SyncWithPeer 与已信任设备跑一轮共享文件夹同步（索引交换 + 块交换）。
//
// 前置：双方设备表中对端为 trusted 且带 32B link_key（先经 --trust 建立），
// 双方以同一 folderID/index 根目录并发调用本方法；node_id 小者负责公告与
// 发起，大者解析并响应。返回本端结果（含索引交换统计与块拉取/提供统计）。
func (c *Client) SyncWithPeer(peerID, folderID string, idx *FolderIndex, root string) (res *SyncFileSessionResult, retErr error) {
	if c == nil || c.id == nil {
		return nil, fmt.Errorf("客户端未初始化")
	}
	self, err := normalizeNodeID(c.id.id)
	if err != nil {
		return nil, fmt.Errorf("本机 node_id 非法: %w", err)
	}
	peer, err := normalizeNodeID(peerID)
	if err != nil {
		return nil, fmt.Errorf("对端 node_id 非法: %w", err)
	}
	if self == peer {
		return nil, fmt.Errorf("同步会话不能与自己配对")
	}
	if idx == nil {
		return nil, fmt.Errorf("同步索引为空")
	}
	fid, err := normalizeSyncFolderID(folderID)
	if err != nil {
		return nil, err
	}
	if idx.FolderID() != fid {
		return nil, fmt.Errorf("folder %s 与索引 folder_id %s 不符", fid, idx.FolderID())
	}
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("folder %s 缺少本地根目录", fid)
	}
	devPath := c.opt.DevicesPath
	if strings.TrimSpace(devPath) == "" {
		devPath = ResolveDeviceStorePath(c.opt.NodeKeyPath)
	}
	// 审计：每次经可信会话发起的同步（成功/失败）写 audit.log（哈希链），
	// 不含口令/会话密钥/文件内容；写审计失败仅告警不改变同步结果。
	defer func() { c.recordSyncAudit(devPath, peer, fid, res, retErr) }()
	// F4 缓解：同一设备同对端的同步会话跨进程互斥（rendezvous code 未含
	// folder_id，避免 CLI/p2pc-web 并发抢同一注册中心信道；不同对端互不影响）。
	lock, lerr := acquireLocalFileLock(SyncPeerLockPath(devPath, peer), syncPeerLockWait, syncPeerLockStale)
	if lerr != nil {
		return nil, fmt.Errorf("同对端同步会话互斥锁: %w", lerr)
	}
	defer lock.release()
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		return nil, fmt.Errorf("打开设备表: %w", err)
	}
	rec, ok := st.Get(peer)
	if !ok {
		return nil, fmt.Errorf("对端设备未信任: %s（需双方先完成配对并 --trust）", peer[:12])
	}
	if rec.State == DeviceStateRevoked {
		return nil, fmt.Errorf("%w: %s", ErrDeviceRevoked, peer[:12])
	}
	if rec.State != DeviceStateTrusted || strings.TrimSpace(rec.LinkKey) == "" {
		return nil, fmt.Errorf("对端缺少可信链路密钥: %s（请重新配对并 --trust）", peer[:12])
	}
	linkKey, err := hex.DecodeString(rec.LinkKey)
	if err != nil || len(linkKey) != 32 {
		return nil, fmt.Errorf("设备表链路密钥损坏: %s", peer[:12])
	}
	code, err := DeriveSyncRendezvousCode(linkKey, self, peer)
	if err != nil {
		return nil, err
	}
	checkPeer := func() error { return c.checkPeerRevoked(peer) }

	if self < peer {
		dereg, err := c.setupNodeAnnounce(code)
		if err != nil {
			return nil, fmt.Errorf("可信同步公告: %w", err)
		}
		defer dereg()
		ch, err := joinChannel(c.log, c.opt.Registry, code, c.id, channelJoinWait)
		if err != nil {
			return nil, fmt.Errorf("可信同步信道: %w", wrapSyncIdentityHint(err))
		}
		defer ch.close()
		if ch.peerID != peer {
			return nil, fmt.Errorf("身份核对失败: 信道对端 %s ≠ 预期可信设备 %s", ch.peerID, peer)
		}
		session, err := c.gateSend(ch, code)
		if err != nil {
			return nil, err
		}
		return c.runSyncOnChannel(ch, session, true, c.opt.Registry, self, peer, fid, idx, root, checkPeer)
	}

	var winner *registryAPI
	for _, base := range c.registryChain(code) {
		reg := newRegistryAPI(base)
		id, rerr := c.resolveRetry(reg, code, 4*time.Second)
		if rerr == nil {
			if id != peer {
				return nil, fmt.Errorf("身份核对失败: 公告节点 %s ≠ 预期可信设备 %s", id, peer)
			}
			winner = reg
			break
		}
	}
	if winner == nil {
		return nil, fmt.Errorf("可信同步解析: 全部注册中心均未找到对端公告（%s）", identityRotationHint)
	}
	dereg := c.setupNode(winner)
	defer dereg()
	ch, err := joinChannel(c.log, winner.base, code, c.id, channelJoinWait)
	if err != nil {
		return nil, fmt.Errorf("可信同步信道: %w", err)
	}
	defer ch.close()
	session, err := c.gateRecv(ch, code, peer)
	if err != nil {
		return nil, err
	}
	return c.runSyncOnChannel(ch, session, false, winner.base, self, peer, fid, idx, root, checkPeer)
}

var (
	syncPeerLockWait  = 2 * time.Minute
	syncPeerLockStale = 2 * time.Minute
)

// SyncPeerLockPath 同设备同对端同步会话锁路径（随设备表目录 sync/locks/）。
func SyncPeerLockPath(devicesPath, peerNodeID string) string {
	if strings.TrimSpace(devicesPath) == "" {
		devicesPath = ResolveDeviceStorePath("")
	}
	return filepath.Join(filepath.Dir(devicesPath), "sync", "locks", strings.ToLower(peerNodeID)+".lock")
}

// identityRotationHint #167 可读失败信号：持续同步「解析持续 miss/公告侧等
// 超时」的最常见根因是对端身份已轮换——rendezvous code 由链路密钥+双方
// node_id 派生，任一侧 node.key 未持久化（容器重启/cache 语义、或多进程
// --key 用法不一致）即分叉，双侧各挂在等待里且无可读错误。条件句式：对端
// 只是尚未启动（最常见瞬态）时不误导。
const identityRotationHint = "若对端曾重启（容器重建/换机）或两端 --key/--devices 用法不一致且未持久化 node.key，其节点身份已轮换、rendezvous 码已分叉：将两端 node.key 持久化（--devices 或 env PB_P2P_DEVICES_FILE 同目录即可）并统一全部命令的 --key/--devices 后重新配对"

// wrapSyncIdentityHint 给等待类失败（公告侧等对端接入超时）追加身份轮换
// 提示；其余错误（网络断/信道拒绝等）不污染。
func wrapSyncIdentityHint(err error) error {
	if err == nil {
		return nil
	}
	if strings.Contains(strings.ToLower(err.Error()), "timeout") {
		return fmt.Errorf("%w（%s）", err, identityRotationHint)
	}
	return err
}

// recordSyncAudit 写同步成功/失败审计事件（best-effort，失败仅告警）。
func (c *Client) recordSyncAudit(devPath, peer, fid string, res *SyncFileSessionResult, err error) {
	if c == nil || strings.TrimSpace(devPath) == "" {
		return
	}
	ev := AuditEvent{NodeID: peer}
	if err != nil {
		detail, _ := stringx.TruncRunes(err.Error(), 200)
		ev.Event = "sync_failed"
		ev.Detail = "folder=" + fid + " err=" + detail
	} else {
		ev.Event = "sync_completed"
		detail := "folder=" + fid
		if res != nil && len(res.Folders) > 0 {
			st := res.Folders[0]
			detail += fmt.Sprintf(" files_updated=%d files_skipped=%d bytes_received=%d bytes_served=%d conflicts=%d",
				st.FilesUpdated, st.FilesSkipped, st.BytesReceived, st.BytesServed, st.Conflicts)
		}
		ev.Detail = detail
	}
	if aerr := AppendAudit(DefaultAuditLogPath(devPath), ev); aerr != nil && c.log != nil {
		c.log.Warn("同步审计写入失败", "err", aerr)
	}
}

// runSyncOnChannel 在已过 PAKE 门的信道上建传输通道并跑一轮索引+块交换。
func (c *Client) runSyncOnChannel(ch *channel, session []byte, isSender bool, regBase, self, peer, fid string, idx *FolderIndex, root string, checkPeer func() error) (*SyncFileSessionResult, error) {
	cert, ownFP, err := sessionCert()
	if err != nil {
		return nil, fmt.Errorf("会话证书: %w", err)
	}
	sock4, sock6, mapped, releaseSockets := c.punchSockets()
	closeSocks := func() {
		if sock4 != nil {
			_ = sock4.Close()
		}
		if sock6 != nil {
			_ = sock6.Close()
		}
	}
	own := c.buildCandidates(sock4, sock6, mapped)
	own.CertFP = ownFP
	peerCand, err := exchangeCandidates(ch, wire.DeriveKey(session, "cand"), own)
	if err != nil {
		closeSocks()
		releaseSockets()
		return nil, err
	}
	c.debugCandidates(own, peerCand)

	sw := &xswap{}
	x, via, err := c.establish(sw, sock4, sock6, mapped, session, cert, peerCand, isSender, ch, regBase)
	if err != nil {
		closeSocks()
		releaseSockets()
		return nil, err
	}
	sw.store(x)
	// ⚠️ finish 的等待方向必须跟**同步协议的 final 帧**走，不能照搬 rendezvous 的
	// isSender：同步会话最后一帧是**响应方**（node_id 大者）末个 PullDone、由发起方
	// 读取，与 v4 文件传输（final 由发送方发）方向相反。若按 isSender（公告监听侧
	// =「发送侧」）等待，则响应方（解析侧）写完 PullDone 立刻 CloseWithError(0)，
	// CONNECTION_CLOSE 会赶在在途 PullDone 前头 ⇒ 发起方周期性误报「同步服务帧
	// 接收: Application error 0x0 (remote)」（p2p#164，实验室 soak 实锤：发起方
	// ~87% 周期假失败而数据仍收敛；与 transport.go「同一根因复发三轮」同族第四发）。
	// 修法沿用 v4 纪律：**写 final 的一方（响应方）等对端先拆，读 final 的一方
	// （发起方）读毕即拆**——发起方只有成功读到 PullDone 才会返回并拆链，
	// 响应方等待因此必然在拆链前看到 PullDone 已被对端收妥。
	defer func() {
		sw.finish(self > peer)
		releaseSockets()
	}()
	c.log.Info("传输通道建立", "via", via)

	res, err := RunSyncFileSession(x.ctrl, SyncSessionOptions{
		NodeID:     self,
		PeerNodeID: peer,
		Client:     "p2pc-sync/1",
		Folders:    map[string]*FolderIndex{fid: idx},
		CheckPeer:  checkPeer,
		SegOpen:    x.syncOpenSeg,
		SegAccept:  x.syncAcceptSeg,

		DisableSyncStreams: c.opt.DisableSyncStreams,
	}, map[string]string{fid: root})
	if err != nil {
		// 失败侧拆除前 best-effort 告知对端可读中止原因（#177）：对端 serve 循环
		// 收到 MsgSyncError 会报「对端中止: <原因>」而非裸 0x0 CONNECTION_CLOSE。
		// ⚠️ 发帧后必须**等对端关闭信号（上限 1.5s）再拆**：WriteMsg 只入队，
		// 立刻 CloseWithError(0) 会把 CONNECTION_CLOSE 赶到中止帧前头（与 #164
		// 「PullDone 被 CONNECTION_CLOSE 赶死」同一竞速；soak 0.49.2 实测该竞速
		// 真实发生）。对端读到中止帧即退出关闭 → 本端 peerClosed 触发快速返回。
		notifySyncPeerAborted(x.ctrl, x.peerClosed, err)
		return res, fmt.Errorf("可信同步会话: %w", err)
	}
	c.log.Info("可信同步完成", "peer", peer[:12], "folder", fid, "via", via)
	return res, nil
}

// syncAbortNotifyWait 中止帧投递等待上限：等待对端读到帧并关闭（读到即退出），
// 超时则照常拆除（帧大概率已送达）。
const syncAbortNotifyWait = 1500 * time.Millisecond

// notifySyncPeerAborted 会话失败时 best-effort 告知对端（#177，见调用点注释）。
// peerClosed 为本端收到的对端关闭信号（nil=无信号/测试）：发帧后等待它再返回，
// 保证中止帧先于本端 CONNECTION_CLOSE 投递；上限 syncAbortNotifyWait。
func notifySyncPeerAborted(ctrl *wire.Conn, peerClosed <-chan struct{}, cause error) {
	if ctrl == nil || cause == nil {
		return
	}
	msg := cause.Error()
	if len(msg) > 300 {
		msg = msg[:300] // 帧有 1MiB 上限，冗长本地错误截断即可
	}
	body, jerr := json.Marshal(SyncError{Code: "peer_aborted", Message: "对端中止: " + msg})
	if jerr != nil {
		return
	}
	if werr := ctrl.WriteMsg(wire.MsgSyncError, body); werr != nil {
		return // 承载已坏：帧发不出去，直接走拆除（对端本就会看到 0x0）
	}
	if peerClosed == nil {
		return
	}
	select {
	case <-peerClosed:
	case <-time.After(syncAbortNotifyWait):
	}
}

// syncCycleScanApply 扫描→应用索引，带 #176 竞态重试（应用失败立即重扫一轮，
// 再失败才 fail-closed）。单步可注入（syncCycleScanOnce）便于测试。
func syncCycleScanApply(idx *FolderIndex, prefix, root string, onRaceRetry func(error)) (SyncScanUpdateResult, error) {
	for attempt := 0; ; attempt++ {
		upd, uerr := syncCycleScanOnce(idx, prefix, root)
		if uerr == nil {
			return upd, nil
		}
		if attempt >= 1 {
			return SyncScanUpdateResult{}, uerr
		}
		if onRaceRetry != nil {
			onRaceRetry(uerr)
		}
	}
}

// syncCycleScanOnce 单次扫描+应用（包内变量仅为测试注入；生产恒为真实实现）。
var syncCycleScanOnce = func(idx *FolderIndex, prefix, root string) (SyncScanUpdateResult, error) {
	scanned, serr := ScanFolder(root, SyncScanOptions{DevicePrefix: prefix})
	if serr != nil {
		return SyncScanUpdateResult{}, fmt.Errorf("扫描失败: %w", serr)
	}
	upd, uerr := idx.UpdateFromScan(prefix, scanned)
	if uerr != nil {
		return SyncScanUpdateResult{}, fmt.Errorf("更新同步索引: %w", uerr)
	}
	return upd, nil
}
