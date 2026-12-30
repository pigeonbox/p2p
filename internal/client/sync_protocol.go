package client

// Layer B 同步子协议 sv2：版本向量合并索引交换（wire v6 MsgSync* 20–25，
// docs/WIRE-V6-SYNC-DESIGN-DRAFT.md §4）。
//
// 一轮同步在已建立/已认证的 wire 控制连接上运行（双向控制帧；节点 ID 小者
// 为发起者，半双工严格交替避免双端同时写造成死锁）：
//
//	Hello（双向，sv=2 + node_id + folders + 可选 folder_digests）
//	对每个共同 folder（按 folder_id 排序）：
//	  发起者发本地完整索引快照（SyncIndex 分片，空索引也发一帧哨兵）
//	  → 响应者接收并校验后发自己的完整索引快照
//	  → 发起者接收并校验，双方独立用确定性 mergeSyncFolder(local, remote)
//	    计算合并索引（版本向量支配/并发冲突副本/墓碑/规范化 index_id+seq）
//	  → 发起者发 Config(merged index_id/max_seq) 提案
//	  → 响应者读提案、核对本地合并结果一致、物化本地冲突副本/删除、应用索引，
//	    回 Config 确认
//	  → 发起者核对确认、物化、应用索引，发最终 Config 确认
//	  → 响应者核对最终确认。
//
// 规则（sv2）：
//   - 双方交换完整快照再合并（不再依赖线性 index_id/seq 增量谱系）：非空异
//     index_id 也可合并（合并 index_id 取排序对 sha256 前 8 字节，空侧采纳非空侧）；
//   - 条目版本向量缺省时生成确定性合成版本（基于删除态/大小/块表指纹），同内容
//     同版本、不同内容并发 → 冲突副本条目；
//   - 并发修改 loser 生成 `<name>.sync-conflict-<prefix>-<count>` 条目（P4 规则），
//     loser 侧在应用索引前把原文件物化为冲突副本；墓碑侧删除本地旧文件；
//   - 全量分片 target=512KiB、单帧 ≤1MB；累计 ≤10 万条 / ≤64MiB（超限 SyncError）；
//   - 每次发送/接收/应用前调用 CheckPeer（P1 撤销/信任 fresh 复查，防 TOCTOU）；
//   - 中途错误先 drain 对端剩余分片再回 SyncError，半双工流不互阻塞；
//   - 双方对合并结果 index_id/seq 双向确认；同版本不同内容显式失败不静默择一。

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/pigeonbox/p2p/internal/wire"
)

// SyncSubprotocolVersion 同步子协议版本（独立于 wire protoVersion；sv2 为
// 版本向量合并协议，与 sv1 线性增量协议不互通）。
const SyncSubprotocolVersion = 2

// SyncHello 同步握手消息（MsgSyncHello 20）。
type SyncHello struct {
	SV      int      `json:"sv"`
	NodeID  string   `json:"node_id"`
	Folders []string `json:"folders,omitempty"`
	Client  string   `json:"client,omitempty"`
	// FolderDigests 可选：folder_id→FolderIndex.Digest()。双方同 folder 摘要
	// 相同即跳过该 folder 的索引快照交换（P3 块修复仍执行）；旧端忽略/不发送
	// 该字段时自然回退完整合并交换（sv2 内向后兼容增量）。
	FolderDigests map[string]string `json:"folder_digests,omitempty"`
	// BlockCompress 可选：本端支持 zstd 压缩块帧（MsgSyncResponse.Compressed）。
	// 旧端忽略/不发送该字段时块帧保持原始明文（sv2 内向后兼容增量）。
	BlockCompress bool `json:"block_compress,omitempty"`
	// BlockStreams 可选：本端可并行的同步块段流数上限（v0.49，直连 QUIC 多流）。
	// 协商取双方较小值，>1 且具备段流能力才启用并行拉块；旧端忽略/不发送该
	// 字段时自然回退单流顺序（sv2 内向后兼容增量，wire 帧格式不变）。
	BlockStreams int `json:"block_streams,omitempty"`
}

// SyncConfig 合并结果确认/索引状态（MsgSyncConfig 21）。
type SyncConfig struct {
	FolderID string `json:"folder_id"`
	Label    string `json:"label,omitempty"`
	IndexID  string `json:"index_id"`
	MaxSeq   uint64 `json:"max_seq"`
}

// SyncIndex 完整索引快照分片（MsgSyncIndex 22）。
type SyncIndex struct {
	FolderID string      `json:"folder_id"`
	IndexID  string      `json:"index_id"`
	SeqTo    uint64      `json:"seq_to"`
	Entries  []SyncEntry `json:"entries"`
	More     bool        `json:"more,omitempty"`
}

// SyncIndexUpdate 增量索引分片（MsgSyncIndexUpdate 23；sv2 协议不再发送，
// 类型保留供旧消息编解码/负对照测试）。
type SyncIndexUpdate struct {
	FolderID string      `json:"folder_id"`
	IndexID  string      `json:"index_id"`
	BaseSeq  uint64      `json:"base_seq"`
	SeqTo    uint64      `json:"seq_to"`
	Entries  []SyncEntry `json:"entries"`
	More     bool        `json:"more,omitempty"`
}

// SyncNeedFull 请求全量重同步（MsgSyncNeedFull 24）。
type SyncNeedFull struct {
	FolderID string `json:"folder_id"`
	Reason   string `json:"reason,omitempty"`
}

// SyncError 同步错误（MsgSyncError 25）。
type SyncError struct {
	FolderID string `json:"folder_id,omitempty"`
	Code     string `json:"code"`
	Message  string `json:"message,omitempty"`
}

// SyncSessionOptions 一轮索引交换的本地参数。
type SyncSessionOptions struct {
	NodeID     string                  // 本机 node_id（64hex）
	PeerNodeID string                  // 预期对端 node_id（P1 可信设备；hello 必须匹配）
	Client     string                  // 可选 hello 客户端标识
	Folders    map[string]*FolderIndex // 本机已共享文件夹（folder_id → 本地索引）
	// CheckPeer 每次发送/应用索引前复查信任/撤销（nil=不检查；调用方接 P1 门）。
	CheckPeer func() error
	// OnMergePlan 可选：合并结果确定后、应用合并索引之前回调（RunSyncFileSession
	// 用它在块交换前物化本地冲突副本/删除；nil=仅更新索引）。
	OnMergePlan func(folderID string, plan *SyncFolderConflictPlan) error
	// SegOpen/SegAccept 同步块并行段流工厂（v0.49，直连 QUIC 多流）。nil=不支持
	// 多流（中继/测试/禁用开关），hello 不宣告 block_streams，块交换走单流顺序。
	// 运行期任一 open/accept 失败自动回退单流顺序，不失败不降级。
	SegOpen   func(ctx context.Context, seg int) (*wire.Conn, error)
	SegAccept func(ctx context.Context, seg int) (*wire.Conn, error)
	// DisableSyncStreams 显式禁用并行段流（运维开关；fleet 排障用）。true 时
	// hello 不宣告 block_streams，始终单流顺序（等价旧端行为）。
	DisableSyncStreams bool
}

// SyncFolderStats 单文件夹本轮同步统计。
type SyncFolderStats struct {
	FolderID        string
	ModeSent        string // merge=完整快照交换+合并；noop=双方摘要相同跳过
	ModeRecv        string
	SentEntries     int
	RecvEntries     int
	SentIndexFrames int
	RecvIndexFrames int
	Conflicts       int // 合并产生的并发冲突副本数（每端各自看到相同冲突集合）
}

// SyncSessionResult 一轮同步会话结果（双方各自填充）。
type SyncSessionResult struct {
	PeerNodeID    string
	MessagesSent  int
	MessagesRecv  int
	MaxFrameBytes int // 收发帧明文(含 type)最大字节数，用于分片上限断言
	Folders       []SyncFolderStats
	ConflictPlans map[string]*SyncFolderConflictPlan
	// PeerBlockCompress 对端 hello 声明支持 zstd 压缩块帧（双方都声明才启用）。
	PeerBlockCompress bool
	// PeerBlockStreams 对端 hello 宣告的并行段流上限（协商=min(双方, 上限)，≤1 单流）。
	PeerBlockStreams int
}

type syncSession struct {
	ctrl         *wire.Conn
	opt          SyncSessionOptions
	selfID       string
	peerID       string
	initiator    bool
	res          SyncSessionResult
	cur          *SyncFolderStats
	localDigests map[string]string
	peerDigests  map[string]string
}

func (s *syncSession) writeMsg(typ byte, v any) error {
	var body []byte
	if v != nil {
		var err error
		body, err = json.Marshal(v)
		if err != nil {
			return fmt.Errorf("同步消息编码: %w", err)
		}
	}
	if len(body)+1 > wire.MaxMessageSize {
		return fmt.Errorf("同步消息超限: %d 字节 > %d", len(body)+1, wire.MaxMessageSize)
	}
	if err := s.ctrl.WriteMsg(typ, body); err != nil {
		return err
	}
	s.res.MessagesSent++
	if n := len(body) + 1; n > s.res.MaxFrameBytes {
		s.res.MaxFrameBytes = n
	}
	return nil
}

func (s *syncSession) readFrame() (byte, []byte, error) {
	typ, body, err := s.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return 0, nil, err
	}
	s.res.MessagesRecv++
	if n := len(body) + 1; n > s.res.MaxFrameBytes {
		s.res.MaxFrameBytes = n
	}
	return typ, body, nil
}

func (s *syncSession) readExpected(want byte) ([]byte, error) {
	typ, body, err := s.readFrame()
	if err != nil {
		return nil, fmt.Errorf("同步帧接收: %w", err)
	}
	if typ == wire.MsgSyncError {
		var se SyncError
		if jerr := json.Unmarshal(body, &se); jerr == nil {
			return nil, fmt.Errorf("对端同步错误[%s]: %s", se.Code, se.Message)
		}
		return nil, fmt.Errorf("对端同步错误(载荷非法)")
	}
	if typ == wire.MsgSyncNeedFull {
		var nf SyncNeedFull
		_ = json.Unmarshal(body, &nf)
		return nil, fmt.Errorf("对端请求全量重同步: %s", nf.Reason)
	}
	if typ != want {
		return nil, fmt.Errorf("期望同步帧 type=%d, 得到 type=%d", want, typ)
	}
	return body, nil
}

// fail 发送可读 MsgSyncError 并返回对应错误（对端下次读帧会得到该错误）。
func (s *syncSession) fail(folderID, code, format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	_ = s.writeMsg(wire.MsgSyncError, SyncError{FolderID: folderID, Code: code, Message: msg})
	return fmt.Errorf("同步失败[%s]: %s", code, msg)
}

// drainPushFragments 接收端在中途判定错误但当前分片 more=true 时，先把对端
// 已经/即将写出的剩余分片读完再回 SyncError——半双工流（net.Pipe / 满载 TCP）
// 下立刻写错误帧会与仍在写下一分片的对端互相阻塞。
func (s *syncSession) drainPushFragments(want byte, more bool) {
	const maxDrainFrames = 4096
	for i := 0; more && i < maxDrainFrames; i++ {
		body, err := s.readExpected(want)
		if err != nil {
			return
		}
		var hdr struct {
			More bool `json:"more"`
		}
		if json.Unmarshal(body, &hdr) != nil {
			return
		}
		more = hdr.More
	}
}

func (s *syncSession) checkPeer(folderID string) error {
	if s.opt.CheckPeer == nil {
		return nil
	}
	if err := s.opt.CheckPeer(); err != nil {
		return s.fail(folderID, "peer_denied", "对端不可信/已撤销: %v", err)
	}
	return nil
}

// RunSyncSession 运行一轮版本向量合并索引交换（双向调用；双方使用同一控制
// 连接的两端，wire.Conn 方向标签由现有 snd/rcv 角色决定）。
func RunSyncSession(ctrl *wire.Conn, opt SyncSessionOptions) (*SyncSessionResult, error) {
	if ctrl == nil {
		return nil, fmt.Errorf("同步会话需要控制连接")
	}
	if !IsValidNodeID(opt.NodeID) || !IsValidNodeID(opt.PeerNodeID) {
		return nil, fmt.Errorf("同步会话 node_id 非法")
	}
	selfID := strings.ToLower(strings.TrimSpace(opt.NodeID))
	peerID := strings.ToLower(strings.TrimSpace(opt.PeerNodeID))
	if selfID == peerID {
		return nil, fmt.Errorf("同步会话不能与自己配对")
	}
	folders := make(map[string]*FolderIndex, len(opt.Folders))
	for fid, idx := range opt.Folders {
		nf, err := normalizeSyncFolderID(fid)
		if err != nil {
			return nil, err
		}
		if idx == nil {
			return nil, fmt.Errorf("folder %s 索引为空", nf)
		}
		if idx.FolderID() != nf {
			return nil, fmt.Errorf("folder %s 与索引 folder_id %s 不符", nf, idx.FolderID())
		}
		folders[nf] = idx
	}
	opt.Folders = folders
	if opt.CheckPeer != nil {
		if err := opt.CheckPeer(); err != nil {
			return nil, fmt.Errorf("同步信任检查失败: %w", err)
		}
	}
	localDigests := make(map[string]string, len(folders))
	for fid, idx := range folders {
		localDigests[fid] = idx.Digest()
	}
	s := &syncSession{
		ctrl: ctrl, opt: opt, selfID: selfID, peerID: peerID,
		initiator: selfID < peerID, localDigests: localDigests,
		peerDigests: map[string]string{},
	}
	s.res = SyncSessionResult{PeerNodeID: peerID, ConflictPlans: map[string]*SyncFolderConflictPlan{}}

	peerFolders, err := s.handshake()
	if err != nil {
		return &s.res, err
	}
	peerSet := make(map[string]bool, len(peerFolders))
	for _, fid := range peerFolders {
		peerSet[fid] = true
	}
	common := make([]string, 0, len(folders))
	for fid := range folders {
		if peerSet[fid] {
			common = append(common, fid)
		}
	}
	sort.Strings(common)
	for _, fid := range common {
		stats := SyncFolderStats{FolderID: fid}
		if pd, ok := s.peerDigests[fid]; ok && pd != "" && pd == s.localDigests[fid] {
			// 双方索引摘要一致：跳过索引快照/合并交换；P3 块修复仍由
			// RunSyncFileSession 依据本地缺失/损坏块执行。
			stats.ModeSent, stats.ModeRecv = "noop", "noop"
			s.res.Folders = append(s.res.Folders, stats)
			continue
		}
		s.cur = &stats
		err := s.syncFolder(folders[fid])
		s.cur = nil
		s.res.Folders = append(s.res.Folders, stats)
		if err != nil {
			return &s.res, err
		}
	}
	return &s.res, nil
}

func (s *syncSession) handshake() ([]string, error) {
	selfFolders := make([]string, 0, len(s.opt.Folders))
	for fid := range s.opt.Folders {
		selfFolders = append(selfFolders, fid)
	}
	sort.Strings(selfFolders)
	digests := make(map[string]string, len(selfFolders))
	for _, fid := range selfFolders {
		digests[fid] = s.localDigests[fid]
	}
	hello := SyncHello{
		SV: SyncSubprotocolVersion, NodeID: s.selfID, Folders: selfFolders,
		Client: s.opt.Client, FolderDigests: digests, BlockCompress: true,
	}
	// v0.49 并行段流宣告：具备段流工厂且未显式禁用才宣告上限（旧端/中继不宣告）。
	if s.opt.SegOpen != nil && s.opt.SegAccept != nil && !s.opt.DisableSyncStreams {
		hello.BlockStreams = syncMaxBlockStreams
	}
	var body []byte
	var err error
	if s.initiator {
		if err := s.writeMsg(wire.MsgSyncHello, hello); err != nil {
			return nil, fmt.Errorf("sync hello 发送: %w", err)
		}
		body, err = s.readExpected(wire.MsgSyncHello)
	} else {
		body, err = s.readExpected(wire.MsgSyncHello)
		if err == nil {
			err = s.writeMsg(wire.MsgSyncHello, hello)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("sync hello: %w", err)
	}
	var peer SyncHello
	if jerr := json.Unmarshal(body, &peer); jerr != nil {
		return nil, s.fail("", "bad_hello", "hello JSON 非法: %v", jerr)
	}
	if peer.SV != SyncSubprotocolVersion {
		return nil, s.fail("", "sv_unsupported", "同步子协议 sv=%d 不支持（本端 sv=%d）", peer.SV, SyncSubprotocolVersion)
	}
	if !IsValidNodeID(peer.NodeID) || strings.ToLower(strings.TrimSpace(peer.NodeID)) != s.peerID {
		return nil, s.fail("", "peer_mismatch", "hello node_id 与预期可信设备不符")
	}
	s.res.PeerBlockCompress = peer.BlockCompress
	s.res.PeerBlockStreams = peer.BlockStreams
	out := make([]string, 0, len(peer.Folders))
	seen := make(map[string]bool, len(peer.Folders))
	for _, fid := range peer.Folders {
		nf, err := normalizeSyncFolderID(fid)
		if err != nil {
			return nil, s.fail("", "bad_folder_id", "hello folder_id 非法: %v", err)
		}
		if !seen[nf] {
			seen[nf] = true
			out = append(out, nf)
		}
	}
	sort.Strings(out)
	// 可选 folder_digests 校验：非法形态可读拒绝；旧端未带则保持空表（走完整交换）。
	if len(peer.FolderDigests) > 0 {
		seenDigest := make(map[string]bool, len(peer.FolderDigests))
		for rawFID, dg := range peer.FolderDigests {
			nf, derr := normalizeSyncFolderID(rawFID)
			if derr != nil {
				return nil, s.fail("", "bad_hello", "hello folder_digests folder_id 非法: %v", derr)
			}
			if !isHexString(dg, 64) {
				return nil, s.fail("", "bad_hello", "hello folder_digests 摘要非法(folder=%s)", nf[:8])
			}
			if seenDigest[nf] {
				return nil, s.fail("", "bad_hello", "hello folder_digests 重复 folder_id: %s", nf[:8])
			}
			seenDigest[nf] = true
			s.peerDigests[nf] = dg
		}
	}
	return out, nil
}

func parseSyncConfig(body []byte, folderID string) (SyncConfig, error) {
	var c SyncConfig
	if err := json.Unmarshal(body, &c); err != nil {
		return SyncConfig{}, fmt.Errorf("config JSON 非法: %w", err)
	}
	fid, err := normalizeSyncFolderID(c.FolderID)
	if err != nil {
		return SyncConfig{}, err
	}
	if fid != folderID {
		return SyncConfig{}, fmt.Errorf("config folder_id=%s 与当前 %s 不符", fid, folderID)
	}
	iid, err := normalizeSyncIndexID(c.IndexID)
	if err != nil {
		return SyncConfig{}, err
	}
	c.FolderID, c.IndexID = fid, iid
	return c, nil
}

// syncFolder sv2 合并协议（严格半双工交替，任何一端失败都能经 SyncError
// 传给正在读帧的对端，不在 net.Pipe 上双向同时写死锁）。
func (s *syncSession) syncFolder(idx *FolderIndex) error {
	fid := idx.FolderID()
	if s.initiator {
		if err := s.checkPeer(fid); err != nil {
			return err
		}
		localID, localSeq, localEntries := idx.state()
		if err := s.sendFullPush(fid, localID, localSeq, localEntries); err != nil {
			return err
		}
		if s.cur != nil {
			s.cur.ModeSent = "merge"
			s.cur.SentEntries = len(localEntries)
		}
		remoteID, remoteSeq, remoteEntries, err := s.recvFullSnapshot(fid)
		if err != nil {
			return err
		}
		if s.cur != nil {
			s.cur.ModeRecv = "merge"
			s.cur.RecvEntries = len(remoteEntries)
		}
		mergedID, mergedEntries, plan, err := mergeSyncFolder(fid, localID, localSeq, localEntries, remoteID, remoteSeq, remoteEntries)
		if err != nil {
			return s.fail(fid, "merge_failed", "%v", err)
		}
		if err := s.checkPeer(fid); err != nil {
			return err
		}
		seqMerged := uint64(len(mergedEntries))
		if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: mergedID, MaxSeq: seqMerged}); err != nil {
			return fmt.Errorf("同步合并提案发送: %w", err)
		}
		body, err := s.readExpected(wire.MsgSyncConfig)
		if err != nil {
			return fmt.Errorf("同步合并确认接收: %w", err)
		}
		ack, err := parseSyncConfig(body, fid)
		if err != nil {
			return s.fail(fid, "bad_config", "%v", err)
		}
		if ack.IndexID != mergedID || ack.MaxSeq != seqMerged {
			return s.fail(fid, "merge_mismatch", "合并结果不一致: 本端 %s/%d 对端确认 %s/%d", mergedID, seqMerged, ack.IndexID, ack.MaxSeq)
		}
		if s.opt.OnMergePlan != nil {
			if err := s.opt.OnMergePlan(fid, plan); err != nil {
				return s.fail(fid, "materialize_failed", "%v", err)
			}
		}
		if err := idx.applyMerged(mergedID, mergedEntries); err != nil {
			return s.fail(fid, "apply_failed", "%v", err)
		}
		if s.cur != nil {
			s.cur.Conflicts = len(plan.Conflicts)
		}
		s.res.ConflictPlans[fid] = plan
		if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: mergedID, MaxSeq: seqMerged}); err != nil {
			return fmt.Errorf("同步合并收尾确认发送: %w", err)
		}
		return nil
	}

	// 响应者：先收发起者快照，再发本地快照，然后读提案/核对/物化/应用/确认。
	if err := s.checkPeer(fid); err != nil {
		return err
	}
	remoteID, remoteSeq, remoteEntries, err := s.recvFullSnapshot(fid)
	if err != nil {
		return err
	}
	if s.cur != nil {
		s.cur.ModeRecv = "merge"
		s.cur.RecvEntries = len(remoteEntries)
	}
	localID, localSeq, localEntries := idx.state()
	if err := s.checkPeer(fid); err != nil {
		return err
	}
	if err := s.sendFullPush(fid, localID, localSeq, localEntries); err != nil {
		return err
	}
	if s.cur != nil {
		s.cur.ModeSent = "merge"
		s.cur.SentEntries = len(localEntries)
	}
	body, err := s.readExpected(wire.MsgSyncConfig)
	if err != nil {
		return fmt.Errorf("同步合并提案接收: %w", err)
	}
	prop, err := parseSyncConfig(body, fid)
	if err != nil {
		return s.fail(fid, "bad_config", "%v", err)
	}
	mergedID, mergedEntries, plan, err := mergeSyncFolder(fid, localID, localSeq, localEntries, remoteID, remoteSeq, remoteEntries)
	if err != nil {
		return s.fail(fid, "merge_failed", "%v", err)
	}
	seqMerged := uint64(len(mergedEntries))
	if prop.IndexID != mergedID || prop.MaxSeq != seqMerged {
		return s.fail(fid, "merge_mismatch", "合并结果不一致: 本端 %s/%d 对端提案 %s/%d", mergedID, seqMerged, prop.IndexID, prop.MaxSeq)
	}
	if err := s.checkPeer(fid); err != nil {
		return err
	}
	if s.opt.OnMergePlan != nil {
		if err := s.opt.OnMergePlan(fid, plan); err != nil {
			return s.fail(fid, "materialize_failed", "%v", err)
		}
	}
	if err := idx.applyMerged(mergedID, mergedEntries); err != nil {
		return s.fail(fid, "apply_failed", "%v", err)
	}
	if s.cur != nil {
		s.cur.Conflicts = len(plan.Conflicts)
	}
	s.res.ConflictPlans[fid] = plan
	if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: mergedID, MaxSeq: seqMerged}); err != nil {
		return fmt.Errorf("同步合并确认发送: %w", err)
	}
	finalBody, err := s.readExpected(wire.MsgSyncConfig)
	if err != nil {
		return fmt.Errorf("同步合并收尾确认接收: %w", err)
	}
	fin, err := parseSyncConfig(finalBody, fid)
	if err != nil {
		return s.fail(fid, "bad_config", "%v", err)
	}
	if fin.IndexID != mergedID || fin.MaxSeq != seqMerged {
		// 发起者已返回：此处不再写错误帧（避免对端已关流时写阻塞）；本地报错。
		return fmt.Errorf("对端收尾确认不符: %s/%d（期望 %s/%d）", fin.IndexID, fin.MaxSeq, mergedID, seqMerged)
	}
	return nil
}

func (s *syncSession) sendFullPush(fid, iid string, seqTo uint64, entries []SyncEntry) error {
	parts, err := splitSyncEntries(entries)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		parts = [][]SyncEntry{{}} // 空快照也发一帧明确 index_id/seq_to
	}
	for i, part := range parts {
		msg := SyncIndex{FolderID: fid, IndexID: iid, SeqTo: seqTo, Entries: part, More: i < len(parts)-1}
		if err := s.writeMsg(wire.MsgSyncIndex, msg); err != nil {
			return fmt.Errorf("索引快照发送: %w", err)
		}
		if s.cur != nil {
			s.cur.SentIndexFrames++
		}
	}
	return nil
}

func splitSyncEntries(entries []SyncEntry) ([][]SyncEntry, error) {
	const overhead = 512
	maxBody := wire.MaxMessageSize - 1 // 留给 type 前缀
	var parts [][]SyncEntry
	var cur []SyncEntry
	size := overhead
	for _, e := range entries {
		b, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		if overhead+len(b) > maxBody {
			return nil, fmt.Errorf("同步条目 %q 编码 %d 字节超出单帧上限", e.Name, len(b))
		}
		if len(cur) > 0 && (size+len(b) > syncFragmentTarget || size+len(b) > maxBody) {
			parts = append(parts, cur)
			cur = nil
			size = overhead
		}
		cur = append(cur, e)
		size += len(b) + 1
	}
	if len(cur) > 0 {
		parts = append(parts, cur)
	}
	return parts, nil
}

// recvFullSnapshot 接收对端完整索引快照（分片聚合 + 校验 + 限额 + CheckPeer）。
// 中途错误先 drain 剩余分片再回 SyncError（防半双工互阻塞）。
func (s *syncSession) recvFullSnapshot(fid string) (string, uint64, []SyncEntry, error) {
	body, err := s.readExpected(wire.MsgSyncIndex)
	if err != nil {
		return "", 0, nil, fmt.Errorf("索引快照接收: %w", err)
	}
	var (
		totalBytes int
		all        = make([]SyncEntry, 0)
		seen       = map[string]bool{}
		expIndexID string
		expSeqTo   uint64
		saw        bool
		lastMore   bool
	)
	failWith := func(code, format string, args ...any) (string, uint64, []SyncEntry, error) {
		if lastMore {
			s.drainPushFragments(wire.MsgSyncIndex, true)
			lastMore = false
		}
		err := s.fail(fid, code, format, args...)
		return "", 0, nil, err
	}
	for {
		totalBytes += len(body)
		if totalBytes > maxSyncTotalBytes {
			return failWith("index_too_large", "索引快照累计 %d 字节 > 上限 %d", totalBytes, maxSyncTotalBytes)
		}
		var msg SyncIndex
		if err := json.Unmarshal(body, &msg); err != nil {
			return failWith("bad_index", "SyncIndex JSON 非法: %v", err)
		}
		lastMore = msg.More
		mfid, err := normalizeSyncFolderID(msg.FolderID)
		if err != nil || mfid != fid {
			return failWith("bad_index", "SyncIndex folder_id 不符")
		}
		iid, err := normalizeSyncIndexID(msg.IndexID)
		if err != nil {
			return failWith("bad_index", "SyncIndex index_id 非法: %v", err)
		}
		if !saw {
			expIndexID, expSeqTo, saw = iid, msg.SeqTo, true
		} else if iid != expIndexID || msg.SeqTo != expSeqTo {
			return failWith("bad_index", "分片 index_id/seq_to 不一致")
		}
		if len(all)+len(msg.Entries) > maxSyncEntries {
			return failWith("index_too_large", "索引快照条目 %d > 上限 %d", len(all)+len(msg.Entries), maxSyncEntries)
		}
		if s.opt.CheckPeer != nil {
			if err := s.opt.CheckPeer(); err != nil {
				return failWith("peer_denied", "对端不可信/已撤销: %v", err)
			}
		}
		for _, e := range msg.Entries {
			if err := validateSyncEntry(e, expSeqTo); err != nil {
				return failWith("bad_index", "%v", err)
			}
			if seen[e.Name] {
				return failWith("bad_index", "索引快照重复条目: %s", e.Name)
			}
			seen[e.Name] = true
			all = append(all, e)
		}
		if s.cur != nil {
			s.cur.RecvIndexFrames++
		}
		if !msg.More {
			lastMore = false
			break
		}
		body, err = s.readExpected(wire.MsgSyncIndex)
		if err != nil {
			return "", 0, nil, fmt.Errorf("索引快照分片接收: %w", err)
		}
	}
	if !saw {
		return "", 0, nil, s.fail(fid, "bad_index", "空索引快照缺失")
	}
	return expIndexID, expSeqTo, all, nil
}
