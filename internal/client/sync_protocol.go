package client

// Layer B P2 同步子协议 v0：索引交换（wire v6 MsgSync* 20–25，
// docs/WIRE-V6-SYNC-DESIGN-DRAFT.md §4）。
//
// 一轮同步在已建立/已认证的 wire 控制连接上运行（双向控制帧；节点 ID 小者
// 为发起者，半双工请求-应答避免双端同时写造成死锁）：
//
//	Hello（双向，sv=1 + node_id + folders）
//	对每个共同 folder（按 folder_id 排序）：
//	  Config（双向，index_id/max_seq）→ 发起者推变化（Index 全量分片 / IndexUpdate
//	  增量分片 / Config 空操作）→ 对端应用并回 Config 确认 → 对端反向推变化 →
//	  发起者应用并回 Config 确认。
//
// 规则（v0）：
//   - index_id 相同才做增量（base_seq=max_seq，seq 单调校验）；
//   - 对端空索引（max_seq=0）接受发送方全量快照并采纳其 index_id；
//   - 非空异 index_id 返回可读 MsgSyncError{index_id_mismatch}（冲突/重建归 P4）；
//   - 全量分片 target=512KiB、单帧 ≤1MB；累计 ≤10 万条 / ≤64MiB（超限回 MsgSyncError）；
//   - 每次发送/应用前调用 CheckPeer（P1 撤销/信任 fresh 复查，防 TOCTOU）；
//   - 未知消息类型/非法条目/重复 name/越界 seq 一律显式 MsgSyncError + 失败。

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/pigeonbox/p2p/internal/wire"
)

// SyncSubprotocolVersion 同步子协议版本（独立于 wire protoVersion）。
const SyncSubprotocolVersion = 1

// SyncHello 同步握手消息（MsgSyncHello 20）。
type SyncHello struct {
	SV      int      `json:"sv"`
	NodeID  string   `json:"node_id"`
	Folders []string `json:"folders,omitempty"`
	Client  string   `json:"client,omitempty"`
}

// SyncConfig 文件夹索引身份/状态（MsgSyncConfig 21）。
type SyncConfig struct {
	FolderID string `json:"folder_id"`
	Label    string `json:"label,omitempty"`
	IndexID  string `json:"index_id"`
	MaxSeq   uint64 `json:"max_seq"`
}

// SyncIndex 全量索引快照分片（MsgSyncIndex 22）。
type SyncIndex struct {
	FolderID string      `json:"folder_id"`
	IndexID  string      `json:"index_id"`
	SeqTo    uint64      `json:"seq_to"`
	Entries  []SyncEntry `json:"entries"`
	More     bool        `json:"more,omitempty"`
}

// SyncIndexUpdate 增量索引分片（MsgSyncIndexUpdate 23）。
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
}

// SyncFolderStats 单文件夹本轮同步统计。
type SyncFolderStats struct {
	FolderID        string
	ModeSent        string // full | update | noop
	ModeRecv        string
	SentEntries     int
	RecvEntries     int
	SentIndexFrames int
	RecvIndexFrames int
}

// SyncSessionResult 一轮同步会话结果（双方各自填充）。
type SyncSessionResult struct {
	PeerNodeID    string
	MessagesSent  int
	MessagesRecv  int
	MaxFrameBytes int // 收发帧明文(含 type)最大字节数，用于分片上限断言
	Folders       []SyncFolderStats
}

type syncSession struct {
	ctrl      *wire.Conn
	opt       SyncSessionOptions
	selfID    string
	peerID    string
	initiator bool
	res       SyncSessionResult
	cur       *SyncFolderStats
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

// RunSyncSession 运行一轮同步索引交换（双向调用；双方使用同一控制连接的
// 两端，wire.Conn 方向标签由现有 snd/rcv 角色决定）。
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
	s := &syncSession{
		ctrl: ctrl, opt: opt, selfID: selfID, peerID: peerID,
		initiator: selfID < peerID,
	}
	s.res.PeerNodeID = peerID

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
	hello := SyncHello{SV: SyncSubprotocolVersion, NodeID: s.selfID, Folders: selfFolders, Client: s.opt.Client}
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
	return out, nil
}

func (s *syncSession) localConfig(idx *FolderIndex) SyncConfig {
	iid, seq, _ := idx.state()
	return SyncConfig{FolderID: idx.FolderID(), IndexID: iid, MaxSeq: seq}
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

func (s *syncSession) syncFolder(idx *FolderIndex) error {
	fid := idx.FolderID()
	if s.initiator {
		if err := s.checkPeer(fid); err != nil {
			return err
		}
		if err := s.writeMsg(wire.MsgSyncConfig, s.localConfig(idx)); err != nil {
			return fmt.Errorf("sync config 发送: %w", err)
		}
		peerBody, err := s.readExpected(wire.MsgSyncConfig)
		if err != nil {
			return fmt.Errorf("sync config 接收: %w", err)
		}
		peerCfg, err := parseSyncConfig(peerBody, fid)
		if err != nil {
			return s.fail(fid, "bad_config", "%v", err)
		}
		if err := s.pushAndAwaitAck(idx, peerCfg); err != nil {
			return err
		}
		return s.receivePeerPush(idx)
	}
	peerBody, err := s.readExpected(wire.MsgSyncConfig)
	if err != nil {
		return fmt.Errorf("sync config 接收: %w", err)
	}
	peerCfg, err := parseSyncConfig(peerBody, fid)
	if err != nil {
		return s.fail(fid, "bad_config", "%v", err)
	}
	if err := s.checkPeer(fid); err != nil {
		return err
	}
	if err := s.writeMsg(wire.MsgSyncConfig, s.localConfig(idx)); err != nil {
		return fmt.Errorf("sync config 发送: %w", err)
	}
	if err := s.receivePeerPush(idx); err != nil {
		return err
	}
	return s.pushAndAwaitAck(idx, peerCfg)
}

// pushAndAwaitAck 把本地变化推给对端（全量/增量/空操作）并等待对端 Config 确认。
func (s *syncSession) pushAndAwaitAck(idx *FolderIndex, peerCfg SyncConfig) error {
	fid := idx.FolderID()
	if err := s.checkPeer(fid); err != nil {
		return err
	}
	iid, seq, entries := idx.state()
	mode := "noop"
	switch {
	case len(entries) == 0:
		if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: iid, MaxSeq: seq}); err != nil {
			return fmt.Errorf("sync 空状态发送: %w", err)
		}
	case peerCfg.MaxSeq == 0:
		if err := s.sendFullPush(fid, iid, seq, entries); err != nil {
			return err
		}
		mode = "full"
	case peerCfg.IndexID != iid:
		return s.fail(fid, "index_id_mismatch", "index_id 失配: 本地 %s 对端 %s", iid, peerCfg.IndexID)
	case peerCfg.MaxSeq < seq:
		upd := make([]SyncEntry, 0, len(entries))
		for _, e := range entries {
			if e.Seq > peerCfg.MaxSeq {
				upd = append(upd, e)
			}
		}
		if len(upd) == 0 {
			if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: iid, MaxSeq: seq}); err != nil {
				return fmt.Errorf("sync 空状态发送: %w", err)
			}
		} else {
			if err := s.sendUpdatePush(fid, iid, peerCfg.MaxSeq, seq, upd); err != nil {
				return err
			}
			mode = "update"
		}
	default:
		if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: iid, MaxSeq: seq}); err != nil {
			return fmt.Errorf("sync 空状态发送: %w", err)
		}
	}
	if s.cur != nil {
		s.cur.ModeSent = mode
	}
	body, err := s.readExpected(wire.MsgSyncConfig)
	if err != nil {
		return fmt.Errorf("sync 确认接收: %w", err)
	}
	ack, err := parseSyncConfig(body, fid)
	if err != nil {
		return fmt.Errorf("sync 确认解析: %w", err)
	}
	if mode == "full" || mode == "update" {
		if ack.IndexID != iid || ack.MaxSeq != seq {
			return fmt.Errorf("对端确认状态不符: index_id=%s max_seq=%d（期望 %s/%d）", ack.IndexID, ack.MaxSeq, iid, seq)
		}
	}
	return nil
}

func (s *syncSession) sendFullPush(fid, iid string, seqTo uint64, entries []SyncEntry) error {
	parts, err := splitSyncEntries(entries)
	if err != nil {
		return err
	}
	for i, part := range parts {
		msg := SyncIndex{FolderID: fid, IndexID: iid, SeqTo: seqTo, Entries: part, More: i < len(parts)-1}
		if err := s.writeMsg(wire.MsgSyncIndex, msg); err != nil {
			return fmt.Errorf("全量索引发送: %w", err)
		}
		if s.cur != nil {
			s.cur.SentIndexFrames++
			s.cur.SentEntries += len(part)
		}
	}
	return nil
}

func (s *syncSession) sendUpdatePush(fid, iid string, base, seqTo uint64, entries []SyncEntry) error {
	parts, err := splitSyncEntries(entries)
	if err != nil {
		return err
	}
	for i, part := range parts {
		msg := SyncIndexUpdate{FolderID: fid, IndexID: iid, BaseSeq: base, SeqTo: seqTo, Entries: part, More: i < len(parts)-1}
		if err := s.writeMsg(wire.MsgSyncIndexUpdate, msg); err != nil {
			return fmt.Errorf("增量索引发送: %w", err)
		}
		if s.cur != nil {
			s.cur.SentIndexFrames++
			s.cur.SentEntries += len(part)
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

func (s *syncSession) receivePeerPush(idx *FolderIndex) error {
	fid := idx.FolderID()
	typ, body, err := s.readFrame()
	if err != nil {
		return fmt.Errorf("同步推送接收: %w", err)
	}
	switch typ {
	case wire.MsgSyncConfig:
		var c SyncConfig
		if jerr := json.Unmarshal(body, &c); jerr != nil {
			return s.fail(fid, "bad_config", "config JSON 非法: %v", jerr)
		}
		cfid, err := normalizeSyncFolderID(c.FolderID)
		if err != nil || cfid != fid {
			return s.fail(fid, "bad_config", "config folder_id 不符")
		}
		if s.cur != nil {
			s.cur.ModeRecv = "noop"
		}
		if err := s.checkPeer(fid); err != nil {
			return err
		}
		iid, seq, _ := idx.state()
		if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: iid, MaxSeq: seq}); err != nil {
			return fmt.Errorf("同步确认发送: %w", err)
		}
		return nil
	case wire.MsgSyncError:
		var se SyncError
		_ = json.Unmarshal(body, &se)
		return fmt.Errorf("对端同步错误[%s]: %s", se.Code, se.Message)
	case wire.MsgSyncNeedFull:
		var nf SyncNeedFull
		_ = json.Unmarshal(body, &nf)
		return fmt.Errorf("对端请求全量重同步: %s", nf.Reason)
	case wire.MsgSyncIndex:
		return s.recvFullPush(fid, idx, body)
	case wire.MsgSyncIndexUpdate:
		return s.recvUpdatePush(fid, idx, body)
	default:
		return s.fail(fid, "unexpected_frame", "期望同步索引/配置帧, 得到 type=%d", typ)
	}
}

func (s *syncSession) recvFullPush(fid string, idx *FolderIndex, firstBody []byte) error {
	var (
		body       = firstBody
		totalBytes int
		all        = make([]SyncEntry, 0)
		seen       = map[string]bool{}
		expIndexID string
		expSeqTo   uint64
		saw        bool
		lastMore   bool
	)
	failWith := func(code, format string, args ...any) error {
		if lastMore {
			s.drainPushFragments(wire.MsgSyncIndex, true)
			lastMore = false
		}
		return s.fail(fid, code, format, args...)
	}
	for {
		totalBytes += len(body)
		if totalBytes > maxSyncTotalBytes {
			return failWith("index_too_large", "全量索引累计 %d 字节 > 上限 %d", totalBytes, maxSyncTotalBytes)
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
			return failWith("index_too_large", "全量索引条目 %d > 上限 %d", len(all)+len(msg.Entries), maxSyncEntries)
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
				return failWith("bad_index", "全量索引重复条目: %s", e.Name)
			}
			seen[e.Name] = true
			all = append(all, e)
		}
		if s.cur != nil {
			s.cur.RecvIndexFrames++
			s.cur.RecvEntries += len(msg.Entries)
		}
		if !msg.More {
			lastMore = false
			break
		}
		body, err = s.readExpected(wire.MsgSyncIndex)
		if err != nil {
			return fmt.Errorf("索引分片接收: %w", err)
		}
	}
	if err := idx.applyFull(expIndexID, expSeqTo, all); err != nil {
		return s.fail(fid, "apply_failed", "%v", err)
	}
	if s.cur != nil {
		s.cur.ModeRecv = "full"
	}
	iid, seq, _ := idx.state()
	if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: iid, MaxSeq: seq}); err != nil {
		return fmt.Errorf("同步确认发送: %w", err)
	}
	return nil
}

func (s *syncSession) recvUpdatePush(fid string, idx *FolderIndex, firstBody []byte) error {
	var (
		body       = firstBody
		totalBytes int
		all        = make([]SyncEntry, 0)
		seen       = map[string]bool{}
		expIndexID string
		expBase    uint64
		expSeqTo   uint64
		saw        bool
		lastMore   bool
	)
	failWith := func(code, format string, args ...any) error {
		if lastMore {
			s.drainPushFragments(wire.MsgSyncIndexUpdate, true)
			lastMore = false
		}
		return s.fail(fid, code, format, args...)
	}
	for {
		totalBytes += len(body)
		if totalBytes > maxSyncTotalBytes {
			return failWith("index_too_large", "增量索引累计 %d 字节 > 上限 %d", totalBytes, maxSyncTotalBytes)
		}
		var msg SyncIndexUpdate
		if err := json.Unmarshal(body, &msg); err != nil {
			return failWith("bad_index", "SyncIndexUpdate JSON 非法: %v", err)
		}
		lastMore = msg.More
		mfid, err := normalizeSyncFolderID(msg.FolderID)
		if err != nil || mfid != fid {
			return failWith("bad_index", "SyncIndexUpdate folder_id 不符")
		}
		iid, err := normalizeSyncIndexID(msg.IndexID)
		if err != nil {
			return failWith("bad_index", "SyncIndexUpdate index_id 非法: %v", err)
		}
		if msg.SeqTo < msg.BaseSeq {
			return failWith("bad_index", "增量 seq_to < base_seq")
		}
		if !saw {
			expIndexID, expBase, expSeqTo, saw = iid, msg.BaseSeq, msg.SeqTo, true
		} else if iid != expIndexID || msg.BaseSeq != expBase || msg.SeqTo != expSeqTo {
			return failWith("bad_index", "增量分片 index_id/base_seq/seq_to 不一致")
		}
		if len(all)+len(msg.Entries) > maxSyncEntries {
			return failWith("index_too_large", "增量索引条目 %d > 上限 %d", len(all)+len(msg.Entries), maxSyncEntries)
		}
		if s.opt.CheckPeer != nil {
			if err := s.opt.CheckPeer(); err != nil {
				return failWith("peer_denied", "对端不可信/已撤销: %v", err)
			}
		}
		for _, e := range msg.Entries {
			if e.Seq <= expBase || e.Seq > expSeqTo {
				return failWith("bad_index", "增量条目 %q seq=%d 越界 base=%d seq_to=%d", e.Name, e.Seq, expBase, expSeqTo)
			}
			if err := validateSyncEntry(e, expSeqTo); err != nil {
				return failWith("bad_index", "%v", err)
			}
			if seen[e.Name] {
				return failWith("bad_index", "增量重复条目: %s", e.Name)
			}
			seen[e.Name] = true
			all = append(all, e)
		}
		if s.cur != nil {
			s.cur.RecvIndexFrames++
			s.cur.RecvEntries += len(msg.Entries)
		}
		if !msg.More {
			lastMore = false
			break
		}
		body, err = s.readExpected(wire.MsgSyncIndexUpdate)
		if err != nil {
			return fmt.Errorf("增量分片接收: %w", err)
		}
	}
	if err := idx.applyUpdate(expIndexID, expBase, expSeqTo, all); err != nil {
		return s.fail(fid, "apply_failed", "%v", err)
	}
	if s.cur != nil {
		s.cur.ModeRecv = "update"
	}
	iid, seq, _ := idx.state()
	if err := s.writeMsg(wire.MsgSyncConfig, SyncConfig{FolderID: fid, IndexID: iid, MaxSeq: seq}); err != nil {
		return fmt.Errorf("同步确认发送: %w", err)
	}
	return nil
}
