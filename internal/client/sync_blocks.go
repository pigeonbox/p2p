package client

// Layer B P3 块交换引擎（wire v6 同步子协议 v0 扩展：MsgSyncRequest 26 /
// MsgSyncResponse 27 / MsgSyncBlock 28 / MsgSyncPullDone 29）。
//
// 口径（docs/WIRE-V6-SYNC-DESIGN-DRAFT.md §5）：
//   - 拉块模式：请求方按索引条目块表 {offset,size,sha256} 逐块向提供方请求；
//     块大小按「<2000 块」规则 128KiB–16MiB 二次幂选档；单帧数据分片 ≤256KiB；
//   - 提供方只服务本机共享 folder 索引内、非墓碑且块表精确匹配的块（防任意读）；
//     读取时拒绝符号链接；块内容 sha256 复验；
//   - 请求方只重传本地缺失/损坏块（块哈希逐块比对；支持 .sync-part 断点跨会话续传，
//     全部块校验通过后原子改名）；
//   - 双向会话：先 P2 索引交换（RunSyncSession），随后每个共同 folder 按 node_id
//     小者先拉后服、大者先服后拉（半双工，天然兼容中继单管道）；
//   - 每次拉/服前调用 CheckPeer（P1 撤销/信任 fresh 复查，防 TOCTOU）。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/oekit/concurrency/async"
	"github.com/pigeonbox/p2p/internal/wire"
)

const (
	// syncBlockChunkSize 块数据分片帧负载上限（设计稿 §4.4：中继单管道 ≤256KiB/帧）。
	syncBlockChunkSize = 256 << 10
)

// ChooseSyncBlockSize 按「<2000 块」规则在 128KiB–16MiB 二次幂档中选块大小。
func ChooseSyncBlockSize(size int64) int {
	const (
		minBlock = 128 << 10
		maxBlock = 16 << 20
	)
	b := minBlock
	for b < maxBlock && size > 0 && (size+int64(b)-1)/int64(b) >= 2000 {
		b <<= 1
	}
	return b
}

// ComputeSyncBlocks 流式计算文件块表（每块 sha256；拒绝符号链接/非普通文件）。
func ComputeSyncBlocks(filePath string, blockSize int) ([]SyncBlock, error) {
	if blockSize <= 0 || blockSize > maxSyncBlockBytes {
		return nil, fmt.Errorf("块大小非法: %d", blockSize)
	}
	fi, err := os.Lstat(filePath)
	if err != nil {
		return nil, err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("拒绝符号链接文件: %s", filePath)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("非普通文件: %s", filePath)
	}
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	size := fi.Size()
	if size == 0 {
		return nil, nil
	}
	// 单次分配复用缓冲（大小取 min(blockSize,size)），避免大文件逐块分配。
	bufSize := int64(blockSize)
	if size < bufSize {
		bufSize = size
	}
	buf := make([]byte, bufSize)
	var blocks []SyncBlock
	var off int64
	for off < size {
		want := int64(blockSize)
		if remain := size - off; remain < want {
			want = remain
		}
		chunk := buf[:want]
		if _, err := io.ReadFull(f, chunk); err != nil {
			return nil, fmt.Errorf("读取 %s @%d: %w", filePath, off, err)
		}
		sum := sha256.Sum256(chunk)
		blocks = append(blocks, SyncBlock{Offset: off, Size: want, SHA256: hex.EncodeToString(sum[:])})
		off += want
	}
	// 文件在扫描期间变长 ⇒ 拒绝（避免块表与大小不一致）
	var extra [1]byte
	if n, _ := f.Read(extra[:]); n > 0 {
		return nil, fmt.Errorf("文件在计算块表期间变长: %s", filePath)
	}
	return blocks, nil
}

// SyncBlockRequest 块请求（MsgSyncRequest 26）。
type SyncBlockRequest struct {
	FolderID string `json:"folder_id"`
	Name     string `json:"name"`
	Offset   int64  `json:"offset"`
	Size     int64  `json:"size"`
	SHA256   string `json:"sha256"`
}

// SyncBlockResponse 块响应头（MsgSyncResponse 27；OK 后随 MsgSyncBlock 数据帧）。
// 默认负载为原始块（Size 字节）；双方 hello 均声明 block_compress 且压缩收益
// 为正时，Compressed=true、WireSize=压缩后字节数，帧负载为 zstd(原始块)，
// Size/SHA256 始终描述原始块。
type SyncBlockResponse struct {
	FolderID   string `json:"folder_id"`
	Name       string `json:"name"`
	Offset     int64  `json:"offset"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
	OK         bool   `json:"ok"`
	Compressed bool   `json:"compressed,omitempty"`
	WireSize   int64  `json:"wire_size,omitempty"`
	Code       string `json:"code,omitempty"`
	Message    string `json:"message,omitempty"`
}

// SyncPullDone 一轮拉取结束哨兵（MsgSyncPullDone 29）；OK=false 表示请求方中止。
type SyncPullDone struct {
	FolderID string `json:"folder_id"`
	OK       bool   `json:"ok"`
	Message  string `json:"message,omitempty"`
}

// SyncFolderTransferStats 单文件夹块交换统计（拉取 + 提供两侧）。
type SyncFolderTransferStats struct {
	FolderID          string
	FilesUpdated      int
	FilesSkipped      int
	BlocksRequested   int
	BlocksReceived    int
	BytesReceived     int64
	BlocksServed      int
	BytesServed       int64
	WireBytesReceived int64 // 块线上负载字节（压缩时 < BytesReceived；不含响应头）
	WireBytesServed   int64 // 块线上负载字节（压缩时 < BytesServed）
	Streams           int   // 块交换实际使用的段流数（1=单流顺序；>1=直连 QUIC 并行，v0.49）
	Conflicts         int   // 合并阶段产生的并发冲突副本数（见 SyncFolderStats.Conflicts）
}

// 同步块专用 zstd 编解码器：DecodeAll 明文上限为 maxSyncBlockBytes（16MiB），
// 高于传输层 maxZstdDecodeBytes（2MiB）；CRC 关（外层 wire AEAD + 块 sha256 已覆盖）。
var (
	syncZEnc, _ = zstd.NewWriter(nil,
		zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(false))
	syncZDec, _ = zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxSyncBlockBytes))
)

// SyncFileSessionResult 同步索引 + 块交换会话结果。
type SyncFileSessionResult struct {
	Index   *SyncSessionResult
	Folders []SyncFolderTransferStats
}

type syncPeerError struct{ code, message string }

// syncLocalError 标记请求方本地错误（对端仍在等待下一请求/结束哨兵，需回 SyncError
// 让对端退出，避免半双工流上双侧互等）。
type syncLocalError struct{ err error }

func (e *syncLocalError) Error() string { return e.err.Error() }
func (e *syncLocalError) Unwrap() error { return e.err }

func localSyncErr(err error) error {
	if err == nil {
		return nil
	}
	return &syncLocalError{err: err}
}

func (e *syncPeerError) Error() string {
	if e.message != "" {
		return fmt.Sprintf("对端同步错误[%s]: %s", e.code, e.message)
	}
	return fmt.Sprintf("对端同步错误[%s]", e.code)
}

func syncErrFromBody(body []byte) error {
	var se SyncError
	_ = json.Unmarshal(body, &se)
	code := se.Code
	if code == "" {
		code = "error"
	}
	return &syncPeerError{code: code, message: se.Message}
}

func sendSyncBlockError(ctrl *wire.Conn, folderID, code, message string) error {
	b, err := json.Marshal(SyncError{FolderID: folderID, Code: code, Message: message})
	if err != nil {
		return err
	}
	_ = ctrl.WriteMsg(wire.MsgSyncError, b)
	return &syncPeerError{code: code, message: message}
}

func syncCheckPeer(check func() error, ctrl *wire.Conn, folderID string) error {
	if check == nil {
		return nil
	}
	if err := check(); err != nil {
		return sendSyncBlockError(ctrl, folderID, "peer_denied", "对端不可信/已撤销: "+err.Error())
	}
	return nil
}

func syncTargetPath(root, name string) (string, error) {
	if err := validateSyncEntryName(name); err != nil {
		return "", err
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	p := filepath.Join(absRoot, filepath.FromSlash(name))
	rel, err := filepath.Rel(absRoot, p)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("路径越界: %q", name)
	}
	// 逐段拒绝符号链接（防根内软链逃逸；不存在段允许后续创建）
	cur := absRoot
	for _, seg := range strings.Split(filepath.ToSlash(rel), "/") {
		cur = filepath.Join(cur, filepath.FromSlash(seg))
		if fi, lerr := os.Lstat(cur); lerr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return "", fmt.Errorf("拒绝符号链接路径: %s", cur)
			}
		} else if !os.IsNotExist(lerr) {
			return "", lerr
		}
	}
	return p, nil
}

// inspectMissingBlocks 返回 path 中缺失/损坏的块（文件不存在=全部缺失）。
func inspectMissingBlocks(path string, blocks []SyncBlock) ([]SyncBlock, error) {
	if fi, err := os.Lstat(path); err != nil {
		if os.IsNotExist(err) {
			return append([]SyncBlock(nil), blocks...), nil
		}
		return nil, err
	} else if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("拒绝符号链接文件: %s", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("非普通文件: %s", path)
	}
	var maxSize int64
	for _, b := range blocks {
		if b.Size > maxSize {
			maxSize = b.Size
		}
	}
	var buf []byte
	if maxSize > 0 {
		buf = make([]byte, maxSize)
	}
	var missing []SyncBlock
	for _, b := range blocks {
		if b.Size <= 0 || b.Offset < 0 {
			missing = append(missing, b)
			continue
		}
		if fi.Size() < b.Offset+b.Size {
			missing = append(missing, b)
			continue
		}
		chunk := buf[:b.Size]
		if _, err := f.ReadAt(chunk, b.Offset); err != nil {
			missing = append(missing, b)
			continue
		}
		sum := sha256.Sum256(chunk)
		if hex.EncodeToString(sum[:]) != b.SHA256 {
			missing = append(missing, b)
		}
	}
	return missing, nil
}

func copyLocalFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func replaceLocalFile(part, final string) error {
	if err := os.Rename(part, final); err == nil {
		return nil
	} else if _, statErr := os.Lstat(final); statErr == nil {
		_ = os.Remove(final)
		return os.Rename(part, final)
	} else {
		return err
	}
}

// RunSyncFileSession 一轮完整同步：先索引交换（RunSyncSession），再对每个共同
// folder 做双向拉块（先通后优/中继单管道均按顺序请求-应答）。roots: folder_id→本地根目录。
func RunSyncFileSession(ctrl *wire.Conn, opt SyncSessionOptions, roots map[string]string) (*SyncFileSessionResult, error) {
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
		if idx == nil || idx.FolderID() != nf {
			return nil, fmt.Errorf("folder %s 索引缺失或 folder_id 不符", nf)
		}
		folders[nf] = idx
	}
	opt.Folders = folders
	normRoots := make(map[string]string, len(folders))
	for fid := range folders {
		r := roots[fid]
		if strings.TrimSpace(r) == "" {
			for k, v := range roots {
				if nf, err := normalizeSyncFolderID(k); err == nil && nf == fid {
					r = v
					break
				}
			}
		}
		if strings.TrimSpace(r) == "" {
			return nil, fmt.Errorf("folder %s 缺少本地根目录", fid)
		}
		abs, err := filepath.Abs(r)
		if err != nil {
			return nil, fmt.Errorf("folder %s 根目录解析: %w", fid, err)
		}
		if fi, err := os.Stat(abs); err != nil || !fi.IsDir() {
			return nil, fmt.Errorf("folder %s 根目录不可用: %s", fid, abs)
		}
		normRoots[fid] = abs
	}

	if opt.OnMergePlan == nil {
		opt.OnMergePlan = func(fid string, plan *SyncFolderConflictPlan) error {
			root, ok := normRoots[fid]
			if !ok {
				return fmt.Errorf("folder %s 缺少本地根目录", fid)
			}
			return materializeSyncConflictPlan(root, plan)
		}
	}
	indexRes, err := RunSyncSession(ctrl, opt)
	res := &SyncFileSessionResult{Index: indexRes}
	if err != nil {
		return res, err
	}
	initiator := selfID < peerID
	compress := indexRes.PeerBlockCompress
	pool := newSyncSegPool(indexRes.PeerBlockStreams, opt)
	indexStats := make(map[string]SyncFolderStats, len(indexRes.Folders))
	for _, fs := range indexRes.Folders {
		indexStats[fs.FolderID] = fs
	}
	for _, fs := range indexRes.Folders {
		fid := fs.FolderID
		idx := folders[fid]
		if idx == nil {
			return res, fmt.Errorf("folder %s 索引缺失", fid)
		}
		root := normRoots[fid]
		st := SyncFolderTransferStats{FolderID: fid, Conflicts: indexStats[fid].Conflicts, Streams: pool.n}
		if initiator {
			if err := pullFolderBlocks(ctrl, fid, idx, root, opt.CheckPeer, &st, compress, pool); err != nil {
				res.Folders = append(res.Folders, st)
				return res, err
			}
			if err := serveFolderBlocks(ctrl, fid, idx, root, opt.CheckPeer, &st, compress, pool); err != nil {
				res.Folders = append(res.Folders, st)
				return res, err
			}
		} else {
			if err := serveFolderBlocks(ctrl, fid, idx, root, opt.CheckPeer, &st, compress, pool); err != nil {
				res.Folders = append(res.Folders, st)
				return res, err
			}
			if err := pullFolderBlocks(ctrl, fid, idx, root, opt.CheckPeer, &st, compress, pool); err != nil {
				res.Folders = append(res.Folders, st)
				return res, err
			}
		}
		res.Folders = append(res.Folders, st)
	}
	return res, nil
}

// 同步块并行段流（v0.49）：协商取双方 hello 宣告的较小值；≤1 或缺段流工厂
// 即单流顺序（中继/旧端/禁用开关/测试全走既有路径，wire 帧格式不变）。
const (
	syncMaxBlockStreams = 8
	syncSegOpenBudget   = 10 * time.Second // 拉侧打开全部段流的预算
	syncSegAcceptBudget = 30 * time.Second // 服务侧收段的预算（覆盖拉侧慢启动/回退）
	syncSegDrainBudget  = 30 * time.Second // PullDone 后等待段流协程收尾
)

type syncSegPool struct {
	n      int // 协商后的段流数（1=单流顺序）
	open   func(ctx context.Context, seg int) (*wire.Conn, error)
	accept func(ctx context.Context, seg int) (*wire.Conn, error)
}

func negotiatedSyncStreams(opt SyncSessionOptions, peerAdv int) int {
	if opt.DisableSyncStreams || opt.SegOpen == nil || opt.SegAccept == nil {
		return 1
	}
	// 协商=min(本端宣告, 对端宣告)；对端未宣告（0=旧端/对端禁用）⇒ 必须 1，
	// 否则两侧不对称（一侧并行开流、另一侧永远不收）⇒ 相位互等挂死。
	n := syncMaxBlockStreams
	if peerAdv < n {
		n = peerAdv
	}
	if n < 1 {
		n = 1
	}
	return n
}

func newSyncSegPool(peerAdv int, opt SyncSessionOptions) *syncSegPool {
	n := negotiatedSyncStreams(opt, peerAdv)
	if n <= 1 {
		return &syncSegPool{n: 1}
	}
	return &syncSegPool{n: n, open: opt.SegOpen, accept: opt.SegAccept}
}

func pullFolderBlocks(ctrl *wire.Conn, fid string, idx *FolderIndex, root string, checkPeer func() error, stats *SyncFolderTransferStats, compress bool, pool *syncSegPool) (retErr error) {
	if err := syncCheckPeer(checkPeer, ctrl, fid); err != nil {
		return err
	}
	// 本地预处理（无 wire）：空文件落盘/无块表条目跳过；其余进入「待拉文件」清单。
	entries := idx.Snapshot()
	type pullFile = SyncEntry
	var files []pullFile
	for _, e := range entries {
		if e.Deleted {
			continue
		}
		if e.Size == 0 && len(e.Blocks) == 0 {
			if err := ensureEmptySyncedFile(root, e.Name, stats); err != nil {
				_ = sendSyncBlockError(ctrl, fid, "pull_failed", err.Error())
				return err
			}
			continue
		}
		if len(e.Blocks) == 0 {
			continue // 条目未带块表：本阶段不搬运（扫描器写入块表后可同步）
		}
		files = append(files, e)
	}
	if pool != nil && pool.n > 1 && len(files) > 1 {
		if err := pullFolderBlocksParallel(ctrl, fid, root, checkPeer, stats, compress, pool, files); err == nil {
			return sendSyncPullDone(ctrl, fid)
		} else if !errors.Is(err, errSyncSegFallback) {
			return err
		}
		// errSyncSegFallback：段流不可用（打开失败等），整体回退单流顺序重拉。
		// 已被并行路径实际写过的文件在顺序路径里按块表校验自然跳过（幂等）。
	}
	for _, e := range files {
		if err := pullOneFileBlocks(ctrl, fid, e, root, checkPeer, stats, compress); err != nil {
			var le *syncLocalError
			if errors.As(err, &le) {
				_ = sendSyncBlockError(ctrl, fid, "pull_failed", le.Error())
			}
			return err
		}
	}
	return sendSyncPullDone(ctrl, fid)
}

// sendSyncPullDone 相位哨兵：无论并行/顺序路径，PullDone 恒走 ctrl（服务侧相位
// 结束唯一依据；漏发=服务侧永久挂等——测试实测过这个洞）。
func sendSyncPullDone(ctrl *wire.Conn, fid string) error {
	done, _ := json.Marshal(SyncPullDone{FolderID: fid, OK: true})
	if err := ctrl.WriteMsg(wire.MsgSyncPullDone, done); err != nil {
		return fmt.Errorf("同步拉取结束发送: %w", err)
	}
	return nil
}

// errSyncSegFallback 段流建立失败——回退单流顺序（幂等重拉）。
var errSyncSegFallback = errors.New("sync seg fallback")

// pullFolderBlocksParallel 按文件分区并行拉块（v0.49）：每文件整文件归一条段流
// （杜绝跨流写同一文件；.sync-part 续传状态仍单写者），文件按 Size 降序、名字
// 稳定排序后 round-robin 分配。任一段流打开失败 → 关闭已开段流并整体回退单流
// 顺序（幂等，已写入文件按块表校验自然跳过）。全部段流结束后才发 ctrl PullDone
// （相位边界不变；本函数只负责拉取，PullDone 由 pullFolderBlocks 发送）。
func pullFolderBlocksParallel(ctrl *wire.Conn, fid, root string, checkPeer func() error, stats *SyncFolderTransferStats, compress bool, pool *syncSegPool, files []SyncEntry) error {
	n := pool.n
	if len(files) < n {
		n = len(files)
	}
	ordered := append([]SyncEntry(nil), files...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Size != ordered[j].Size {
			return ordered[i].Size > ordered[j].Size
		}
		return ordered[i].Name < ordered[j].Name
	})
	openCtx, openCancel := context.WithTimeout(context.Background(), syncSegOpenBudget)
	conns := make([]*wire.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, err := pool.open(openCtx, i)
		if err != nil {
			openCancel()
			for _, oc := range conns {
				_ = oc.Close() // EOF ⇒ 服务侧段协程自然收尾
			}
			return fmt.Errorf("%w: seg%d 打开失败: %v", errSyncSegFallback, i, err)
		}
		conns = append(conns, c)
	}
	openCancel()

	var mu sync.Mutex
	firstErr := error(nil)
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		async.GoSafeLabeled("sync-pull-seg"+strconv.Itoa(i), func() {
			defer wg.Done()
			st := SyncFolderTransferStats{FolderID: stats.FolderID, Streams: stats.Streams}
			streamErr := error(nil)
			for j := i; j < len(ordered); j += len(conns) {
				if perr := pullOneFileBlocks(c, fid, ordered[j], root, checkPeer, &st, compress); perr != nil {
					var le *syncLocalError
					if errors.As(perr, &le) {
						_ = sendSyncBlockError(c, fid, "pull_failed", le.Error())
					}
					streamErr = perr
					break
				}
			}
			_ = c.Close() // EOF ⇒ 服务侧段协程收尾
			mu.Lock()
			defer mu.Unlock()
			stats.FilesUpdated += st.FilesUpdated
			stats.FilesSkipped += st.FilesSkipped
			stats.BlocksRequested += st.BlocksRequested
			stats.BlocksReceived += st.BlocksReceived
			stats.BytesReceived += st.BytesReceived
			stats.WireBytesReceived += st.WireBytesReceived
			if streamErr != nil && firstErr == nil {
				firstErr = streamErr
			}
		})
	}
	wg.Wait()
	return firstErr
}

func ensureEmptySyncedFile(root, name string, stats *SyncFolderTransferStats) error {
	target, err := syncTargetPath(root, name)
	if err != nil {
		return localSyncErr(err)
	}
	if fi, lerr := os.Lstat(target); lerr == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return localSyncErr(fmt.Errorf("拒绝符号链接: %s", target))
		}
		if fi.Mode().IsRegular() && fi.Size() == 0 {
			stats.FilesSkipped++
			return nil
		}
	} else if !os.IsNotExist(lerr) {
		return localSyncErr(lerr)
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return localSyncErr(err)
	}
	f, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return localSyncErr(err)
	}
	if err := f.Close(); err != nil {
		return localSyncErr(err)
	}
	stats.FilesUpdated++
	return nil
}

func pullOneFileBlocks(ctrl *wire.Conn, fid string, e SyncEntry, root string, checkPeer func() error, stats *SyncFolderTransferStats, compress bool) error {
	target, err := syncTargetPath(root, e.Name)
	if err != nil {
		return localSyncErr(err)
	}
	partPath := target + ".sync-part"
	// 选基础文件：优先 .sync-part（跨会话续传），否则已有目标文件（块级修复）
	inspect := ""
	if fi, lerr := os.Lstat(partPath); lerr == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return localSyncErr(fmt.Errorf("拒绝符号链接: %s", partPath))
		}
		inspect = partPath
	} else if !os.IsNotExist(lerr) {
		return localSyncErr(lerr)
	}
	if inspect == "" {
		if fi, lerr := os.Lstat(target); lerr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return localSyncErr(fmt.Errorf("拒绝符号链接: %s", target))
			}
			if fi.Mode().IsRegular() {
				inspect = target
			}
		} else if !os.IsNotExist(lerr) {
			return localSyncErr(lerr)
		}
	}
	var missing []SyncBlock
	needTrunc := false
	if inspect != "" {
		missing, err = inspectMissingBlocks(inspect, e.Blocks)
		if err != nil {
			return localSyncErr(err)
		}
		if len(missing) == 0 {
			if fi, serr := os.Lstat(inspect); serr == nil && fi.Size() != e.Size {
				needTrunc = true
			}
		}
	} else {
		missing = append([]SyncBlock(nil), e.Blocks...)
	}
	if len(missing) == 0 && !needTrunc {
		if inspect == partPath {
			if err := replaceLocalFile(partPath, target); err != nil {
				return localSyncErr(fmt.Errorf("同步落盘改名: %w", err))
			}
			stats.FilesUpdated++
		} else {
			stats.FilesSkipped++
		}
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return localSyncErr(err)
	}
	switch inspect {
	case "":
		f, cerr := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0o644)
		if cerr != nil {
			return localSyncErr(cerr)
		}
		_ = f.Close()
	case target:
		if err := copyLocalFile(target, partPath); err != nil {
			return localSyncErr(err)
		}
	}
	f, err := os.OpenFile(partPath, os.O_RDWR, 0o644)
	if err != nil {
		return localSyncErr(err)
	}
	for _, blk := range missing {
		if err := syncCheckPeer(checkPeer, ctrl, fid); err != nil {
			_ = f.Close()
			return err // syncCheckPeer 已向对端发 SyncError（*syncPeerError）
		}
		stats.BlocksRequested++
		data, rerr := requestBlockFromPeer(ctrl, fid, e.Name, blk, compress, stats)
		if rerr != nil {
			_ = f.Close()
			var le *syncLocalError
			if errors.As(rerr, &le) {
				_ = sendSyncBlockError(ctrl, fid, "block_failed", le.Error())
			}
			return rerr
		}
		if _, werr := f.WriteAt(data, blk.Offset); werr != nil {
			_ = f.Close()
			return localSyncErr(fmt.Errorf("写 %s: %w", partPath, werr))
		}
		stats.BlocksReceived++
		stats.BytesReceived += int64(len(data))
	}
	if err := f.Truncate(e.Size); err != nil {
		_ = f.Close()
		return localSyncErr(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return localSyncErr(err)
	}
	if err := f.Close(); err != nil {
		return localSyncErr(err)
	}
	// 落盘前全量块表复验（防基础文件损坏/短写）
	missing2, err := inspectMissingBlocks(partPath, e.Blocks)
	if err != nil {
		return localSyncErr(err)
	}
	if len(missing2) != 0 {
		return localSyncErr(fmt.Errorf("同步落盘校验失败: %s 仍有 %d 块不匹配", e.Name, len(missing2)))
	}
	if err := replaceLocalFile(partPath, target); err != nil {
		return localSyncErr(fmt.Errorf("同步落盘改名: %w", err))
	}
	stats.FilesUpdated++
	return nil
}

func requestBlockFromPeer(ctrl *wire.Conn, fid, name string, blk SyncBlock, compress bool, stats *SyncFolderTransferStats) ([]byte, error) {
	req := SyncBlockRequest{FolderID: fid, Name: name, Offset: blk.Offset, Size: blk.Size, SHA256: blk.SHA256}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, localSyncErr(err)
	}
	if err := ctrl.WriteMsg(wire.MsgSyncRequest, body); err != nil {
		return nil, fmt.Errorf("块请求发送: %w", err)
	}
	typ, rbody, err := ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return nil, fmt.Errorf("块响应接收: %w", err)
	}
	if typ == wire.MsgSyncError {
		return nil, syncErrFromBody(rbody)
	}
	if typ != wire.MsgSyncResponse {
		return nil, localSyncErr(fmt.Errorf("期望 sync_response 帧, 得到 type=%d", typ))
	}
	var resp SyncBlockResponse
	if err := json.Unmarshal(rbody, &resp); err != nil {
		return nil, localSyncErr(fmt.Errorf("块响应解析: %w", err))
	}
	rfid, err := normalizeSyncFolderID(resp.FolderID)
	if err != nil || rfid != fid || resp.Name != name || resp.Offset != blk.Offset || resp.Size != blk.Size || resp.SHA256 != blk.SHA256 {
		return nil, localSyncErr(fmt.Errorf("块响应与请求不符: %+v", resp))
	}
	if !resp.OK {
		code := resp.Code
		if code == "" {
			code = "error"
		}
		return nil, &syncPeerError{code: code, message: resp.Message}
	}
	if resp.Size <= 0 || resp.Size > maxSyncBlockBytes {
		return nil, localSyncErr(fmt.Errorf("块响应大小非法: %d", resp.Size))
	}
	wireLen := resp.Size
	if resp.Compressed {
		if !compress {
			return nil, localSyncErr(fmt.Errorf("块响应压缩未协商"))
		}
		if resp.WireSize <= 0 || resp.WireSize > resp.Size {
			return nil, localSyncErr(fmt.Errorf("块压缩大小非法: wire=%d raw=%d", resp.WireSize, resp.Size))
		}
		wireLen = resp.WireSize
	} else if resp.WireSize != 0 {
		return nil, localSyncErr(fmt.Errorf("未压缩块响应携带 wire_size=%d", resp.WireSize))
	}
	data := make([]byte, 0, wireLen)
	for int64(len(data)) < wireLen {
		typ, chunk, derr := ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
		if derr != nil {
			return nil, fmt.Errorf("块数据接收: %w", derr)
		}
		if typ == wire.MsgSyncError {
			return nil, syncErrFromBody(chunk)
		}
		if typ != wire.MsgSyncBlock {
			return nil, localSyncErr(fmt.Errorf("期望 sync_block 帧, 得到 type=%d", typ))
		}
		if len(chunk) == 0 || int64(len(chunk)) > syncBlockChunkSize || int64(len(data))+int64(len(chunk)) > wireLen {
			return nil, localSyncErr(fmt.Errorf("块数据分片非法: len=%d 已收=%d/%d", len(chunk), len(data), wireLen))
		}
		data = append(data, chunk...)
	}
	stats.WireBytesReceived += wireLen
	if resp.Compressed {
		plain, derr := syncZDec.DecodeAll(data, nil)
		if derr != nil {
			return nil, localSyncErr(fmt.Errorf("块 zstd 解压失败: %w", derr))
		}
		if int64(len(plain)) != resp.Size {
			return nil, localSyncErr(fmt.Errorf("块解压长度不符: %d != %d", len(plain), resp.Size))
		}
		data = plain
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != blk.SHA256 {
		return nil, localSyncErr(fmt.Errorf("块 sha256 校验失败"))
	}
	return data, nil
}

func serveFolderBlocks(ctrl *wire.Conn, fid string, idx *FolderIndex, root string, checkPeer func() error, stats *SyncFolderTransferStats, compress bool, pool *syncSegPool) error {
	// v0.49 并行段流：拉方开段流、本侧每流一个服务协程（段上只有请求/应答帧，
	// 无 PullDone——拉方以关流=EOF 收尾）；ctrl 仍承载顺序回退请求与 PullDone
	// 相位哨兵。段流服务错误不判相位失败（拉侧请求帧自会拿到错误应答）；
	// PullDone 后限时收尾，段流统计各自累计最后合并（避免并发写共享统计）。
	segCtx, segCancel := context.WithCancel(context.Background())
	defer segCancel()
	var segWG sync.WaitGroup
	var segMu sync.Mutex
	var segStats []SyncFolderTransferStats
	if pool != nil && pool.n > 1 {
		segWG.Add(1)
		async.GoSafeLabeled("sync-serve-seg-acceptor", func() {
			defer segWG.Done()
			accCtx, accCancel := context.WithTimeout(segCtx, syncSegAcceptBudget)
			defer accCancel()
			for i := 0; i < pool.n; i++ {
				c, err := pool.accept(accCtx, i)
				if err != nil {
					return // 预算内未到齐=拉侧回退单流/无可拉内容；静默退出（ctrl 顺序路径仍在）
				}
				segWG.Add(1)
				seg := i
				async.GoSafeLabeled("sync-serve-seg"+strconv.Itoa(seg), func() {
					defer segWG.Done()
					st := SyncFolderTransferStats{FolderID: stats.FolderID, Streams: stats.Streams}
					serveFolderBlocksSeg(c, fid, idx, root, checkPeer, &st, compress)
					segMu.Lock()
					segStats = append(segStats, st)
					segMu.Unlock()
				})
			}
		})
	}
	err := serveFolderBlocksCtrl(ctrl, fid, idx, root, checkPeer, stats, compress)
	segCancel() // 相位结束（含失败路径）：停掉未配齐的 accept
	if waitWGTimeout(&segWG, syncSegDrainBudget) {
		segMu.Lock()
		for i := range segStats {
			stats.BlocksServed += segStats[i].BlocksServed
			stats.BytesServed += segStats[i].BytesServed
			stats.WireBytesServed += segStats[i].WireBytesServed
		}
		segMu.Unlock()
	}
	return err
}

// waitWGTimeout 限时等待 WaitGroup（超时后等待协程自行滞留到实际收尾，调用方不再阻塞）。
func waitWGTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	async.GoSafeLabeled("sync-seg-drain-wait", func() {
		wg.Wait()
		close(done)
	})
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// serveFolderBlocksSeg 单条段流的服务循环：只有请求/应答帧；EOF（拉方关流）=
// 正常收尾；错误帧应答后收尾。段流错误不上抛（拉侧自会从请求应答拿到失败）。
func serveFolderBlocksSeg(c *wire.Conn, fid string, idx *FolderIndex, root string, checkPeer func() error, stats *SyncFolderTransferStats, compress bool) {
	for {
		typ, body, err := c.ReadMsgWithDeadline(ctrlWaitBudget)
		if err != nil {
			return // EOF=拉方关流收尾；其它错误拉侧自会感知，静默退出
		}
		switch typ {
		case wire.MsgSyncRequest:
			var req SyncBlockRequest
			if jerr := json.Unmarshal(body, &req); jerr != nil {
				_ = sendSyncBlockError(c, fid, "bad_request", "块请求 JSON 非法")
				return
			}
			if err := serveOneBlock(c, fid, idx, root, req, checkPeer, stats, compress); err != nil {
				return
			}
		case wire.MsgSyncError:
			return
		default:
			_ = sendSyncBlockError(c, fid, "unexpected_frame", fmt.Sprintf("段流期望 sync_request, 得到 type=%d", typ))
			return
		}
	}
}

// serveFolderBlocksCtrl ctrl 流服务循环（顺序路径 + PullDone 相位哨兵；并行时
// 段流承担请求/应答，ctrl 只见回退请求与哨兵）。
func serveFolderBlocksCtrl(ctrl *wire.Conn, fid string, idx *FolderIndex, root string, checkPeer func() error, stats *SyncFolderTransferStats, compress bool) error {
	for {
		typ, body, err := ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
		if err != nil {
			return fmt.Errorf("同步服务帧接收: %w", err)
		}
		switch typ {
		case wire.MsgSyncPullDone:
			var d SyncPullDone
			if jerr := json.Unmarshal(body, &d); jerr != nil {
				return sendSyncBlockError(ctrl, fid, "bad_done", "pull_done JSON 非法")
			}
			dfid, derr := normalizeSyncFolderID(d.FolderID)
			if derr != nil || dfid != fid {
				return sendSyncBlockError(ctrl, fid, "bad_done", "pull_done folder_id 不符")
			}
			if !d.OK {
				return &syncPeerError{code: "peer_aborted", message: d.Message}
			}
			return nil
		case wire.MsgSyncError:
			return syncErrFromBody(body)
		case wire.MsgSyncRequest:
			var req SyncBlockRequest
			if jerr := json.Unmarshal(body, &req); jerr != nil {
				return sendSyncBlockError(ctrl, fid, "bad_request", "块请求 JSON 非法")
			}
			if err := serveOneBlock(ctrl, fid, idx, root, req, checkPeer, stats, compress); err != nil {
				return err
			}
		default:
			return sendSyncBlockError(ctrl, fid, "unexpected_frame", fmt.Sprintf("期望 sync_request/pull_done, 得到 type=%d", typ))
		}
	}
}

func serveOneBlock(ctrl *wire.Conn, fid string, idx *FolderIndex, root string, req SyncBlockRequest, checkPeer func() error, stats *SyncFolderTransferStats, compress bool) error {
	if err := syncCheckPeer(checkPeer, ctrl, fid); err != nil {
		return err
	}
	rfid, err := normalizeSyncFolderID(req.FolderID)
	if err != nil || rfid != fid {
		return sendSyncBlockError(ctrl, fid, "bad_request", "块请求 folder_id 不符")
	}
	if err := validateSyncEntryName(req.Name); err != nil {
		return sendSyncBlockError(ctrl, fid, "bad_request", err.Error())
	}
	if req.Offset < 0 || req.Size <= 0 || req.Size > maxSyncBlockBytes {
		return sendSyncBlockError(ctrl, fid, "bad_request", "块范围非法")
	}
	if !isHexString(req.SHA256, 64) {
		return sendSyncBlockError(ctrl, fid, "bad_request", "块 sha256 非法")
	}
	entry, ok := idx.Get(req.Name)
	if !ok || entry.Deleted {
		return sendSyncBlockError(ctrl, fid, "not_found", "条目不存在或已删除")
	}
	found := false
	for _, b := range entry.Blocks {
		if b.Offset == req.Offset && b.Size == req.Size && b.SHA256 == req.SHA256 {
			found = true
			break
		}
	}
	if !found {
		return sendSyncBlockError(ctrl, fid, "block_not_found", "请求块不在条目块表中")
	}
	target, err := syncTargetPath(root, req.Name)
	if err != nil {
		return sendSyncBlockError(ctrl, fid, "path_invalid", err.Error())
	}
	fi, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return sendSyncBlockError(ctrl, fid, "file_missing", "提供方文件不存在")
		}
		return sendSyncBlockError(ctrl, fid, "read_failed", err.Error())
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
		return sendSyncBlockError(ctrl, fid, "path_invalid", "提供方路径非普通文件/符号链接")
	}
	f, err := os.Open(target)
	if err != nil {
		return sendSyncBlockError(ctrl, fid, "read_failed", err.Error())
	}
	data := make([]byte, req.Size)
	_, rerr := f.ReadAt(data, req.Offset)
	_ = f.Close()
	if rerr != nil {
		return sendSyncBlockError(ctrl, fid, "read_failed", rerr.Error())
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != req.SHA256 {
		return sendSyncBlockError(ctrl, fid, "hash_mismatch", "提供方文件块 sha256 与索引不符")
	}
	hdr := SyncBlockResponse{
		FolderID: fid, Name: req.Name, Offset: req.Offset, Size: req.Size, SHA256: req.SHA256, OK: true,
	}
	payload := data
	if compress && len(data) > 0 {
		if comp := syncZEnc.EncodeAll(data, nil); len(comp) > 0 && len(comp) < len(data) {
			payload = comp
			hdr.Compressed = true
			hdr.WireSize = int64(len(comp))
		}
	}
	resp, _ := json.Marshal(hdr)
	if err := ctrl.WriteMsg(wire.MsgSyncResponse, resp); err != nil {
		return fmt.Errorf("块响应头发送: %w", err)
	}
	for off := 0; off < len(payload); off += syncBlockChunkSize {
		end := off + syncBlockChunkSize
		if end > len(payload) {
			end = len(payload)
		}
		if err := ctrl.WriteMsg(wire.MsgSyncBlock, payload[off:end]); err != nil {
			return fmt.Errorf("块数据帧发送: %w", err)
		}
	}
	stats.BlocksServed++
	stats.BytesServed += req.Size
	stats.WireBytesServed += int64(len(payload))
	return nil
}
