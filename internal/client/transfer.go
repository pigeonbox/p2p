package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/retry"
	"github.com/pigeonbox/p2p/internal/wire"
)

// ---- 传输协议 v4:多文件/文件夹 manifest 流 ----
//
// 控制流帧序:
//
//	MsgManifest{files:[{id,name,size}...], compress, hash_after}   发→收
//	MsgAccept{accepted:[id...]}                                    收→发(逐文件授权,可部分接受)
//	对每个被接受文件(按 manifest 序):
//	  MsgMeta{name,size,sha256?} → MsgReady{offset} → chunk* →
//	  [MsgHash{id,sha256}(hash_after)] → MsgFileAck{id,ok}
//	MsgSwap{}            文件边界换源标记(先通后优:双方直连就绪后由发送方发出)
//	MsgFinal{ok}         全部完成
//
// compress=true:chunk/段数据帧负载为独立 zstd 帧(明文字节上哈希,与不压缩
// 一致);hash_after=true:meta 不带 sha256,发送方流式计算后补发(单遍发送,
// 免全文件预读)。互斥规则:hash_after 强制单流+禁续传(流式哈希依赖文件序,
// 多流乱序/续传前缀都无法流式拼合——多流沿用盘上重读定稿)。
//
// 路径安全:name 为发送侧相对路径(/ 分隔);接收方 sanitizeRel 拒绝绝对路径/
// .. 段/盘符,落盘恒在 dir 之下。
//
// 断点续传:接收方以既有部分文件字节数回 ready{offset};多流仅全新传输启用
// (多流半成品含零洞,续传恒单流顺序写)。

const chunkSize = 64 << 10

// 压缩模式单帧明文批量(zstd 摊薄帧头开销);小文件不划算。
// 阈值为变量:测试可收紧触发各路径(包内顺序用例,无并发改写)。
var (
	compressedChunkSize = 256 << 10
	minMultiStreamSize  = int64(8 << 20)
	maxDataStreams      = 3
	segOpenBudget       = 10 * time.Second
	compressMinTotal    = int64(1 << 20)
	hashAfterMinTotal   = int64(64 << 20)
	maxManifestFiles    = 10000
)

// ctrlWaitBudget **控制面**帧等待上限（2026-12-11，p2p 间歇挂死止血）。
//
// 为什么只管控制面、不管数据面：控制面帧（manifest / meta / MsgSwap / final）
// 是小帧、对端必在有限时间内回；数据面帧（chunk / seg）在大文件传输中可能
// 持续很久，给它套固定 deadline 会误杀正常传输。
//
// 为什么不做得更小：控制面等待跨越「对端可能在写盘/解压/全量校验」，且直连
// 路径下对端可能正忙于大文件传输 ⇒ 预算要留足余量，但仍远小于「永久等待」。
//
// 预算取值 180s 的依据（2026-12-11 复核）：最慢的控制面等待是 awaitFileAck
// ——它在**发送完整文件 chunk 之后**才等回执，对端此刻要落盘 + 可能做全量
// hash 校验（hash_after 模式）。测试用文件 8MB；CI 慢机 + -race 模式下
// 「传输 + 写盘 + 校验」叠加可达数十秒量级。60s 余量偏薄（慢盘/大文件可能
// 被误杀 ⇒ 把正常传输判成失败），180s 给足余量，同时仍远小于永久挂死
// （测试超时是 4 分钟量级，180s < 240s ⇒ 挂死仍会在测试超时前先报出明确错误）。
//
// 录到的挂死：整包 -race 跑 7 次有 2 次挂死（4 分钟测试超时），栈显示
// 发送侧在 listenFirst 等接收方拨入、接收侧在 recvAll 等 manifest ⇒ 双方
// 承载路径不一致（协议级根因，需承载路径协商才能根治）。本预算把这类
// 挂死变成**有明确超时的失败**，而不是整个进程/测试永久挂住。
const ctrlWaitBudget = 180 * time.Second

type manifestEntry struct {
	ID   int    `json:"id"`
	Name string `json:"name"` // 相对路径,/ 分隔
	Size int64  `json:"size"`
}

type manifestMsg struct {
	Files     []manifestEntry `json:"files"`
	Compress  bool            `json:"compress,omitempty"`
	HashAfter bool            `json:"hash_after,omitempty"`
	// More 本帧之后还有 manifest 分片(v5)。omitempty ⇒ 单片时不出该字段,
	// 与 v4 出帧逐字节一致;接收侧读到 false 即收齐。
	More bool `json:"more,omitempty"`
}

type acceptMsg struct {
	Accepted []int `json:"accepted"`
}

type readyMsg struct {
	Offset int64 `json:"offset"`
}

type finalMsg struct {
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

// hashMsg hash_after 模式:文件流结束后的全量 sha256(十六进制)。
type hashMsg struct {
	ID     int    `json:"id"`
	SHA256 string `json:"sha256"`
}

// fileAckMsg 单文件回执(成功/校验失败/写盘错误均走这里)。
type fileAckMsg struct {
	ID      int    `json:"id"`
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

type metaMsg struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type planMsg struct {
	Streams int `json:"streams"`
}

type segMsg struct {
	Start int64 `json:"start"`
}

var errPeerAborted = errors.New("对端中止传输")

// maxZstdDecodeBytes 单帧 zstd 解压明文上限（p2p#78）：发送侧单块明文为
// compressedChunkSize（256 KiB），留 8x 余量至 2 MiB，同时防高压缩比帧
// 触发单帧数百 MB 内存峰值或越界落盘。
const maxZstdDecodeBytes = 2 << 20

// zstd 编解码器:EncodeAll/DecodeAll 无状态,进程级复用且并发安全。
// WithEncoderCRC(false)：外层 wire AEAD + 每文件 sha256 已覆盖完整性，zstd 帧内
// xxhash64 CRC 冗余（省 4B/帧与校验 CPU）；标准 zstd 解码器可解码无 CRC 帧。
var (
	zEnc, _ = zstd.NewWriter(nil,
		zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(false))
	zDec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxZstdDecodeBytes))
)

// decodeChunk 对收到的 chunk 帧做可选 zstd 解压并检查剩余字节上限（p2p#78）。
// 双重防线：解码器 WithDecoderMaxMemory 截断百 MB 级解压炸弹；remaining 检查
// 确保单帧绝不越界写入磁盘或超出文件/段声明长度。
func decodeChunk(chunk []byte, compress bool, remaining int64) ([]byte, error) {
	if compress {
		plain, err := zDec.DecodeAll(chunk, nil)
		if err != nil {
			return nil, fmt.Errorf("chunk 解压: %w", err)
		}
		chunk = plain
	}
	if int64(len(chunk)) > remaining {
		return nil, fmt.Errorf("chunk 越界: 明文 %d 字节超过剩余 %d 字节", len(chunk), remaining)
	}
	return chunk, nil
}

// hashFileSHA256 流式计算文件 sha256 并校验文件确为 expectSize 字节。
func hashFileSHA256(filePath string, expectSize int64) (string, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.CopyN(h, f, expectSize)
	if err != nil || n != expectSize {
		return "", fmt.Errorf("大小不符或读取失败: %w", err)
	}
	var extra [1]byte
	if rn, rerr := f.Read(extra[:]); rn != 0 || !errors.Is(rerr, io.EOF) {
		return "", errors.New("文件大于预期")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// transferOpts 传输选项(manifest 宣告,双方按此执行)。
// Rename 仅接收侧本地策略（不入 manifest / wire），零值=现状覆盖/续传。
type transferOpts struct {
	Compress  bool
	HashAfter bool
	Rename    bool
}

// sendPolicy 发送侧本地过滤策略（零值=不过滤；仅在本地裁剪 manifest，wire 零改动）。
// 语义对齐 Croc：--exclude 大小写不敏感子串；--exclude-file 相对路径精确匹配。
type sendPolicy struct {
	Exclude      []string // 已转小写 trim
	ExcludeFiles []string // 已 ToSlash / trim / 去 ./
}

func newSendPolicy(exclude, excludeFiles []string) sendPolicy {
	var p sendPolicy
	for _, s := range exclude {
		s = strings.ToLower(strings.TrimSpace(s))
		if s != "" {
			p.Exclude = append(p.Exclude, s)
		}
	}
	for _, s := range excludeFiles {
		s = filepath.ToSlash(strings.TrimSpace(s))
		s = strings.TrimPrefix(s, "./")
		if s != "" && s != "." {
			p.ExcludeFiles = append(p.ExcludeFiles, s)
		}
	}
	return p
}

func (p sendPolicy) skip(name string) bool {
	if len(p.Exclude) == 0 && len(p.ExcludeFiles) == 0 {
		return false
	}
	lower := strings.ToLower(name)
	for _, s := range p.Exclude {
		if strings.Contains(lower, s) {
			return true
		}
	}
	for _, exact := range p.ExcludeFiles {
		if name == exact {
			return true
		}
	}
	return false
}

// filterSendEntries 按策略过滤条目并重排 ID（发送/接收按 manifest 序处理，
// ID 须连续唯一）；abs 与 entries 严格同序、同步裁剪；total 重算。
func filterSendEntries(entries []manifestEntry, abs []string, total int64, pol sendPolicy) ([]manifestEntry, []string, int64, error) {
	if len(pol.Exclude) == 0 && len(pol.ExcludeFiles) == 0 {
		return entries, abs, total, nil
	}
	outE := make([]manifestEntry, 0, len(entries))
	outA := make([]string, 0, len(entries))
	var outT int64
	for i, e := range entries {
		if pol.skip(e.Name) {
			continue
		}
		ne := e
		ne.ID = len(outE)
		outE = append(outE, ne)
		outA = append(outA, abs[i])
		outT += e.Size
	}
	if len(outE) == 0 {
		return nil, nil, 0, errors.New("没有可发送的文件")
	}
	return outE, outA, outT, nil
}

// recvPolicy 接收侧本地策略（零值=现状：覆盖/续传）。
type recvPolicy struct{ Rename bool }

// pickReceivePath 同名已存在时选第一个可用「name (n).ext」。
// 只判 final 是否存在：若候选 final 不存在但同名 .part 存在（上次中断），
// 仍选该候选以支持跨会话续传（.part 由后续既有续传逻辑接管）。
func pickReceivePath(out string) string {
	if _, err := os.Lstat(out); os.IsNotExist(err) {
		return out
	}
	ext := filepath.Ext(out)
	base := strings.TrimSuffix(out, ext)
	for i := 1; i < 100000; i++ {
		cand := fmt.Sprintf("%s (%d)%s", base, i, ext)
		if _, err := os.Lstat(cand); os.IsNotExist(err) {
			return cand
		}
	}
	return out
}

// srcGetter 传输源获取器:先通后优的文件边界升级换源点——调用方在直连就绪后
// 原子换出直连 xport,循环每文件重新取用。
type srcGetter func() *xport

// collectFiles 展开发送输入:目录递归为相对路径清单,单文件原样。
func collectFiles(paths []string) ([]manifestEntry, []string, int64, error) {
	var entries []manifestEntry
	var abs []string
	var total int64
	for _, p := range paths {
		st, err := os.Stat(p)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("%s: %w", p, err)
		}
		if !st.IsDir() {
			entries = append(entries, manifestEntry{ID: len(entries), Name: filepath.Base(p), Size: st.Size()})
			abs = append(abs, p)
			total += st.Size()
			continue
		}
		err = filepath.WalkDir(p, func(walkPath string, d os.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if d.IsDir() {
				return nil
			}
			rel, rerr := filepath.Rel(p, walkPath)
			if rerr != nil {
				return rerr
			}
			info, ierr := d.Info()
			if ierr != nil {
				return ierr
			}
			entries = append(entries, manifestEntry{
				ID:   len(entries),
				Name: path.Join(filepath.Base(p), filepath.ToSlash(rel)),
				Size: info.Size(),
			})
			abs = append(abs, walkPath)
			total += info.Size()
			return nil
		})
		if err != nil {
			return nil, nil, 0, err
		}
	}
	if len(entries) == 0 {
		return nil, nil, 0, errors.New("没有可发送的文件")
	}
	if len(entries) > maxManifestFiles {
		return nil, nil, 0, fmt.Errorf("文件数超上限 %d", maxManifestFiles)
	}
	return entries, abs, total, nil
}

// sanitizeRel 接收方路径消毒:拒绝绝对路径/父目录段/盘符/反斜杠,输出恒为
// dir 之下的相对路径。
func sanitizeRel(name string) (string, error) {
	return sanitizeRelForGOOS(name, runtime.GOOS)
}

// sanitizeRelForGOOS 可按目标平台测试的路径消毒实现：Windows 额外拒绝
// ADS 冒号/非法字符/结尾点空格/保留设备名。
func sanitizeRelForGOOS(name, goos string) (string, error) {
	n := filepath.ToSlash(strings.TrimSpace(name))
	if n == "" || strings.HasPrefix(n, "/") || strings.Contains(n, "\\") {
		return "", fmt.Errorf("非法文件名: %q", name)
	}
	if filepath.VolumeName(n) != "" {
		return "", fmt.Errorf("非法文件名(盘符): %q", name)
	}
	// 盘符形态跨平台拦截("C:/..." 在非 Windows 平台 VolumeName 为空)
	if len(n) > 1 && n[1] == ':' && ((n[0] >= 'a' && n[0] <= 'z') || (n[0] >= 'A' && n[0] <= 'Z')) {
		return "", fmt.Errorf("非法文件名(盘符): %q", name)
	}
	clean := path.Clean(n)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("非法文件名(越界): %q", name)
	}
	if goos == "windows" {
		if err := validateWindowsRelPath(clean); err != nil {
			return "", fmt.Errorf("非法文件名(Windows 兼容): %q: %w", name, err)
		}
	}
	return clean, nil
}

// manifestPartTarget 单条 manifest 明文的目标上限(wire.MaxMessageSize 是
// 1MB 硬顶,取一半给 JSON 结构与字段前缀留余量)。分片后文件数与单帧上限
// 解耦——这是 v5 相对 v4 的实质增益。
const manifestPartTarget = 512 << 10

// splitManifestEntries 按**序列化后的真实字节**把条目切成多片。
// 逐条 marshal 求长(含转义)而非估算——估算漏了转义就会让单片超限。
// 单条即便超限也独占一片不拆(拆了接收侧也拼不回去),交由 WriteMsg 的
// 帧上限报错。
func splitManifestEntries(entries []manifestEntry) [][]manifestEntry {
	if len(entries) == 0 {
		return nil
	}
	const overhead = 256 // {"files":[…],"compress":true,"hash_after":true} 的结构开销+余量
	var (
		parts [][]manifestEntry
		cur   []manifestEntry
		size  = overhead
	)
	for _, e := range entries {
		b, err := json.Marshal(e)
		if err != nil {
			// 条目本身编不出来(类型不可能,防御)⇒ 独占一片,后续 WriteMsg 兜底
			b = nil
		}
		es := len(b) + 1 // + 逗号
		if len(cur) > 0 && size+es > manifestPartTarget {
			parts = append(parts, cur)
			cur, size = nil, overhead
		}
		cur = append(cur, e)
		size += es
	}
	if len(cur) > 0 {
		parts = append(parts, cur)
	}
	return parts
}

// sendAll 发送主流程(v5:manifest 分片)。
// pol 为可选本地过滤策略（--exclude/--exclude-file），缺省零值=不过滤。
func sendAll(getX srcGetter, paths []string, progress func(sent, total int64), boundary func() bool, pol ...sendPolicy) (int, error) {
	entries, absPaths, total, err := collectFiles(paths)
	if err != nil {
		return 0, err
	}
	var policy sendPolicy
	if len(pol) > 0 {
		policy = pol[0]
	}
	entries, absPaths, total, err = filterSendEntries(entries, absPaths, total, policy)
	if err != nil {
		return 0, err
	}
	useCompress := total >= compressMinTotal
	useHashAfter := total >= hashAfterMinTotal

	x := getX()
	// manifest 按 512KB 目标分片发送,文件数不受 wire 单帧 1MB 上限约束。
	// 协商强制双端同版 ⇒ 无需按 agreed 分流；单片时 more 不出字段。
	parts := splitManifestEntries(entries)
	for i, part := range parts {
		meta, _ := json.Marshal(manifestMsg{
			Files:     part,
			Compress:  useCompress,
			HashAfter: useHashAfter,
			More:      i < len(parts)-1,
		})
		if err := x.ctrl.WriteMsg(wire.MsgManifest, meta); err != nil {
			return 0, fmt.Errorf("manifest 发送(%d/%d): %w", i+1, len(parts), err)
		}
	}
	msgType, body, err := x.ctrl.ReadMsg()
	if err != nil {
		return 0, fmt.Errorf("accept 接收: %w", err)
	}
	if msgType != wire.MsgAccept {
		return 0, fmt.Errorf("期望 accept 帧,得到 type=%d", msgType)
	}
	var acc acceptMsg
	if err := json.Unmarshal(body, &acc); err != nil {
		return 0, fmt.Errorf("accept 解析: %w", err)
	}
	accepted := map[int]bool{}
	for _, id := range acc.Accepted {
		accepted[id] = true
	}

	opts := transferOpts{Compress: useCompress, HashAfter: useHashAfter}
	var sent, done atomic.Int64
	stopProgress := make(chan struct{})
	if progress != nil {
		async.GoSafeLabeled("transfer-progress-send", func() {
			t := time.NewTicker(200 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-stopProgress:
					progress(sent.Load(), total)
					return
				case <-t.C:
					progress(sent.Load(), total)
				}
			}
		})
	}

	count := 0
	for i, entry := range entries {
		if !accepted[entry.ID] {
			continue
		}
		if boundary != nil && boundary() {
			// 先通后优:直连就绪,在旧承载(中继)上发换源标记,再等**本侧直连
			// 承载**真的就位后换源(2026-10-28 实录)。
			//
			// ⚠️ 为什么必须等(与接收侧 awaitSwappedCarrier **对称**):
			//   换源后双方的读写流必须**同时**切到新承载。此前发送侧直接
			//   `x = getX()` ⇒ 拿到的是「store 前的旧承载」⇒ 发送侧留在旧流,
			//   而接收侧已切到新流 ⇒ 接收侧在新流上等 final ⇒ 60s 空闲超时
			//   (quic-go "no recent network activity")——本仓 CI 长期红在
			//   「final 接收: timeout」,同一根因已复发三轮。
			//   **方向性证据**:QUIC 角色是「发送方=服务端(listen/accept)、
			//   接收方=客户端(dial)」⇒ 接收方(dial)承载**先**就位、发送方
			//   (accept)**后**就位 ⇒ 发送侧抢跑拿到旧承载是**结构性偏高**的。
			//   ⇒ 等不到就在预算内**明确失败**(与接收侧同口径),而不是让对端
			//   在 60s 后收到一条与真实原因无关的超时。
			_ = x.ctrl.WriteMsg(wire.MsgSwap, nil)
			swapped, werr := awaitSwappedCarrier(getX, x)
			if werr != nil {
				close(stopProgress)
				return count, werr
			}
			x = swapped
			// progress 可能为 nil（recvAll 侧有 nil 保护，sendAll 侧此前没有 ⇒
			// 换源路径传 nil 会 panic）⇒ 这里与 recvAll 对齐。
			if progress != nil {
				progress(0, 0)
			}
		}
		// else 分支**不换源**:承载只在收到/发出 MsgSwap 时切换(2026-10-26 审计
		// P2 修复)——此前此处无条件 getX(),直连就绪瞬间(与 MsgSwap 之间)即
		// 擅自换承载,而对端还留在旧承载上 ⇒ 双方读写不同流 ⇒ 60s 超时卡死。
		f, ferr := os.Open(absPaths[i])
		if ferr != nil {
			close(stopProgress)
			return count, ferr
		}
		err := sendOneFile(x, f, entry, opts, func(d int64) { sent.Add(d) })
		_ = f.Close()
		if err != nil {
			close(stopProgress)
			return count, fmt.Errorf("%s: %w", entry.Name, err)
		}
		count++
		done.Add(1)
	}
	close(stopProgress)
	fin, _ := json.Marshal(finalMsg{OK: true, Message: fmt.Sprintf("%d 个文件", count)})
	// final 写在**本轮实际使用的承载**上（不是重新 getX()）：接收方是在它
	// 读文件的同一条承载上等 final（2026-10-26 审计 P2 修复）。重新取源会
	// 在「升级恰好在最后一个文件之后完成」时把 final 写到对端没在读的另一
	// 条承载上 ⇒ 对端 60s 超时。
	if err := x.ctrl.WriteMsg(wire.MsgFinal, fin); err != nil {
		return count, fmt.Errorf("final 发送: %w", err)
	}
	return count, nil
}

// sendOneFile 单文件:meta → ready → chunks(多流视规则) → [hash] → ack。
func sendOneFile(x *xport, f *os.File, entry manifestEntry, opts transferOpts, progress func(int64)) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() != entry.Size {
		return fmt.Errorf("文件大小变化 %d→%d(发送中勿改动)", entry.Size, st.Size())
	}

	var expectHash string
	if !opts.HashAfter {
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return err
		}
		expectHash = hex.EncodeToString(h.Sum(nil))
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}

	meta, _ := json.Marshal(metaMsg{Name: entry.Name, Size: st.Size(), SHA256: expectHash})
	if err := x.ctrl.WriteMsg(wire.MsgMeta, meta); err != nil {
		return fmt.Errorf("meta 发送: %w", err)
	}
	msgType, body, err := x.ctrl.ReadMsg()
	if err != nil {
		return fmt.Errorf("ready 接收: %w", err)
	}
	if msgType != wire.MsgReady {
		return fmt.Errorf("期望 ready 帧,得到 type=%d", msgType)
	}
	var ready readyMsg
	if err := json.Unmarshal(body, &ready); err != nil {
		return fmt.Errorf("ready 解析: %w", err)
	}
	if ready.Offset < 0 || ready.Offset > st.Size() {
		return fmt.Errorf("对端 offset 非法: %d", ready.Offset)
	}
	if _, err := f.Seek(ready.Offset, io.SeekStart); err != nil {
		return err
	}

	var hasher hash.Hash
	if opts.HashAfter {
		hasher = sha256.New() // 流式累计(offset 恒 0,见互斥规则)
	}

	remaining := st.Size() - ready.Offset
	useMulti := !opts.HashAfter && x.open != nil && ready.Offset == 0 && remaining >= minMultiStreamSize
	if useMulti {
		if err := sendFileMulti(x, f, st.Size(), opts, progress); err != nil {
			return err
		}
	} else {
		if err := streamChunks(x.ctrl, f, ready.Offset, st.Size(), opts, hasher, progress); err != nil {
			return err
		}
	}

	if opts.HashAfter {
		hm, _ := json.Marshal(hashMsg{ID: entry.ID, SHA256: hex.EncodeToString(hasher.Sum(nil))})
		if err := x.ctrl.WriteMsg(wire.MsgHash, hm); err != nil {
			return fmt.Errorf("hash 发送: %w", err)
		}
	}
	return awaitFileAck(x.ctrl, entry.ID)
}

// streamChunks 单流顺序发送(压缩可选;hasher 非空时流式累计明文)。
func streamChunks(ctrl *wire.Conn, f *os.File, from, to int64, opts transferOpts, hasher hash.Hash, progress func(int64)) error {
	size := chunkSize
	if opts.Compress {
		size = compressedChunkSize
	}
	buf := make([]byte, size)
	for pos := from; pos < to; {
		n := int64(len(buf))
		if remain := to - pos; remain < n {
			n = remain
		}
		if _, err := f.ReadAt(buf[:n], pos); err != nil {
			return err
		}
		if hasher != nil {
			hasher.Write(buf[:n])
		}
		payload := buf[:n]
		if opts.Compress {
			payload = zEnc.EncodeAll(buf[:n], nil)
		}
		if err := ctrl.WriteMsg(wire.MsgChunk, payload); err != nil {
			return fmt.Errorf("chunk 发送: %w", err)
		}
		pos += n
		if progress != nil {
			progress(n)
		}
	}
	return nil
}

// awaitFileAck 等待单文件回执。
func awaitFileAck(ctrl *wire.Conn, id int) error {
	// 控制面有界读（2026-12-11）：fileAck 是强制协议帧，对端必回。
	msgType, body, err := ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return fmt.Errorf("fileAck 接收: %w", err)
	}
	if msgType != wire.MsgFileAck {
		return fmt.Errorf("期望 fileAck 帧,得到 type=%d", msgType)
	}
	var ack fileAckMsg
	if err := json.Unmarshal(body, &ack); err != nil {
		return fmt.Errorf("fileAck 解析: %w", err)
	}
	if ack.ID != id {
		return fmt.Errorf("fileAck id 不符: %d≠%d", ack.ID, id)
	}
	if !ack.OK {
		return fmt.Errorf("对端校验失败: %s", ack.Message)
	}
	return nil
}

// swapCarrierWaitBudget 等新承载就位的上限（2026-10-26）。
//
// 背景：换源（MsgSwap）时**发送侧**已切到直连承载，而**接收侧**的直连承载
// 由升级协程异步 store ⇒ 可能晚一个调度片才就位。此时 getX() 返回的还是旧
// 承载 ⇒ 双方读写不同流 ⇒ 对端空闲超时（CI 上表现为「final 接收: timeout」，
// 60s 后才失败 ⇒ 极难定位）。⇒ 给一个**有界**的等待窗口。
const swapCarrierWaitBudget = 5 * time.Second

// awaitSwappedCarrier 等发送侧换源后的**新承载**就位。
//
// 返回与 old **不同**的那条承载；若在预算内没等到 ⇒ 返回明确错误
// （而不是让调用方拿着旧承载去读、再等 60s 超时得到一条无关的错误信息）。
//
// 收编 oekit/concurrency/retry.Poll(2026-11-02)：2ms 定间隔 + swapCarrierWaitBudget
// 墙钟上限，与原手搓循环形状逐位对应（cond 先行、先查条件后查超时）。cond 不回错、
// ctx 不取消 ⇒ Poll 只可能回 nil/ErrTimeout，超时映射回原专用错误文案（逐字不变）。
func awaitSwappedCarrier(getX srcGetter, old *xport) (*xport, error) {
	if getX == nil {
		return nil, errors.New("swap 后等待新承载: 取源函数为空")
	}
	const step = 2 * time.Millisecond
	var fresh *xport
	err := retry.Poll(context.Background(), step, swapCarrierWaitBudget, func() (bool, error) {
		cur := getX()
		if cur != nil && cur != old {
			fresh = cur
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		return nil, fmt.Errorf("swap 后等待新承载就位超时(%.0fs):发送侧已换源,本侧直连承载未就位(升级协程未 store)——双方读写不同流", swapCarrierWaitBudget.Seconds())
	}
	return fresh, nil
}

// recvAll 接收主流程(v5:manifest 可能分片)。choose 非 nil 时由调用方
// 决定接受哪些文件(部分接受)。rp 为可选本地接收策略（缺省零值=现状覆盖）。
func recvAll(getX srcGetter, dir string, choose func(mf manifestMsg) []manifestEntry, progress func(got, total int64), rp ...recvPolicy) ([]string, error) {
	x := getX()
	msgType, body, err := x.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return nil, fmt.Errorf("manifest 接收: %w", err)
	}
	return recvAllAfterFirst(x, getX, dir, choose, progress, msgType, body, rp...)
}

// recvAllAfterFirst 接收主流程（wire v6 起首帧由 postGateRecv 统一读取后
// 分流 manifest/text；本函数接收已读出的首帧断片与初始承载，其余分片继续
// 从控制流读；换源仍经 getX 等待新承载）。
func recvAllAfterFirst(x *xport, getX srcGetter, dir string, choose func(mf manifestMsg) []manifestEntry, progress func(got, total int64), firstType byte, firstBody []byte, rp ...recvPolicy) ([]string, error) {
	var rpol recvPolicy
	if len(rp) > 0 {
		rpol = rp[0]
	}
	// 读到 more=false 为止。单片时循环体只跑一次,与 v4 行为一致;条目
	// 逐片累积后再统一验(跨片重复 ID 也在同一 seen 表里查得出)。
	// 累积上限在环内就地判——不让对端用无尽分片把内存拖爆。
	var mf manifestMsg
	for part := 0; ; part++ {
		var msgType byte
		var body []byte
		if part == 0 {
			msgType, body = firstType, firstBody
		} else {
			// 控制面有界读（2026-12-11）：manifest 必在有限时间内回；此前
			// 纯 io.ReadFull ⇒ 对端走岔承载路径时永久阻塞（实测整包 -race
			// 7 次有 2 次挂死 4 分钟超时）。超时映射回既有文案，调用方语义不变。
			var err error
			msgType, body, err = x.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
			if err != nil {
				return nil, fmt.Errorf("manifest 接收: %w", err)
			}
		}
		if msgType != wire.MsgManifest {
			return nil, fmt.Errorf("期望 manifest 帧,得到 type=%d", msgType)
		}
		var seg manifestMsg
		if err := json.Unmarshal(body, &seg); err != nil {
			return nil, fmt.Errorf("manifest 解析: %w", err)
		}
		if part == 0 {
			mf.Compress, mf.HashAfter = seg.Compress, seg.HashAfter
		}
		mf.Files = append(mf.Files, seg.Files...)
		if len(mf.Files) > maxManifestFiles {
			return nil, fmt.Errorf("manifest 非法: %d 个文件", len(mf.Files))
		}
		if !seg.More {
			break
		}
	}
	if len(mf.Files) == 0 {
		return nil, fmt.Errorf("manifest 非法: %d 个文件", len(mf.Files))
	}
	seen := map[int]bool{}
	for _, e := range mf.Files {
		if seen[e.ID] || e.Name == "" || e.Size < 0 {
			return nil, fmt.Errorf("manifest 条目非法: %+v", e)
		}
		seen[e.ID] = true
	}
	accepted := mf.Files
	if choose != nil {
		// 接收方必须与发送方**同序**处理文件：发送方恒按 manifest 序发送，
		// 接收方按 accepted 列表顺序取条目（e = accepted[0]）。
		// 2026-10-26 审计 P1 修复：此前直接用 choose() 的返回值（用户输入
		// 顺序），降序输入（如 "2,1"）会让首个回执带上非首个文件的 ID ⇒
		// 发送侧 fileAck id 不符 ⇒ 整场传输失败（文件其实已落盘）。
		// 归一：按 manifest 序重建（同时天然去重、忽略清单外条目）。
		picked := map[int]bool{}
		for _, e := range choose(mf) {
			picked[e.ID] = true
		}
		accepted = nil
		for _, e := range mf.Files {
			if picked[e.ID] {
				accepted = append(accepted, e)
			}
		}
	}
	ids := make([]int, 0, len(accepted))
	var total int64
	for _, e := range accepted {
		ids = append(ids, e.ID)
		total += e.Size
	}
	acc, _ := json.Marshal(acceptMsg{Accepted: ids})
	if err := x.ctrl.WriteMsg(wire.MsgAccept, acc); err != nil {
		return nil, fmt.Errorf("accept 发送: %w", err)
	}

	opts := transferOpts{Compress: mf.Compress, HashAfter: mf.HashAfter, Rename: rpol.Rename}
	var got atomic.Int64
	stopProgress := make(chan struct{})
	if progress != nil {
		async.GoSafeLabeled("transfer-progress-recv", func() {
			t := time.NewTicker(200 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-stopProgress:
					progress(got.Load(), total)
					return
				case <-t.C:
					progress(got.Load(), total)
				}
			}
		})
	}

	var out []string
	for range accepted {
		// 边界:先读一帧——若是 MsgSwap 则换源(先通后优),否则即为下一文件的 meta。
		// 承载**不由本地状态决定**：收到对端 MsgSwap 才换(2026-10-26 审计 P2
		// 修复)——此前循环开头无条件 getX(),接收侧按本地 sw.cur 抢跑换源,
		// 与发送侧换源时刻差一个调度片 ⇒ 双方读写不同流 ⇒ 60s 超时卡死。
		nextType, nextBody, err := x.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
		if err != nil {
			close(stopProgress)
			return out, fmt.Errorf("meta 接收: %w", err)
		}
		if nextType == wire.MsgSwap {
			// 换源必须等**新承载真的就位**（2026-10-26 实录）：
			// 收到 MsgSwap 只说明**发送侧**已换源；接收侧自己的直连承载可能
			// **还没 store 完**（升级协程与读协程差一个调度片）⇒ 此时 getX()
			// 返回的还是**旧承载** ⇒ 双方读写不同流 ⇒ 对端 60s 空闲超时
			// （本仓 CI 长期红在「final 接收: timeout: no recent network activity」，
			//  且该失败在**改动前**的 main 上就存在 ⇒ 既存竞态，非本次引入）。
			// ⇒ 轮询等新承载就位（最多 swapCarrierWaitBudget），拿到**不同的**
			//   承载才换；等不到就报明确错误（而不是让调用方在 60s 后收到
			//   一条与真实原因无关的超时）。
			swapped, waitErr := awaitSwappedCarrier(getX, x)
			if waitErr != nil {
				close(stopProgress)
				return out, waitErr
			}
			x = swapped
			nextType, nextBody, err = x.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
			if err != nil {
				close(stopProgress)
				return out, fmt.Errorf("swap 后 meta 接收: %w", err)
			}
		}
		var e manifestEntry
		if len(accepted) > 0 {
			// 与发送方同序:按 manifest 序取当前条目
			e = accepted[0]
			accepted = accepted[1:]
		}
		if nextType != wire.MsgMeta {
			close(stopProgress)
			return out, fmt.Errorf("期望 meta 帧,得到 type=%d", nextType)
		}
		p, err := recvOneFile(x, dir, e, opts, &got, nextBody)
		if err != nil {
			close(stopProgress)
			return out, err
		}
		out = append(out, p)
	}
	close(stopProgress)
	// final 是强制协议帧：读不到即失败（2026-10-26 审计 P2 修复——此前
	// err != nil 时直接 return out, nil，把「对端在最后一个 ack 之后崩溃/
	// 断链」吞成成功，调用方无法区分「对端确认完成」与「链路中途断了」）。
	msgType, _, err := x.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return out, fmt.Errorf("final 接收: %w", err)
	}
	if msgType != wire.MsgFinal {
		return out, fmt.Errorf("期望 final 帧,得到 type=%d", msgType)
	}
	return out, nil
}

// recvOneFile 单文件接收。metaBody 为调用方边界预读出的 meta 帧负载。
func recvOneFile(x *xport, dir string, e manifestEntry, opts transferOpts, got *atomic.Int64, metaBody []byte) (string, error) {
	return recvOneFileMeta(x, dir, e, opts, got, metaBody)
}

func recvOneFileMeta(x *xport, dir string, e manifestEntry, opts transferOpts, got *atomic.Int64, body []byte) (string, error) {
	var meta metaMsg
	if err := json.Unmarshal(body, &meta); err != nil {
		return "", fmt.Errorf("meta 解析: %w", err)
	}
	rel, err := sanitizeRel(meta.Name)
	if err != nil {
		return "", err
	}
	out := filepath.Join(dir, filepath.FromSlash(rel))
	if opts.Rename {
		out = pickReceivePath(out)
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return "", err
	}
	// 迅雷式暂存（2026-10-14 GB 级设计）：传输写 <name>.part，完成才原子改名
	// ——半成品不伪装成完整文件；断点续传按 .part 的字节数续。
	work := out + ".part"
	complete := false

	offset := int64(0)
	resume := !opts.HashAfter // 单遍哈希与续传互斥
	if resume {
		if fi, err := os.Stat(work); err == nil && !fi.IsDir() && fi.Size() <= meta.Size {
			offset = fi.Size()
		} else if fi, err := os.Stat(out); err == nil && !fi.IsDir() && fi.Size() == meta.Size && meta.SHA256 != "" {
			// 已完整（改名前的历史残留场景，p2p#80）：流式校验 out 整文件哈希，
			// 匹配则直接发 offset=meta.Size + ack 零传输快进，不建 .part 也不覆盖 out；
			// 哈希不符（同名不同内容）则回落 offset=0 全量重传。
			if sum, serr := hashFileSHA256(out, meta.Size); serr == nil && sum == meta.SHA256 {
				rd, _ := json.Marshal(readyMsg{Offset: meta.Size})
				if err := x.ctrl.WriteMsg(wire.MsgReady, rd); err != nil {
					return "", fmt.Errorf("ready 发送: %w", err)
				}
				got.Add(meta.Size)
				ab, _ := json.Marshal(fileAckMsg{ID: e.ID, OK: true})
				if err := x.ctrl.WriteMsg(wire.MsgFileAck, ab); err != nil {
					return "", err
				}
				return out, nil
			}
		}
	}
	f, err := os.OpenFile(work, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = f.Close()
		if complete {
			_ = os.Rename(work, out)
		}
	}()

	hasher := sha256.New()
	if offset > 0 {
		// GB 级续传:前缀哈希必须流式(曾用 os.ReadFile 整读——500MB 续传
		// 即 500MB 内存尖峰)。读校验失败(size 变了/读错误)=前缀不可信,
		// 回退全量重传。
		pf, perr := os.Open(work)
		if perr != nil {
			offset = 0
		} else {
			n, cerr := io.CopyN(hasher, pf, offset)
			_ = pf.Close()
			if cerr != nil || n != offset {
				offset = 0
				hasher.Reset()
			}
		}
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return "", err
	}
	if err := f.Truncate(offset); err != nil {
		return "", err
	}
	rd, _ := json.Marshal(readyMsg{Offset: offset})
	if err := x.ctrl.WriteMsg(wire.MsgReady, rd); err != nil {
		return "", fmt.Errorf("ready 发送: %w", err)
	}

	var gotNow int64
	writeChunk := func(chunk []byte) error {
		remain := meta.Size - offset - gotNow
		decoded, derr := decodeChunk(chunk, opts.Compress, remain)
		if derr != nil {
			return derr
		}
		if _, err := f.Write(decoded); err != nil {
			return err
		}
		hasher.Write(decoded)
		gotNow += int64(len(decoded))
		got.Add(int64(len(decoded)))
		return nil
	}

	useMulti := !opts.HashAfter && x.accept != nil && offset == 0 && meta.Size >= minMultiStreamSize
	if useMulti {
		if err := recvFileMulti(x, f, work, meta, opts, got); err != nil {
			return "", err
		}
	} else {
		for gotNow+offset < meta.Size {
			mt, chunk, rerr := x.ctrl.ReadMsg()
			if rerr != nil {
				return "", fmt.Errorf("chunk 接收: %w", rerr)
			}
			if mt != wire.MsgChunk {
				return "", fmt.Errorf("期望 chunk 帧,得到 type=%d", mt)
			}
			if err := writeChunk(chunk); err != nil {
				return "", err
			}
		}
	}

	// 全量校验:hash_after 用补发帧;多流用盘上重读(乱序到达,流式哈希无效);
	// 单流用流式累计(含续传前缀)。
	expect := meta.SHA256
	switch {
	case opts.HashAfter:
		mt, hbody, rerr := x.ctrl.ReadMsg()
		if rerr != nil {
			return "", fmt.Errorf("hash 接收: %w", rerr)
		}
		if mt != wire.MsgHash {
			return "", fmt.Errorf("期望 hash 帧,得到 type=%d", mt)
		}
		var hm hashMsg
		if err := json.Unmarshal(hbody, &hm); err != nil {
			return "", fmt.Errorf("hash 解析: %w", err)
		}
		if hm.ID != e.ID {
			return "", fmt.Errorf("hash id 不符: %d≠%d", hm.ID, e.ID)
		}
		expect = hm.SHA256
		sum := hex.EncodeToString(hasher.Sum(nil))
		name, ferr := finishFileAck(x, f, work, e.ID, expect, sum)
		if ferr == nil {
			complete = true
			name = out
		}
		return name, ferr
	case useMulti:
		_ = f.Sync()
		rd2, rerr := os.Open(work)
		if rerr != nil {
			return "", rerr
		}
		h := sha256.New()
		_, cerr := io.Copy(h, rd2)
		_ = rd2.Close()
		if cerr != nil {
			return "", fmt.Errorf("全量校验读回: %w", cerr)
		}
		name, ferr := finishFileAck(x, f, work, e.ID, expect, hex.EncodeToString(h.Sum(nil)))
		if ferr == nil {
			complete = true
			name = out
		}
		return name, ferr
	default:
		name, ferr := finishFileAck(x, f, work, e.ID, expect, hex.EncodeToString(hasher.Sum(nil)))
		if ferr == nil {
			complete = true
			name = out
		}
		return name, ferr
	}
}

// finishFileAck 单文件回执 + 坏内容清理。
func finishFileAck(x *xport, f *os.File, out string, id int, expect, sum string) (string, error) {
	ack := fileAckMsg{ID: id, OK: sum == expect}
	if !ack.OK {
		ack.Message = fmt.Sprintf("sha256 不匹配(期望 %s 实际 %s)", expect, sum)
	}
	ab, _ := json.Marshal(ack)
	if err := x.ctrl.WriteMsg(wire.MsgFileAck, ab); err != nil {
		return "", err
	}
	if !ack.OK {
		// 校验失败删除半成品(2026-10-05 审计 P3:坏内容不以正式文件名残留)
		_ = f.Close()
		_ = os.Remove(out)
		return "", errors.New(ack.Message)
	}
	return out, nil
}

// startSegWorker 多流段处理 goroutine 统一形态(发送/接收两侧共用):独立
// goroutine 跑 fn,panic 与段错误同待遇非阻塞转投 errCh,成功零投递。
//
// defer 注册顺序是正确性关键(终审 F3,2026-10-16 修):先注册 wg.Done、
// 后注册 panic-recover——LIFO 展开下 panic 路径先走 recover(向 errCh 投递)
// 再 wg.Done,主协程 wg.Wait 返回时错误必已在 errCh;反序则 wg.Done 先执行,
// 主协程 wg.Wait 返回后 select errCh 落 default,段 panic 被吞成假成功
// (端到端盘上重读哈希校验能兜住坏数据,但双端成败显示不一致)。
func startSegWorker(wg *sync.WaitGroup, errCh chan<- error, cancel func(), seg int, fn func() error) {
	wg.Add(1)
	async.GoSafe(func() {
		defer wg.Done()
		defer func() {
			if r := recover(); r != nil {
				select {
				case errCh <- fmt.Errorf("seg%d panic: %v", seg, r):
				default:
				}
				if cancel != nil {
					cancel()
				}
			}
		}()
		if err := fn(); err != nil {
			select {
			case errCh <- fmt.Errorf("seg%d: %w", seg, err):
			default:
			}
			if cancel != nil {
				cancel()
			}
		}
	})
}

// sendFileMulti v3 多流(v4 语义:压缩段帧+盘上重读定稿由接收侧负责)。
func sendFileMulti(x *xport, f *os.File, size int64, opts transferOpts, progress func(int64)) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	plan, _ := json.Marshal(planMsg{Streams: maxDataStreams})
	if err := x.ctrl.WriteMsg(wire.MsgPlan, plan); err != nil {
		return fmt.Errorf("plan 发送: %w", err)
	}

	boundaries := make([]int64, maxDataStreams+1)
	for i := 0; i <= maxDataStreams; i++ {
		boundaries[i] = size * int64(i) / int64(maxDataStreams)
	}

	openCtx, openCancel := context.WithTimeout(ctx, segOpenBudget)
	conns := make([]*wire.Conn, maxDataStreams)
	for i := 0; i < maxDataStreams; i++ {
		c, err := x.open(openCtx, i)
		if err != nil {
			openCancel()
			cancel()
			return fmt.Errorf("建立数据流: %w", err)
		}
		conns[i] = c
	}
	openCancel()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	for i := 0; i < maxDataStreams; i++ {
		start, end := boundaries[i], boundaries[i+1]
		// 多流并发是传输栈受压最大的路径(自研 wire 帧+zstd 并发搬运):
		// 段 goroutine 统一挂 startSegWorker——panic 与段错误同待遇转投
		// errCh(否则 wg.Wait 后读不到错误,发送方假成功挂死在 hash/ack);
		// 成功不投递——GoSafeWithErrChannel 成功也会发 nil,会被下方
		// select 误判为失败并误删半成品,故此处只报错误。
		startSegWorker(&wg, errCh, cancel, i, func() error {
			return writeSegment(ctx, conns[i], f, start, end, opts)
		})
	}

	var sent atomic.Int64
	stopProgress := make(chan struct{})
	if progress != nil {
		async.GoSafeLabeled("transfer-progress-detail", func() {
			t := time.NewTicker(200 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-stopProgress:
					progress(sent.Load())
					return
				case <-t.C:
					progress(sent.Load())
				}
			}
		})
	}
	wg.Wait()
	close(stopProgress)
	select {
	case err := <-errCh:
		return err
	default:
	}
	return nil
}

// writeSegment 单数据流:seg 首帧 + 区间 chunk(压缩可选)+ 关流(FIN)。
// ReadAt 并发安全;⚠️ 末尾必须关流——接收方以 FIN 为段结束信号。
func writeSegment(ctx context.Context, c *wire.Conn, f *os.File, start, end int64, opts transferOpts) error {
	defer func() { _ = c.Close() }()
	seg, _ := json.Marshal(segMsg{Start: start})
	if err := c.WriteMsg(wire.MsgSeg, seg); err != nil {
		return fmt.Errorf("seg 帧: %w", err)
	}
	size := chunkSize
	if opts.Compress {
		size = compressedChunkSize
	}
	buf := make([]byte, size)
	for pos := start; pos < end; {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n := int64(len(buf))
		if remain := end - pos; remain < n {
			n = remain
		}
		if _, err := f.ReadAt(buf[:n], pos); err != nil {
			return fmt.Errorf("读源文件: %w", err)
		}
		payload := buf[:n]
		if opts.Compress {
			payload = zEnc.EncodeAll(buf[:n], nil)
		}
		if err := c.WriteMsg(wire.MsgChunk, payload); err != nil {
			return fmt.Errorf("chunk 发送: %w", err)
		}
		pos += n
	}
	return nil
}

// recvFileMulti v3 多流接收(串行 accept 防并发 FIFO 错配;压缩段帧)。
// 全量校验由调用方以盘上重读完成(乱序到达流式哈希无效)。
func recvFileMulti(x *xport, f *os.File, out string, meta metaMsg, opts transferOpts, got *atomic.Int64) error {
	msgType, body, err := x.ctrl.ReadMsg()
	if err != nil {
		return fmt.Errorf("plan 接收: %w", err)
	}
	if msgType != wire.MsgPlan {
		return fmt.Errorf("期望 plan 帧,得到 type=%d", msgType)
	}
	var plan planMsg
	if err := json.Unmarshal(body, &plan); err != nil {
		return fmt.Errorf("plan 解析: %w", err)
	}
	// ⚠️ 下界必须是 1，不是 0（2026-11-06）：streams=0 会让下面的
	// meta.Size*int64(i)/int64(streams) 变成**整数除零 panic**（对端一帧
	// 就能打死接收进程）。plan 来自不可信对端，判据按真实值域收口。
	if plan.Streams < 1 || plan.Streams > 64 {
		return fmt.Errorf("plan.streams 非法: %d", plan.Streams)
	}
	streams := plan.Streams

	boundaries := make([]int64, streams+1)
	for i := 0; i <= streams; i++ {
		boundaries[i] = meta.Size * int64(i) / int64(streams)
	}

	var gotNow atomic.Int64
	errCh := make(chan error, 1)
	accCtx, cancelAcc := context.WithTimeout(context.Background(), segOpenBudget)
	defer cancelAcc()

	conns := make([]*wire.Conn, streams)
	for i := 0; i < streams; i++ {
		c, err := x.accept(accCtx, i)
		if err != nil {
			for _, oc := range conns[:i] {
				_ = oc.Close()
			}
			return fmt.Errorf("seg%d accept: %w", i, err)
		}
		conns[i] = c
	}

	var wg sync.WaitGroup
	for i := 0; i < streams; i++ {
		start, end := boundaries[i], boundaries[i+1]
		// 同发送侧多流:panic 转段错误进 errCh,由调用方走"失败即清半成品"
		// 路径;成功不投递(同 GoSafeWithErrChannel 的 nil 陷阱)。
		startSegWorker(&wg, errCh, nil, i, func() error {
			return recvSegment(conns[i], f, start, end, opts, &gotNow)
		})
	}
	wg.Wait()
	got.Add(gotNow.Load())
	select {
	case err := <-errCh:
		_ = f.Close()
		_ = os.Remove(out) // 失败即清,不留多流零洞半成品
		return err
	default:
	}
	return nil
}

// recvSegment 单数据流:校验 seg 起始 → chunk(压缩可选)落盘至流 FIN。
func recvSegment(c *wire.Conn, f *os.File, start, end int64, opts transferOpts, got *atomic.Int64) error {
	defer func() { _ = c.Close() }()

	msgType, body, err := c.ReadMsg()
	if err != nil {
		return fmt.Errorf("seg 帧接收: %w", err)
	}
	if msgType != wire.MsgSeg {
		return fmt.Errorf("期望 seg 帧,得到 type=%d", msgType)
	}
	var sm segMsg
	if err := json.Unmarshal(body, &sm); err != nil {
		return fmt.Errorf("seg 解析: %w", err)
	}
	if sm.Start != start {
		return fmt.Errorf("seg 起始不符: 期望 %d 实际 %d", start, sm.Start)
	}

	pos := start
	for {
		msgType, body, err = c.ReadMsg()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break // 发送方发完本段即关流:干净 EOF=正常收尾
			}
			return fmt.Errorf("chunk 接收: %w", err)
		}
		if msgType != wire.MsgChunk {
			return fmt.Errorf("期望 chunk 帧,得到 type=%d", msgType)
		}
		decoded, derr := decodeChunk(body, opts.Compress, end-pos)
		if derr != nil {
			return derr
		}
		if _, err := f.WriteAt(decoded, pos); err != nil {
			return err
		}
		pos += int64(len(decoded))
		got.Add(int64(len(decoded)))
	}
	if pos != end {
		return fmt.Errorf("段不完整: %d/%d 字节", pos-start, end-start)
	}
	return nil
}

// 导出别名:上层(CLI/网页/桌面)实现逐文件授权回调用。
type (
	// Manifest 对端发来的文件清单。
	Manifest = manifestMsg
	// ManifestEntry 清单条目(ID 从 0 起;Name 为相对路径;Size 字节)。
	ManifestEntry = manifestEntry
)
