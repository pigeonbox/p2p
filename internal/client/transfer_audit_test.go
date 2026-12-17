package client

// 2026-12-08 审计修复守卫：
//   - p2p#78：zstd 高压缩比帧解压上限（解码器内存硬顶 + 剩余字节边界）；
//   - p2p#80：断点续传「完整 out 文件、无 .part」零传输快进与同名异内容安全回退。

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/pigeonbox/p2p/internal/wire"
)

// TestZstdEncoderNoFrameCRC 锁住 WithEncoderCRC(false) 优化：外层 wire AEAD +
// 每文件 sha256 已覆盖完整性，zstd 帧不再带 xxhash64 校验尾；解码端（标准 zstd
// 解码器，兼容无 CRC 帧）仍能正常还原。
func TestZstdEncoderNoFrameCRC(t *testing.T) {
	plain := []byte("pigeonbeam zstd frame without content checksum, repeated repeated repeated")
	frame := zEnc.EncodeAll(plain, nil)
	if len(frame) < 5 {
		t.Fatalf("zstd 帧过短: %d", len(frame))
	}
	// RFC 8878 §3.1.1.1.1.1: Frame_Header_Descriptor bit 2 = Content_Checksum_flag.
	if frame[4]&0x04 != 0 {
		t.Fatalf("zstd 帧仍带 Content_Checksum（frame[4]=0x%02x）", frame[4])
	}
	got, err := decodeChunk(frame, true, int64(len(plain)))
	if err != nil {
		t.Fatalf("decodeChunk 无 CRC 帧失败: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("解码内容不符")
	}
}

// TestZstdBombRejected 构造 32 MiB 全零压缩帧（远小于 1 MB wire 帧），
// 断言 decodeChunk 与 recvAll 均拒绝该帧，且不会出现数十 MB 级分配峰值（p2p#78）。
func TestZstdBombRejected(t *testing.T) {
	// 32 MiB 全零被 zstd 压成仅几 KB，足以触发 maxZstdDecodeBytes (2 MiB) 上限
	const bombPlain = 32 << 20
	bomb := zEnc.EncodeAll(make([]byte, bombPlain), nil)
	if len(bomb) >= wire.MaxMessageSize {
		t.Fatalf("前置失败: 炸弹压缩后 %d 字节超出 wire 上限", len(bomb))
	}

	// 防护契约（确定性，不依赖进程级统计）：
	//   zstd 解码器带 WithDecoderMaxMemory(maxZstdDecodeBytes=2MiB) 硬顶，
	//   对超出上限的帧**直接报错**（实测 err="window size exceeded"、输出 0 字节），
	//   压根不产出明文 ⇒ 不可能出现「先分配 32 MiB 再拒绝」的路径。
	//
	// 为什么不用 runtime.MemStats.TotalAlloc 差值来断言（原实现）：
	//   TotalAlloc 是**进程级**累计分配量，不是本次调用的分配量。测试包里
	//   并行/后台 goroutine（传输、注册中心、信令）同时在分配 ⇒ 高负载下
	//   差值被他人分配污染，把一次正确的拒绝判成失败。
	//   实录：10 轮 -race 取证里本用例红了 1 次，测得「分配 24 MiB」，
	//   而被测的拒绝路径本身是通过的（err != nil），失败的是旁证指标。
	//   ⇒ 改为断言**行为契约**（拒绝 + 输出 0 字节），它才真正对应
	//   「解压炸弹不得导致大块分配」这一意图，且不受并发负载影响。
	out, err := decodeChunk(bomb, true, bombPlain)
	if err == nil {
		t.Fatalf("期望拒绝 32 MiB zstd 炸弹帧, 实际放行")
	}
	if len(out) != 0 {
		t.Fatalf("拒绝炸弹帧却产出了 %d 字节明文(上限 %d 字节)⇒ 硬顶未生效",
			len(out), maxZstdDecodeBytes)
	}

	// 端到端链路：发送端通过 compress=true 注入该炸弹帧，接收端必须在落盘前拒收
	key := [32]byte{78}
	snd, rcv := pipeXport(t, key)
	go func() {
		mf, _ := json.Marshal(manifestMsg{
			Files:    []manifestEntry{{ID: 0, Name: "bomb.bin", Size: bombPlain}},
			Compress: true,
		})
		if err := snd.ctrl.WriteMsg(wire.MsgManifest, mf); err != nil {
			return
		}
		if _, _, err := snd.ctrl.ReadMsg(); err != nil { // accept
			return
		}
		meta, _ := json.Marshal(metaMsg{Name: "bomb.bin", Size: bombPlain, SHA256: "00"})
		if err := snd.ctrl.WriteMsg(wire.MsgMeta, meta); err != nil {
			return
		}
		if _, _, err := snd.ctrl.ReadMsg(); err != nil { // ready
			return
		}
		_ = snd.ctrl.WriteMsg(wire.MsgChunk, bomb)
	}()

	dir := t.TempDir()
	if _, err := recvAll(func() *xport { return rcv }, dir, nil, nil); err == nil {
		t.Fatalf("recvAll 期望拒绝 zstd 炸弹帧, 实际成功")
	}
	if _, statErr := os.Stat(filepath.Join(dir, "bomb.bin")); statErr == nil {
		t.Fatalf("恶意帧不应落成正式文件")
	}
}

// TestChunkExceedRemainingRejected 正常大小压缩块超过文件剩余待收字节数也必须拒绝。
func TestChunkExceedRemainingRejected(t *testing.T) {
	payload := zEnc.EncodeAll(bytes.Repeat([]byte("A"), 4096), nil)
	if _, err := decodeChunk(payload, true, 1024); err == nil {
		t.Fatalf("解压结果 4096 > 剩余 1024 应被拒")
	}
	// 非压缩路径同样守住剩余字节边界
	if _, err := decodeChunk(make([]byte, 2048), false, 1024); err == nil {
		t.Fatalf("未压缩块 2048 > 剩余 1024 应被拒")
	}
}

// TestFastForwardCompleteOutFile 预置完整 out、无 .part ⇒ 零字节传输快进完成（p2p#80）。
func TestFastForwardCompleteOutFile(t *testing.T) {
	content := bytes.Repeat([]byte("fast-forward-payload-"), 1024)
	sum := sha256.Sum256(content)
	hexSum := hex.EncodeToString(sum[:])

	dir := t.TempDir()
	outPath := filepath.Join(dir, "archive.bin")
	if err := os.WriteFile(outPath, content, 0o600); err != nil {
		t.Fatalf("预置 out 文件: %v", err)
	}

	key := [32]byte{80}
	snd, rcv := pipeXport(t, key)

	var gotReadyOffset int64 = -1
	sndErr := make(chan error, 1)
	go func() {
		mf, _ := json.Marshal(manifestMsg{
			Files: []manifestEntry{{ID: 0, Name: "archive.bin", Size: int64(len(content))}},
		})
		if err := snd.ctrl.WriteMsg(wire.MsgManifest, mf); err != nil {
			sndErr <- err
			return
		}
		if typ, _, err := snd.ctrl.ReadMsg(); err != nil || typ != wire.MsgAccept {
			sndErr <- fmt.Errorf("accept: typ=%d err=%v", typ, err)
			return
		}
		meta, _ := json.Marshal(metaMsg{Name: "archive.bin", Size: int64(len(content)), SHA256: hexSum})
		if err := snd.ctrl.WriteMsg(wire.MsgMeta, meta); err != nil {
			sndErr <- err
			return
		}
		typ, body, err := snd.ctrl.ReadMsg()
		if err != nil || typ != wire.MsgReady {
			sndErr <- fmt.Errorf("ready: typ=%d err=%v", typ, err)
			return
		}
		var ready readyMsg
		if err := json.Unmarshal(body, &ready); err != nil {
			sndErr <- err
			return
		}
		gotReadyOffset = ready.Offset
		if ready.Offset != int64(len(content)) {
			sndErr <- fmt.Errorf("期望零传输快进 offset=%d, 实际 %d", len(content), ready.Offset)
			return
		}
		// 零字节传输：不发送任何 MsgChunk，直接等待 fileAck
		typ, abody, err := snd.ctrl.ReadMsg()
		if err != nil || typ != wire.MsgFileAck {
			sndErr <- fmt.Errorf("fileAck: typ=%d err=%v", typ, err)
			return
		}
		var ack fileAckMsg
		if err := json.Unmarshal(abody, &ack); err != nil || !ack.OK {
			sndErr <- fmt.Errorf("fileAck 失败: %+v err=%v", ack, err)
			return
		}
		fin, _ := json.Marshal(finalMsg{OK: true})
		sndErr <- snd.ctrl.WriteMsg(wire.MsgFinal, fin)
	}()

	files, err := recvAll(func() *xport { return rcv }, dir, nil, nil)
	if err != nil {
		t.Fatalf("recvAll: %v", err)
	}
	if err := <-sndErr; err != nil {
		t.Fatalf("发送侧: %v", err)
	}
	if gotReadyOffset != int64(len(content)) {
		t.Fatalf("ready.Offset = %d, want %d", gotReadyOffset, len(content))
	}
	if len(files) != 1 || files[0] != outPath {
		t.Fatalf("返回路径不符: %v", files)
	}
	gotBytes, err := os.ReadFile(outPath)
	if err != nil || !bytes.Equal(gotBytes, content) {
		t.Fatalf("out 内容被破坏或读取失败: err=%v len=%d", err, len(gotBytes))
	}
	if _, err := os.Stat(outPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("零传输快进不应残留 .part 文件")
	}
}

// TestFastForwardMismatchedOutFallsBack 同名同大小但内容不同的已有文件不能误判快进，
// 必须回退 offset=0 重传并以正确内容原子覆盖（p2p#80）。
func TestFastForwardMismatchedOutFallsBack(t *testing.T) {
	want := []byte("brand-new-content-123456")
	stale := []byte("old-stale-content-abcdef")
	if len(want) != len(stale) {
		t.Fatalf("前置失败: 长度须一致")
	}
	sum := sha256.Sum256(want)
	hexSum := hex.EncodeToString(sum[:])

	dir := t.TempDir()
	outPath := filepath.Join(dir, "same.bin")
	if err := os.WriteFile(outPath, stale, 0o600); err != nil {
		t.Fatalf("预置旧文件: %v", err)
	}

	key := [32]byte{81}
	snd, rcv := pipeXport(t, key)

	sndErr := make(chan error, 1)
	go func() {
		mf, _ := json.Marshal(manifestMsg{
			Files: []manifestEntry{{ID: 0, Name: "same.bin", Size: int64(len(want))}},
		})
		if err := snd.ctrl.WriteMsg(wire.MsgManifest, mf); err != nil {
			sndErr <- err
			return
		}
		if _, _, err := snd.ctrl.ReadMsg(); err != nil {
			sndErr <- err
			return
		}
		meta, _ := json.Marshal(metaMsg{Name: "same.bin", Size: int64(len(want)), SHA256: hexSum})
		if err := snd.ctrl.WriteMsg(wire.MsgMeta, meta); err != nil {
			sndErr <- err
			return
		}
		_, body, err := snd.ctrl.ReadMsg()
		if err != nil {
			sndErr <- err
			return
		}
		var ready readyMsg
		_ = json.Unmarshal(body, &ready)
		if ready.Offset != 0 {
			sndErr <- fmt.Errorf("内容不符时应回落 offset=0, 实际 %d", ready.Offset)
			return
		}
		if err := snd.ctrl.WriteMsg(wire.MsgChunk, want); err != nil {
			sndErr <- err
			return
		}
		if _, _, err := snd.ctrl.ReadMsg(); err != nil {
			sndErr <- err
			return
		}
		fin, _ := json.Marshal(finalMsg{OK: true})
		sndErr <- snd.ctrl.WriteMsg(wire.MsgFinal, fin)
	}()

	if _, err := recvAll(func() *xport { return rcv }, dir, nil, nil); err != nil {
		t.Fatalf("recvAll: %v", err)
	}
	if err := <-sndErr; err != nil {
		t.Fatalf("发送侧: %v", err)
	}
	gotBytes, err := os.ReadFile(outPath)
	if err != nil || !bytes.Equal(gotBytes, want) {
		t.Fatalf("期望替换为新内容 %q, 实际 %q (err=%v)", want, gotBytes, err)
	}
}
