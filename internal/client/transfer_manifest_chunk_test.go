package client

// v5 manifest 分片守卫（2026-11-30，随「删除全部版本兼容逻辑」一并落地）：
//   - v4 是单帧装全量清单 ⇒ 文件数/路径总长受 wire.MaxMessageSize(1MB) 硬顶；
//   - v5 按 manifestPartTarget 切多帧发送，接收侧读到 more=false 收齐。
//
// 本文件钉两件事：① 切片本身正确（真字节计数、拼回原序、单片不超限）；
// ② 多帧清单在真实收发链路上等价于单帧（只落地被选中的文件，其余条目
// 只参与清单校验）。

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/pigeonbox/p2p/internal/wire"
)

func TestSplitManifestEntries(t *testing.T) {
	t.Run("空清单返回 nil", func(t *testing.T) {
		if parts := splitManifestEntries(nil); parts != nil {
			t.Fatalf("期望 nil,得到 %d 片", len(parts))
		}
	})

	t.Run("小清单单片且出帧与 v4 逐字节一致", func(t *testing.T) {
		entries := []manifestEntry{{ID: 0, Name: "a.txt", Size: 3}}
		parts := splitManifestEntries(entries)
		if len(parts) != 1 || len(parts[0]) != 1 {
			t.Fatalf("小清单应单片: %d 片", len(parts))
		}
		// More=false 走 omitempty ⇒ 出帧不含 more 键,与 v4 单帧形态一致
		b, _ := json.Marshal(manifestMsg{Files: parts[0]})
		if strings.Contains(string(b), "more") {
			t.Fatalf("单片出帧不应含 more 字段: %s", b)
		}
	})

	t.Run("大清单切多片且拼回原序", func(t *testing.T) {
		const n = 8000
		entries := make([]manifestEntry, 0, n)
		for i := 0; i < n; i++ {
			entries = append(entries, manifestEntry{
				ID:   i,
				Name: fmt.Sprintf("dir%03d/sub%03d/file-%06d-a-fairly-long-name-to-push-past-the-target.txt", i%100, i%10, i),
				Size: int64(i),
			})
		}
		parts := splitManifestEntries(entries)
		if len(parts) < 2 {
			t.Fatalf("该清单应切成多片(真字节计数),实际 %d 片——切片失效则 1MB 上限问题没解决", len(parts))
		}
		// 拼回原序:逐条比对
		var flat []manifestEntry
		for _, p := range parts {
			flat = append(flat, p...)
		}
		if len(flat) != len(entries) {
			t.Fatalf("切片丢条目: %d != %d", len(flat), len(entries))
		}
		for i := range entries {
			if flat[i] != entries[i] {
				t.Fatalf("第 %d 条顺序/内容漂移: %+v != %+v", i, flat[i], entries[i])
			}
		}
		// 逐片序列化后必须在上限内（单条超限的退化片除外——那种由 WriteMsg 兜底）
		for i, p := range parts {
			if len(p) == 1 {
				continue
			}
			b, err := json.Marshal(manifestMsg{Files: p})
			if err != nil {
				t.Fatalf("第 %d 片序列化失败: %v", i, err)
			}
			if len(b) > manifestPartTarget {
				t.Fatalf("第 %d 片超限: %d > %d", i, len(b), manifestPartTarget)
			}
		}
	})

	t.Run("单条超限独占一片不拆", func(t *testing.T) {
		// 名字长到单条就过目标值:不可拆(拆了接收侧拼不回去),独占一片
		huge := manifestEntry{ID: 0, Name: strings.Repeat("x", manifestPartTarget+1024), Size: 1}
		parts := splitManifestEntries([]manifestEntry{huge, {ID: 1, Name: "b", Size: 1}})
		if len(parts) != 2 || len(parts[0]) != 1 || parts[0][0].ID != 0 {
			t.Fatalf("超限单条应独占一片: %d 片,首片 %d 条", len(parts), len(parts[0]))
		}
	})
}

// TestManifestChunkedRoundTrip 多帧清单的端到端等价性:分片出帧 → recvAll
// 循环收齐 → 只落地被选中的文件,其余条目只参与清单校验。
func TestManifestChunkedRoundTrip(t *testing.T) {
	const fileContent = "hello v5 manifest chunking\n"
	entries := []manifestEntry{{ID: 0, Name: "a.txt", Size: int64(len(fileContent))}}
	for i := 1; i < 8000; i++ {
		entries = append(entries, manifestEntry{
			ID:   i,
			Name: fmt.Sprintf("dir%03d/sub%03d/file-%06d-a-fairly-long-name-to-push-past-the-target.txt", i%100, i%10, i),
			Size: int64(i),
		})
	}
	parts := splitManifestEntries(entries)
	if len(parts) < 2 {
		t.Fatalf("前置失败:清单未切开(%d 片),本用例就失去了意义", len(parts))
	}

	key := [32]byte{51}
	snd, rcv := pipeXport(t, key)

	sndErr := make(chan error, 1)
	go func() {
		// ① 分片出帧(仅末片 more=false)
		for i, p := range parts {
			b, _ := json.Marshal(manifestMsg{Files: p, More: i < len(parts)-1})
			if err := snd.ctrl.WriteMsg(wire.MsgManifest, b); err != nil {
				sndErr <- fmt.Errorf("manifest 第 %d 片: %w", i+1, err)
				return
			}
		}
		// ② 读 accept:接收方只选了第一个文件
		typ, body, err := snd.ctrl.ReadMsg()
		if err != nil || typ != wire.MsgAccept {
			sndErr <- fmt.Errorf("accept: typ=%d err=%v", typ, err)
			return
		}
		var acc acceptMsg
		if err := json.Unmarshal(body, &acc); err != nil || len(acc.Accepted) != 1 || acc.Accepted[0] != 0 {
			sndErr <- fmt.Errorf("accept 内容异常: %s (err=%v)", body, err)
			return
		}
		// ③ 驱动唯一被选中的文件:meta → ready → chunk → ack
		sum := sha256.Sum256([]byte(fileContent))
		meta, _ := json.Marshal(metaMsg{Name: "a.txt", Size: int64(len(fileContent)), SHA256: hex.EncodeToString(sum[:])})
		if err := snd.ctrl.WriteMsg(wire.MsgMeta, meta); err != nil {
			sndErr <- fmt.Errorf("meta: %w", err)
			return
		}
		typ, _, err = snd.ctrl.ReadMsg()
		if err != nil || typ != wire.MsgReady {
			sndErr <- fmt.Errorf("ready: typ=%d err=%v", typ, err)
			return
		}
		if err := snd.ctrl.WriteMsg(wire.MsgChunk, []byte(fileContent)); err != nil {
			sndErr <- fmt.Errorf("chunk: %w", err)
			return
		}
		typ, _, err = snd.ctrl.ReadMsg()
		if err != nil || typ != wire.MsgFileAck {
			sndErr <- fmt.Errorf("fileAck: typ=%d err=%v", typ, err)
			return
		}
		// ④ 收尾
		fin, _ := json.Marshal(finalMsg{OK: true, Message: "1 个文件"})
		if err := snd.ctrl.WriteMsg(wire.MsgFinal, fin); err != nil {
			sndErr <- fmt.Errorf("final: %w", err)
			return
		}
		sndErr <- nil
	}()

	dir := t.TempDir()
	files, err := recvAll(func() *xport { return rcv }, dir, func(mf manifestMsg) []manifestEntry {
		// 清单必须已收齐(8000 条)——只选第一个落地
		if len(mf.Files) != len(entries) {
			t.Errorf("清单未收齐: %d != %d", len(mf.Files), len(entries))
		}
		return mf.Files[:1]
	}, nil)
	if err != nil {
		t.Fatalf("recvAll: %v", err)
	}
	if err := <-sndErr; err != nil {
		t.Fatalf("发送侧: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("应只落地 1 个文件,得到 %d", len(files))
	}
}
