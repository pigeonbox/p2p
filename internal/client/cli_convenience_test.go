package client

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

// TestSendPolicyFilters --exclude 子串（大小写不敏感）与 --exclude-file 精确路径；
// 过滤后 ID 重排、abs 对齐、total 重算；全被排除时报错。
func TestSendPolicyFilters(t *testing.T) {
	entries := []manifestEntry{
		{ID: 0, Name: "docs/readme.md", Size: 10},
		{ID: 1, Name: "docs/Node_Modules/x.js", Size: 20},
		{ID: 2, Name: "docs/.LOG", Size: 5},
		{ID: 3, Name: "docs/guide.md", Size: 7},
		{ID: 4, Name: "src/main.go", Size: 30},
	}
	abs := []string{"a", "b", "c", "d", "e"}
	pol := newSendPolicy([]string{"node_modules", ".log"}, []string{"./docs/readme.md"})
	out, outAbs, total, err := filterSendEntries(entries, abs, 72, pol)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("过滤后应剩 2 个, got %+v", out)
	}
	if out[0].Name != "docs/guide.md" || out[0].ID != 0 || out[0].Size != 7 {
		t.Fatalf("条目 0 不符: %+v", out[0])
	}
	if out[1].Name != "src/main.go" || out[1].ID != 1 || out[1].Size != 30 {
		t.Fatalf("条目 1 不符: %+v", out[1])
	}
	if outAbs[0] != "d" || outAbs[1] != "e" {
		t.Fatalf("abs 未对齐: %v", outAbs)
	}
	if total != 37 {
		t.Fatalf("total = %d, want 37", total)
	}

	// 零值策略：不过滤（原样返回）
	orig, origAbs, origTotal, err := filterSendEntries(entries, abs, 72, sendPolicy{})
	if err != nil || len(orig) != len(entries) || orig[0].Name != entries[0].Name || len(origAbs) != len(abs) || origTotal != 72 {
		t.Fatalf("零值策略应原样返回: err=%v len=%d total=%d", err, len(orig), origTotal)
	}

	// 全被排除 → 与 collectFiles 同文案报错
	if _, _, _, err := filterSendEntries(entries, abs, 72, newSendPolicy([]string{"docs", "src"}, nil)); err == nil || err.Error() != "没有可发送的文件" {
		t.Fatalf("全排除应报「没有可发送的文件」, got %v", err)
	}
}

// TestPickReceivePath --rename 选第一个不存在的候选（含无扩展名/多级后缀）；
// 若候选 final 不存在但 .part 存在（上次中断）仍选该候选以续传。
func TestPickReceivePath(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "a.txt")
	if got := pickReceivePath(p); got != p {
		t.Fatalf("不存在时应原样: %q", got)
	}
	if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	p1 := filepath.Join(dir, "a (1).txt")
	if got := pickReceivePath(p); got != p1 {
		t.Fatalf("已有同名应得 %q, got %q", p1, got)
	}
	// a (1).txt 不存在但 a (1).txt.part 存在（上次中断）⇒ 仍选 a (1).txt 续传
	if err := os.WriteFile(p1+".part", []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := pickReceivePath(p); got != p1 {
		t.Fatalf("续传候选应仍为 %q, got %q", p1, got)
	}
	if err := os.WriteFile(p1, []byte("y"), 0o600); err != nil {
		t.Fatal(err)
	}
	p2 := filepath.Join(dir, "a (2).txt")
	if got := pickReceivePath(p); got != p2 {
		t.Fatalf("应得 %q, got %q", p2, got)
	}

	noext := filepath.Join(dir, "Makefile")
	if err := os.WriteFile(noext, []byte("z"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, want := pickReceivePath(noext), filepath.Join(dir, "Makefile (1)"); got != want {
		t.Fatalf("无扩展名应得 %q, got %q", want, got)
	}
}

// TestRecvRenameKeepsBoth 接收侧 --rename 端到端：已有同名文件不被覆盖，
// 新内容落到 name (1).ext；旧文件原样保留。
func TestRecvRenameKeepsBoth(t *testing.T) {
	content := []byte("new-incoming-content")
	old := []byte("existing-old-content")
	sum := sha256.Sum256(content)

	dir := t.TempDir()
	outPath := filepath.Join(dir, "report.txt")
	if err := os.WriteFile(outPath, old, 0o600); err != nil {
		t.Fatal(err)
	}

	snd, rcv := pipeXport(t, [32]byte{82})
	sndErr := make(chan error, 1)
	go func() {
		mf, _ := json.Marshal(manifestMsg{
			Files: []manifestEntry{{ID: 0, Name: "report.txt", Size: int64(len(content))}},
		})
		if err := snd.ctrl.WriteMsg(wire.MsgManifest, mf); err != nil {
			sndErr <- err
			return
		}
		if typ, _, err := snd.ctrl.ReadMsg(); err != nil || typ != wire.MsgAccept {
			sndErr <- fmt.Errorf("accept: typ=%d err=%v", typ, err)
			return
		}
		meta, _ := json.Marshal(metaMsg{Name: "report.txt", Size: int64(len(content)), SHA256: hex.EncodeToString(sum[:])})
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
		_ = json.Unmarshal(body, &ready)
		if ready.Offset != 0 {
			sndErr <- fmt.Errorf("rename 应全量重传, ready.Offset=%d", ready.Offset)
			return
		}
		if err := snd.ctrl.WriteMsg(wire.MsgChunk, content); err != nil {
			sndErr <- err
			return
		}
		typ, abody, err := snd.ctrl.ReadMsg()
		if err != nil || typ != wire.MsgFileAck {
			sndErr <- fmt.Errorf("fileAck: typ=%d err=%v", typ, err)
			return
		}
		var ack fileAckMsg
		_ = json.Unmarshal(abody, &ack)
		if !ack.OK {
			sndErr <- fmt.Errorf("fileAck 失败: %+v", ack)
			return
		}
		fin, _ := json.Marshal(finalMsg{OK: true})
		sndErr <- snd.ctrl.WriteMsg(wire.MsgFinal, fin)
	}()

	files, err := recvAll(func() *xport { return rcv }, dir, nil, nil, recvPolicy{Rename: true})
	if err != nil {
		t.Fatalf("recvAll: %v", err)
	}
	if err := <-sndErr; err != nil {
		t.Fatalf("发送侧: %v", err)
	}
	newPath := filepath.Join(dir, "report (1).txt")
	if len(files) != 1 || files[0] != newPath {
		t.Fatalf("返回路径 %v, want [%s]", files, newPath)
	}
	gotOld, err := os.ReadFile(outPath)
	if err != nil || !bytes.Equal(gotOld, old) {
		t.Fatalf("旧文件被覆盖/破坏: %q err=%v", gotOld, err)
	}
	gotNew, err := os.ReadFile(newPath)
	if err != nil || !bytes.Equal(gotNew, content) {
		t.Fatalf("新文件内容不符: %q err=%v", gotNew, err)
	}
}
