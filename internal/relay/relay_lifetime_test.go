package relay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net"
	"testing"
	"time"
)

// p2p#49 复现组:配对后管道无空闲/最长生命周期超时、活动信道无全局上限。
//
// 判据统一用「测试自己设的读超时 = 服务端从未关连接 = 红」,
// EOF/connection closed = 服务端主动掐断 = 绿(修复前三种场景全部红)。

// waitSignalHandler 把服务端 debug 日志「中继进入等待配对」转成测试信号通道。
// slog.Default 是 info 级 ⇒ debug 不出,必须注入 handler 才收得到。
type waitSignalHandler struct {
	sig  chan struct{}
	next slog.Handler
}

// Enabled 让 debug 级也能进 Handle(否则信号在 info 级被前置丢弃)。
// 转发给 next 时由 next 决定是否真正打印——信号采集不依赖打印级别。
func (h *waitSignalHandler) Enabled(_ context.Context, l slog.Level) bool {
	return true
}

func (h *waitSignalHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "中继进入等待配对" {
		select {
		case h.sig <- struct{}{}:
		default: // 信号只增不阻塞服务端 handle
		}
	}
	return h.next.Handle(context.Background(), r)
}

func (h *waitSignalHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &waitSignalHandler{sig: h.sig, next: h.next.WithAttrs(attrs)}
}

func (h *waitSignalHandler) WithGroup(name string) slog.Handler {
	return &waitSignalHandler{sig: h.sig, next: h.next.WithGroup(name)}
}

// newRelay 起一个中继,返回监听地址。
func newRelay(t *testing.T, p Params) string {
	addr, _ := newRelaySignaled(t, p)
	return addr
}

// newRelaySignaled 同 newRelay,另返回「有连接进入等待配对」的信号通道。
// 用于需要**钉住连接挂入 waiting 顺序**的用例(见 TestActiveChannelGlobalLimit)。
func newRelaySignaled(t *testing.T, p Params) (string, <-chan struct{}) {
	t.Helper()
	sig := make(chan struct{}, 16)
	p.Log = slog.New(&waitSignalHandler{sig: sig, next: slog.Default().Handler()})
	ctx, cancel := context.WithCancel(context.Background())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close(); cancel() })
	go func() { _ = Serve(ctx, ln, p) }()
	return ln.Addr().String(), sig
}

func randToken(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(raw)
}

// isOurDeadlineErr 区分「测试自己设的读超时」与「对端被服务端关闭」。
func isOurDeadlineErr(err error) bool {
	nerr, ok := err.(net.Error)
	return ok && nerr.Timeout()
}

// p2p#49-1:配对后空闲(无任何字节)超过 IdleTimeout 必须被服务端关闭。
// 修复前:读首行后 SetDeadline(time.Time{}) 清除一切超时,连接可无限期挂起
// ——攻击者两端同 token 配对后保持空闲即可长期占用活动信道与中继带宽。
func TestPairedPipeIdleTimeout(t *testing.T) {
	addr := newRelay(t, Params{IdleTimeout: 300 * time.Millisecond})
	token := randToken(t)

	a := dialToken(t, addr, token)
	defer func() { _ = a.Close() }()
	b := dialToken(t, addr, token)
	defer func() { _ = b.Close() }()

	// 配对完成的判据:任一端写入能到达对端(此后不再发任何字节)
	if _, err := a.Write([]byte("warmup")); err != nil {
		t.Fatal(err)
	}
	_ = b.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 6)
	if _, err := ioReadFull(b, buf); err != nil {
		t.Fatalf("配对通路应可用: %v", err)
	}

	// 空闲等待:300ms 后服务端应掐断
	_ = b.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := b.Read(buf); err == nil {
		t.Fatal("空闲超时后对端必须被服务端关闭(读应报错)")
	} else if isOurDeadlineErr(err) {
		t.Fatalf("服务端未在 IdleTimeout 内关闭空闲管道(读到测试自身 deadline 超时): %v", err)
	}
}

// p2p#49-2:管道即使持续有流量,超过 MaxChannelLifetime 也必须被掐断
// (防活动信道被长连接永久占用)。修复前无生命周期上限,可持续占用到对端断开。
func TestPairedPipeMaxLifetime(t *testing.T) {
	addr := newRelay(t, Params{
		IdleTimeout:        10 * time.Second,
		MaxChannelLifetime: 500 * time.Millisecond,
	})
	token := randToken(t)

	a := dialToken(t, addr, token)
	defer func() { _ = a.Close() }()
	b := dialToken(t, addr, token)
	defer func() { _ = b.Close() }()

	// a 持续灌字节(20ms/1字节)——空闲超时不会触发,只有生命周期上限能掐断
	go func() {
		for {
			if _, err := a.Write([]byte("x")); err != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	start := time.Now()
	_ = b.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 1)
	for {
		if _, err := b.Read(buf); err != nil {
			if isOurDeadlineErr(err) {
				t.Fatalf("持续流量下服务端未在 MaxChannelLifetime 掐断(读到测试自身 deadline 超时): %v", err)
			}
			// 对端被服务端关闭 = 绿
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("掐断应在生命周期上限附近(≈500ms),实测 %v", elapsed)
			}
			return
		}
	}
}

// p2p#49-3:活动信道(配对完成)受全局上限约束——超限拒绝新配对,
// 而不是无限增长。修复前 maxWaiting 只约束等待表,配对后无任何闸。
func TestActiveChannelGlobalLimit(t *testing.T) {
	addr, waitSig := newRelaySignaled(t, Params{MaxActiveChannels: 1, IdleTimeout: 10 * time.Second})

	// 第一对:占满唯一的活动信道名额
	tok1 := randToken(t)
	a1 := dialToken(t, addr, tok1)
	defer func() { _ = a1.Close() }()
	b1 := dialToken(t, addr, tok1)
	defer func() { _ = b1.Close() }()
	if _, err := a1.Write([]byte("go")); err != nil {
		t.Fatal(err)
	}
	_ = b1.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := ioReadFull(b1, make([]byte, 2)); err != nil {
		t.Fatalf("第一对应正常配对: %v", err)
	}

	// 第二对:名额已满,新到的配对连接必须被服务端拒绝(关闭)。
	//
	// ⚠️ 顺序确定性(2026-12-10 修 flaky):服务端语义是「先到 waiting 的端被留下、
	// 后到的端被拒」(relay.go 配对分支注释,设计如此),而两端 handle 是并发
	// goroutine ——此前直接连发 a2/b2,谁先进 waiting 无保证:若 b2 先挂,b2 自己
	// 挂入 waiting(不查名额)⇒ a2 后到被拒 ⇒ 测试读的 b2 没人关 ⇒ 读到自身
	// 3s deadline ⇒ 假红(全量并行实测 1/6 概率命中)。
	// ⇒ 布置改为:先 dial 的一端用「进入等待」信号钉住(它必已挂入 waiting),
	// 再 dial 后到端;**读的必须是后到端**——后到者必走配对分支 ⇒ active 超限 ⇒
	// 必被关。谁是 a 谁是 b 不影响判据。
	// 第一对恰产生一个「进入等待」信号(先挂端发,配对端不发),此处 drain 掉。
	for drained := false; !drained; {
		select {
		case <-waitSig:
		default:
			drained = true
		}
	}
	tok2 := randToken(t)
	first2 := dialToken(t, addr, tok2)
	defer func() { _ = first2.Close() }()
	select {
	case <-waitSig: // first2 已挂入 waiting
	case <-time.After(5 * time.Second):
		t.Fatal("先到端未在 5s 内进入等待配对(信号缺失)")
	}
	late2 := dialToken(t, addr, tok2)
	defer func() { _ = late2.Close() }()

	// 10s 预算:被拒路径只受 goroutine 调度影响(正常毫秒级),判据不变——
	// EOF/connection closed=服务端主动拒=绿;读到自身 deadline=服务端没拒=红。
	_ = late2.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := late2.Read(make([]byte, 1)); err == nil {
		t.Fatal("活动信道满时新配对必须被拒(读应报错)")
	} else if isOurDeadlineErr(err) {
		t.Fatalf("活动信道满时服务端未拒绝后到连接(读到测试自身 deadline 超时): %v", err)
	}

	// 第一对不受影响
	if _, err := a1.Write([]byte("still")); err != nil {
		t.Fatalf("第一对不应受第二对被拒影响: %v", err)
	}
	if _, err := ioReadFull(b1, make([]byte, 5)); err != nil {
		t.Fatalf("第一对信道应仍存活: %v", err)
	}
}
