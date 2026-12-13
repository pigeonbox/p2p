package client

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/relay"
)

// TestRelayPoolDiscovery /health 带 relay_pool ⇒ 池整体下发（p2p#89）；
// relayAddr() = 优先级头名（单地址消费方旧语义面）；缓存一次命中。
func TestRelayPoolDiscovery(t *testing.T) {
	var hits int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","version":"test","relay_port":56787,` +
			`"relay_pool":["r1.example:12347","r2.example:12348"]}`))
	}))
	defer ts.Close()

	c := &Client{opt: Options{Registry: ts.URL}}
	want := []string{"r1.example:12347", "r2.example:12348"}
	got := c.relayAddrs()
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("relayAddrs = %v, want %v", got, want)
	}
	if c.relayAddr() != want[0] {
		t.Fatalf("relayAddr 应为池首（优先级头名）: %q", c.relayAddr())
	}
	if got2 := c.relayAddrs(); len(got2) != 2 || hits != 1 {
		t.Fatalf("缓存失效: %v hits=%d", got2, hits)
	}
}

// TestRelayPoolSingleElementEqualsLegacy 单元素池 = 旧行为：老服务器
// （无 relay_pool）回退推导的地址与旧版逐字一致（已有 TestRelayAddrDiscovery
// 锁 host:port 形态），且 relayAddrs 单元素可直接被单地址消费方使用。
func TestRelayPoolSingleElementEqualsLegacy(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","version":"old","relay_port":56787}`))
	}))
	defer ts.Close()

	c := &Client{opt: Options{Registry: ts.URL}}
	addrs := c.relayAddrs()
	if len(addrs) != 1 {
		t.Fatalf("老服务器应单元素池: %v", addrs)
	}
	if addrs[0] != c.relayAddr() {
		t.Fatalf("单元素池首应等于 relayAddr: %q vs %q", addrs[0], c.relayAddr())
	}
}

// TestRelayReachableFailover 探测顺延（p2p#89 池语义）：池中有任一活
// 监听即 true；全死 false；空池 false。预算均分下单元素不吃亏。
func TestRelayReachableFailover(t *testing.T) {
	// 活监听
	live, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = live.Close() }()
	// 死端口：占用后立刻关，保证无人监听
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	if !relayReachable([]string{deadAddr, live.Addr().String()}, 2*time.Second) {
		t.Fatal("池中含活地址应判可达（顺延命中）")
	}
	if relayReachable([]string{deadAddr}, 2*time.Second) {
		t.Fatal("全死池应判不可达")
	}
	if relayReachable(nil, 2*time.Second) {
		t.Fatal("空池应判不可达")
	}
	// 单元素语义：活地址单独在池 → true（=旧单地址探测）
	if !relayReachable([]string{live.Addr().String()}, 2*time.Second) {
		t.Fatal("单元素活地址应可达")
	}
}

// TestEstablishRelayPoolFailover 池接入失败面：全部失败须点名池大小
// （排障要能看出「试了几个、末错是什么」）；空池显式报错不 panic。
func TestEstablishRelayPoolFailover(t *testing.T) {
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	_, err = establishRelayPool(make([]byte, 32), []string{deadAddr, deadAddr}, "tok", true)
	if err == nil {
		t.Fatal("全死池应报错")
	}
	if !strings.Contains(err.Error(), "全部失败(2 个)") {
		t.Fatalf("错误应点名池大小: %v", err)
	}
	if _, err := establishRelayPool(make([]byte, 32), nil, "tok", true); err == nil ||
		!strings.Contains(err.Error(), "池为空") {
		t.Fatalf("空池应显式报错: %v", err)
	}
}

// TestEstablishRelayPoolDrillFailover 单中继宕机演练（p2p#89 验收）：
// 池 = [死中继, 活中继]，发送/接收两侧均从死中继顺延到活中继完成接入与
// wire 握手 ⇒ 会话自动换中继成功。负对照形态（单死池全失败）已由
// TestEstablishRelayPoolFailover 钉住；单中继现状行为由既有
// TestSendRecvForcedRelay（单地址强制中继全会话）钉住。
func TestEstablishRelayPoolDrillFailover(t *testing.T) {
	// 活中继（relay.Serve 零 Params = 出厂缺省治理）
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = relay.Serve(ctx, ln, relay.Params{}) }()
	t.Cleanup(func() { _ = ln.Close() })

	// 死中继：占用后立刻关，保证无人监听
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	pool := []string{deadAddr, ln.Addr().String()}
	session := make([]byte, 32)
	const token = "pool-drill-token" // relay 以 token 为 waiting 表键,两侧同值即配对
	errCh := make(chan error, 2)
	for _, sender := range []bool{true, false} {
		go func(isSender bool) {
			x, err := establishRelayPool(session, pool, token, isSender)
			if err == nil {
				x.cleanup()
			}
			errCh <- err
		}(sender)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("侧 %d 应跳过死中继在活中继完成接入: %v", i, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("接入演练超时（顺延/配对/握手链路卡住）")
		}
	}
}
