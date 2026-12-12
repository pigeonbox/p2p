package client

import "testing"
import "time"

// TestQUICKeepAliveInvariants QUIC 保活不变量(p2p#91):
//
//  1. quicKeepAlivePeriod < quicMaxIdleTimeout —— quic-go 语义:keepalive
//     若 ≥ MaxIdleTimeout,PING 永不触发(连接先被 idle 杀死),保活形同虚设;
//  2. quicKeepAlivePeriod ≤ 30s —— 常见 NAT UDP 映射存活窗下界 30s,
//     15s 落窗内 ⇒ 打洞后的公网映射在空闲期不被 NAT 回收。
//
// 负对照:把 quicKeepAlivePeriod 改成 61s ⇒ 本用例红。
func TestQUICKeepAliveInvariants(t *testing.T) {
	if quicKeepAlivePeriod >= quicMaxIdleTimeout {
		t.Fatalf("QUIC keepalive(%s) 必须 < MaxIdleTimeout(%s):否则 PING 永不触发,保活失效",
			quicKeepAlivePeriod, quicMaxIdleTimeout)
	}
	if quicKeepAlivePeriod > 30*time.Second {
		t.Fatalf("QUIC keepalive(%s) 必须 ≤ 30s:常见 NAT UDP 映射窗下界为 30s,超过则空闲期映射可能先被回收",
			quicKeepAlivePeriod)
	}
}
