package client

import "testing"

// TestQUICKeepAliveInvariants QUIC 保活不变量之 quic-go 语义半边(p2p#91)：
//
//	quicKeepAlivePeriod < quicMaxIdleTimeout —— quic-go 语义:keepalive 若
//	≥ MaxIdleTimeout,PING 永不触发(连接先被 idle 杀死),保活形同虚设。
//
// 与 keepalive_audit_test.go 的分工(两条互补,缺一不可):
//   - 那条钉「keepalive 别调大」(≥NAT 下界 30s ⇒ 映射先失效);
//   - 本条钉「MaxIdleTimeout 别调小」(≤keepalive ⇒ PING 永不触发)——
//     MaxIdleTimeout 降到 10s 而 keepalive 仍 15s 时,只有本条会红。
//
// 引用提取后的包级常量(值与历史字面量逐字一致),transport.go 改值即刻跟随。
//
// 负对照:把 quicMaxIdleTimeout 改成 10s ⇒ 本用例红。
func TestQUICKeepAliveInvariants(t *testing.T) {
	if quicKeepAlivePeriod >= quicMaxIdleTimeout {
		t.Fatalf("QUIC keepalive(%s) 必须 < MaxIdleTimeout(%s):否则 PING 永不触发,保活失效",
			quicKeepAlivePeriod, quicMaxIdleTimeout)
	}
}
