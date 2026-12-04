package client

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestResolveRetryHonorsRetryAfter 429 的 Retry-After 必须端到端参与退避:
// 服务端写头 → httpjson.RetryAfterTransport 捕获进 sink → retry.DelayHint
// 采信(封顶 MaxDelay、不叠抖动)。缺失任一环 = 建议失效,客户端按 400~600ms
// 本地曲线持续撞击限流窗口。
func TestResolveRetryHonorsRetryAfter(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"请求过于频繁"}`))
			return
		}
		_, _ = w.Write([]byte(`{"node_id":"` + validNodeID + `"}`))
	}))
	defer srv.Close()

	api := newRegistryAPI(srv.URL)
	c := &Client{opt: Options{Registry: srv.URL}}
	start := time.Now()
	got, err := c.resolveRetry(api, "ABCD-EFGH-JKMN", 5*time.Second)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("第二轮应成功: %v", err)
	}
	if got != validNodeID {
		t.Fatalf("node_id = %q, want %q", got, validNodeID)
	}
	if hits.Load() != 2 {
		t.Fatalf("应恰好 2 次请求, got %d", hits.Load())
	}
	// 采信建议 ⇒ 退避 = 1s(建议不叠抖动);未采信只能走本地曲线 400~600ms。
	if elapsed < 900*time.Millisecond {
		t.Fatalf("未采信 Retry-After:1(退避 %v;本地曲线仅 400~600ms)", elapsed)
	}
}
