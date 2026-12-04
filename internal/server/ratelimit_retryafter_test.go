package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"golang.org/x/time/rate"
)

// TestRateLimit429CarriesRetryAfter 429 必须带 Retry-After(客户端退避单源:
// httpjson sink → retry.DelayHint 据此采信;缺失=客户端只能按本地曲线盲退避,
// 服务端的限流窗口被 400~600ms 固定节奏持续撞击)。建议间隔 = ceil(1/rate) 秒。
func TestRateLimit429CarriesRetryAfter(t *testing.T) {
	cases := []struct {
		name      string
		rate      float64
		wantRetry string
	}{
		{"1每秒 → 1s", 1, "1"},
		{"0.5每秒 → 2s", 0.5, "2"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := &Server{metrics: NewMetrics()}
			l := newKeyedLimiter(context.Background(), rate.Limit(c.rate), 1)
			defer func() { _ = l.Close(context.Background()) }()
			h := s.withLimit(l, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodGet, "/v1/resolve/x", nil)
			req.RemoteAddr = "203.0.113.9:5555"
			rec1 := httptest.NewRecorder()
			h(rec1, req)
			if rec1.Code != http.StatusOK {
				t.Fatalf("首发应放行, got %d", rec1.Code)
			}
			rec2 := httptest.NewRecorder()
			h(rec2, req)
			if rec2.Code != http.StatusTooManyRequests {
				t.Fatalf("第二发应 429, got %d", rec2.Code)
			}
			if got := rec2.Header().Get("Retry-After"); got != c.wantRetry {
				t.Fatalf("Retry-After = %q, want %q", got, c.wantRetry)
			}
		})
	}
}
