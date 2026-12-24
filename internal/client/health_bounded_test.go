package client

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestFetchHealthRejectsOversizedBody /health 响应体走 httpjson.DecodeJSON 有界读
// （1MiB）：超限显式报错，不把整份异常响应读进内存/半截解码。
func TestFetchHealthRejectsOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"` + strings.Repeat("a", 2<<20) + `"}`))
	}))
	defer srv.Close()
	if _, err := fetchHealth(srv.URL, 2*time.Second); err == nil {
		t.Fatal("超限 /health 响应应失败")
	} else if !strings.Contains(err.Error(), "health 响应解析") {
		t.Fatalf("错误应带上下文: %v", err)
	}
}
