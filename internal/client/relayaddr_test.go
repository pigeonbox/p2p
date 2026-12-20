package client

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRelayAddrDiscovery(t *testing.T) {
	var hits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","version":"test","relay_pool":["r1.example:56787","r2.example:56788"]}`))
	}))
	defer ts.Close()

	c := &Client{opt: Options{Registry: ts.URL}}
	want := []string{"r1.example:56787", "r2.example:56788"}
	got, err := c.relayAddrs()
	if err != nil || len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("relayAddrs = %v err=%v, want %v", got, err, want)
	}
	if got2, err2 := c.relayAddrs(); err2 != nil || len(got2) != 2 || hits.Load() != 1 {
		t.Fatalf("缓存失效: got=%v err=%v hits=%d", got2, err2, hits.Load())
	}
}

func TestRelayAddrMissingPoolErrors(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","version":"old"}`))
	}))
	defer ts.Close()

	c := &Client{opt: Options{Registry: ts.URL}}
	if _, err := c.relayAddrs(); err == nil || !strings.Contains(err.Error(), "relay_pool") {
		t.Fatalf("缺少 relay_pool 应报错, got %v", err)
	}
}

func TestRelayAddrExplicitWins(t *testing.T) {
	c := &Client{opt: Options{Registry: "http://127.0.0.1:1", RelayAddr: "relay.example:9999"}}
	got, err := c.relayAddrs()
	if err != nil || len(got) != 1 || got[0] != "relay.example:9999" {
		t.Fatalf("显式 --relay 未生效: %v err=%v", got, err)
	}
}
