package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type sseTestFrame struct {
	ID   string
	Data string
}

func newSSETestServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	s := &Server{token: "tk", loopback: false, mgr: NewManager(), cfg: &cfgStore{}}
	s.pairs, _ = newPairStore(pairCodeTTL)
	s.sessions = newSessionStore()
	ts := httptest.NewServer(s.routes())
	t.Cleanup(ts.Close)
	return s, ts
}

func openSSETest(t *testing.T, base, lastEventID string) (*http.Response, *bufio.Reader, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/events", nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	req.Header.Set("X-P2PCWEB", "tk")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("SSE 连接失败: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("SSE 状态码 %d", resp.StatusCode)
	}
	return resp, bufio.NewReader(resp.Body), cancel
}

func readSSEFrame(raw *bufio.Reader) (sseTestFrame, error) {
	var f sseTestFrame
	var data []string
	for {
		line, err := raw.ReadString('\n')
		if err != nil {
			return f, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if f.ID != "" || len(data) > 0 {
				f.Data = strings.Join(data, "\n")
				return f, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "id:") {
			f.ID = strings.TrimSpace(line[3:])
		} else if strings.HasPrefix(line, "data:") {
			data = append(data, strings.TrimPrefix(line[5:], " "))
		}
	}
}

func nextSSEFrame(t *testing.T, raw *bufio.Reader) sseTestFrame {
	t.Helper()
	type res struct {
		f   sseTestFrame
		err error
	}
	ch := make(chan res, 1)
	go func() {
		f, err := readSSEFrame(raw)
		ch <- res{f, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("读 SSE 帧失败: %v", r.err)
		}
		return r.f
	case <-time.After(5 * time.Second):
		t.Fatal("5s 内未收到 SSE 帧")
		return sseTestFrame{}
	}
}

func decodeEvent(t *testing.T, frame sseTestFrame) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(frame.Data), &m); err != nil {
		t.Fatalf("SSE data 非 JSON: %v (id=%s)", err, frame.ID)
	}
	return m
}

// TestSSEInitialSnapshotAndLive 首连（无游标）收到状态快照（id=1），
// 后续实时事件使用同一单调游标；响应头符合 SSE 四件套。
func TestSSEInitialSnapshotAndLive(t *testing.T) {
	s, ts := newSSETestServer(t)
	resp, raw, cancel := openSSETest(t, ts.URL, "")
	defer cancel()
	defer func() { _ = resp.Body.Close() }()

	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type=%q", ct)
	}
	if resp.Header.Get("Cache-Control") != "no-cache" || resp.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("SSE 头缺失: %v", resp.Header)
	}

	f1 := nextSSEFrame(t, raw)
	if f1.ID != "1" {
		t.Fatalf("首帧 id=%q want 1", f1.ID)
	}
	if m := decodeEvent(t, f1); m["type"] != "state" {
		t.Fatalf("首帧应为 state 快照: %v", m)
	}

	s.mgr.broadcast(Event{Type: "log", Line: "hello"})
	f2 := nextSSEFrame(t, raw)
	if f2.ID != "2" {
		t.Fatalf("实时帧 id=%q want 2", f2.ID)
	}
	if m := decodeEvent(t, f2); m["type"] != "log" || m["line"] != "hello" {
		t.Fatalf("实时事件不符: %v", m)
	}

	s.mgr.broadcast(Event{Type: "progress", Got: 10, Total: 20})
	f3 := nextSSEFrame(t, raw)
	if f3.ID != "3" {
		t.Fatalf("进度帧 id=%q want 3", f3.ID)
	}
	if m := decodeEvent(t, f3); m["type"] != "progress" || m["got"].(float64) != 10 {
		t.Fatalf("进度事件不符: %v", m)
	}
}

// TestSSEReplaySinceLastEventID 断线重连携带 Last-Event-ID：只补发窗口内
// 漏帧（不重发状态快照），随后继续接收实时帧。
func TestSSEReplaySinceLastEventID(t *testing.T) {
	s, ts := newSSETestServer(t)
	s.mgr.broadcast(Event{Type: "log", Line: "a"}) // id=1
	s.mgr.broadcast(Event{Type: "log", Line: "b"}) // id=2

	resp, raw, cancel := openSSETest(t, ts.URL, "1")
	defer cancel()
	defer func() { _ = resp.Body.Close() }()

	f := nextSSEFrame(t, raw)
	if f.ID != "2" {
		t.Fatalf("回放首帧 id=%q want 2", f.ID)
	}
	if m := decodeEvent(t, f); m["line"] != "b" {
		t.Fatalf("回放帧内容不符: %v", m)
	}
	s.mgr.broadcast(Event{Type: "log", Line: "c"}) // id=3
	f = nextSSEFrame(t, raw)
	if f.ID != "3" {
		t.Fatalf("回放后实时帧 id=%q want 3", f.ID)
	}
	if m := decodeEvent(t, f); m["line"] != "c" {
		t.Fatalf("实时帧内容不符: %v", m)
	}
}

// TestSSEStaleCursorFallsBackToSnapshot 服务重启后旧游标（大于当前最大 ID）
// 按首次连接处理，返回状态快照而不是静默丢事件。
func TestSSEStaleCursorFallsBackToSnapshot(t *testing.T) {
	s, ts := newSSETestServer(t)
	s.mgr.broadcast(Event{Type: "log", Line: "old"}) // id=1

	resp, raw, cancel := openSSETest(t, ts.URL, "999")
	defer cancel()
	defer func() { _ = resp.Body.Close() }()

	f := nextSSEFrame(t, raw)
	if f.ID != "2" {
		t.Fatalf("陈旧游标后快照 id=%q want 2", f.ID)
	}
	if m := decodeEvent(t, f); m["type"] != "state" {
		t.Fatalf("陈旧游标应回落 state 快照: %v", m)
	}
}

// TestSSEReplayWindowBoundedByBytes F6：回放窗口同时受帧数与总字节上限
// 约束（大日志帧不撑爆内存），仍保留最新帧。
func TestSSEReplayWindowBoundedByBytes(t *testing.T) {
	m := NewManager()
	big := strings.Repeat("x", 300*1024)
	for i := 0; i < 8; i++ {
		m.broadcast(Event{Type: "log", Line: big})
	}
	evs := m.replaySSEEvents(context.Background(), 1)
	if len(evs) == 0 || len(evs) >= 8 {
		t.Fatalf("回放窗口未按字节裁剪: len=%d", len(evs))
	}
	total := 0
	for _, e := range evs {
		total += len(e.Data)
	}
	if total > sseReplayMaxBytes {
		t.Fatalf("回放窗口超字节上限: %d > %d", total, sseReplayMaxBytes)
	}
	if evs[len(evs)-1].ID != m.LastEventID() {
		t.Fatalf("回放窗口应保留最新帧: last=%d want=%d", evs[len(evs)-1].ID, m.LastEventID())
	}
}
