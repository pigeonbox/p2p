package main

import (
	"bytes"
	"crypto/rand"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/client"
)

// TestWebSendTrustRecordsDevice R2 设备配对：网页发送勾选「信任此设备」→
// 子进程传 --trust → 成功后双方设备表各写入对端 + 共享同一 PAKE 派生链路密钥，
// 并回流 trusted 事件（含对端短 ID）。
func TestWebSendTrustRecordsDevice(t *testing.T) {
	f := newP2PFixture(t)

	dir := t.TempDir()
	senderDev := filepath.Join(dir, "sender-devices.json")
	recvDev := filepath.Join(dir, "recv-devices.json")
	recvKey := filepath.Join(dir, "recv.key")
	t.Setenv("PB_P2P_DEVICES_FILE", senderDev)

	payload := make([]byte, 64<<10)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	fileName := "trust-e2e.bin"

	s := &Server{
		token:       "tk",
		loopback:    true,
		maxUpload:   1 << 20,
		outDir:      t.TempDir(),
		relay:       f.relay,
		noPunch:     true,
		cfg:         newCfgStoreAt(filepath.Join(dir, "c.json")),
		mgr:         NewManager(),
		devicesPath: senderDev,
		nodeKeyPath: filepath.Join(dir, "sender.key"),
	}
	ts := httptest.NewServer(s.routes())
	defer ts.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))
	s.port = port
	events := s.mgr.Subscribe()

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", fileName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/api/send?registry="+url.QueryEscape(f.base)+"&trust=1", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	s.handleSend(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("上传期望 202, got %d: %s", w.Code, w.Body.String())
	}
	code := decodeField(t, w.Body.String(), "code")
	waitForAnnounce(t, f.base, code)

	rc, err := client.New(client.Options{
		Registry:    f.base,
		NodeKeyPath: recvKey,
		DevicesPath: recvDev,
		RelayAddr:   f.relay,
		PunchBudget: 3 * time.Second,
		Quiet:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	files, err := rc.Receive(code, t.TempDir())
	if err != nil {
		t.Fatalf("接收失败: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("期望 1 个文件, got %d", len(files))
	}
	recvID, ok := client.ReadLocalNodeID(recvKey)
	if !ok {
		t.Fatal("读取接收端 node_id 失败")
	}
	if _, err := client.TrustPeerFromSession(rc, recvDev, ""); err != nil {
		t.Fatalf("接收端信任记录失败: %v", err)
	}

	sawTrusted, sawExit := false, false
	deadline := time.After(30 * time.Second)
	for !sawExit {
		select {
		case ev := <-events:
			switch ev.Type {
			case "trusted":
				if ev.From != recvID || ev.ShortID != client.ShortNodeID(recvID) {
					t.Fatalf("trusted 事件异常: from=%q short=%q want=%q/%q", ev.From, ev.ShortID, recvID, client.ShortNodeID(recvID))
				}
				sawTrusted = true
			case "exit":
				if ev.Exit != 0 {
					t.Fatalf("发送侧退出码 %d: %s", ev.Exit, ev.Err)
				}
				sawExit = true
			}
		case <-deadline:
			t.Fatal("30s 内未收到发送侧 exit 事件")
		}
	}
	if !sawTrusted {
		t.Fatal("未收到 trusted 事件")
	}

	// 发送端设备表：对端 = 接收端，链路密钥已落盘
	sst, err := client.OpenDeviceStore(senderDev)
	if err != nil {
		t.Fatal(err)
	}
	sRec, ok := sst.Get(recvID)
	if !ok || sRec.State != client.DeviceStateTrusted || sRec.LinkKey == "" {
		t.Fatalf("发送端设备表异常: ok=%v rec=%+v", ok, sRec)
	}
	// 接收端设备表：对端 = 发送端；双方链路密钥一致
	rst, err := client.OpenDeviceStore(recvDev)
	if err != nil {
		t.Fatal(err)
	}
	recs := rst.Snapshot()
	if len(recs) != 1 || recs[0].State != client.DeviceStateTrusted || recs[0].LinkKey == "" {
		t.Fatalf("接收端设备表异常: %+v", recs)
	}
	if recs[0].LinkKey != sRec.LinkKey {
		t.Fatal("双方 PAKE 派生的长期链路密钥不一致")
	}
	// 双方审计均有 device_trusted
	for _, p := range []string{senderDev, recvDev} {
		raw, err := os.ReadFile(client.DefaultAuditLogPath(p))
		if err != nil || !bytes.Contains(raw, []byte(`"event":"device_trusted"`)) {
			t.Fatalf("审计缺少 device_trusted (%s): err=%v body=%s", p, err, raw)
		}
	}
}
