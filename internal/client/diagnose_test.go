package client

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pigeonbox/p2p/internal/reflect"
)

// byName 按名字索引自检结果(同名以首个为准,Diagnose 不产同名)。
func byName(checks []Check) map[string]Check {
	m := make(map[string]Check, len(checks))
	for _, c := range checks {
		if _, ok := m[c.Name]; !ok {
			m[c.Name] = c
		}
	}
	return m
}

// writeKey 写一个合法 Ed25519 seed hex 密钥文件。
func writeKey(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("写密钥: %v", err)
	}
}

// TestDiagnoseKeyChecks 密钥三态:缺失目录可写 ok / 合法 ok / 损坏 warn /
// 父为文件(目录不可创建) fail。
func TestDiagnoseKeyChecks(t *testing.T) {
	dir := t.TempDir()

	// 缺失 → ok:目录可写,首用自建
	missing := filepath.Join(dir, "sub", "node.key")
	if c := checkKey(missing); c.Status != CheckOK {
		t.Fatalf("缺失密钥应 ok(目录可写), got %s: %s", c.Status, c.Detail)
	}

	// 合法(64 hex = 32 字节 seed)→ ok
	valid := filepath.Join(dir, "valid.key")
	writeKey(t, valid, strings.Repeat("ab", 32))
	if c := checkKey(valid); c.Status != CheckOK || !strings.Contains(c.Detail, "就绪") {
		t.Fatalf("合法密钥应 ok, got %s: %s", c.Status, c.Detail)
	}

	// 损坏 → warn(自动重生成=身份变更,是排障要点)
	bad := filepath.Join(dir, "bad.key")
	writeKey(t, bad, "not-hex")
	if c := checkKey(bad); c.Status != CheckWarn || !strings.Contains(c.Detail, "损坏") {
		t.Fatalf("损坏密钥应 warn, got %s: %s", c.Status, c.Detail)
	}

	// 父路径是文件 → MkdirAll 失败 → fail
	fileAsDir := filepath.Join(dir, "afile")
	writeKey(t, fileAsDir, "x")
	if c := checkKey(filepath.Join(fileAsDir, "node.key")); c.Status != CheckFail {
		t.Fatalf("父为文件应 fail, got %s: %s", c.Status, c.Detail)
	}
}

// TestDiagnoseAllGreen 全绿场景:注册中心(健康)+ 同端口 UDP 反射器 + 中继
// TCP 监听 + 合法密钥 ⇒ 四项全 ok 且无 crossnet。拓扑与生产一致(HTTP 与
// 反射器同端口——doctor 从 registry URL 推导反射器地址)。
func TestDiagnoseAllGreen(t *testing.T) {
	// 中继 TCP 监听(Dial 靠 backlog 完成握手,无需 accept)
	relayLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("中继监听: %v", err)
	}
	t.Cleanup(func() { _ = relayLn.Close() })
	relayPort := relayLn.Addr().(*net.TCPAddr).Port

	// 注册中心 HTTP(同端口跑反射器 UDP)
	httpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("注册中心监听: %v", err)
	}
	port := httpLn.Addr().(*net.TCPAddr).Port
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatalf("反射器 UDP 监听(与注册中心同端口): %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go reflect.Serve(ctx, udp, nil)
	t.Cleanup(func() { cancel(); _ = udp.Close() })

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok", "version": "test", "relay_port": relayPort,
			"relay_pool": []string{relayLn.Addr().String()},
		})
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() { _ = srv.Serve(httpLn) }()
	t.Cleanup(func() { _ = srv.Close() })

	keyPath := filepath.Join(t.TempDir(), "node.key")
	writeKey(t, keyPath, strings.Repeat("cd", 32))

	checks := Diagnose(Options{Registry: "http://" + httpLn.Addr().String(), NodeKeyPath: keyPath}, 2*time.Second)
	m := byName(checks)
	for _, c := range checks {
		if c.Status == CheckFail {
			t.Errorf("全绿场景出现 fail: %s → %s", c.Name, c.Detail)
		}
	}
	for _, name := range []string{"key", "registry", "reflector", "relay"} {
		if c, ok := m[name]; !ok {
			t.Errorf("缺少 %s 检查项", name)
		} else if c.Status != CheckOK {
			t.Errorf("%s 应 ok, got %s: %s", name, c.Status, c.Detail)
		}
	}
	if _, ok := m["crossnet"]; ok {
		t.Error("单项全通不应触发 crossnet 合成判定")
	}
}

// TestDiagnoseRegistryDown 注册中心不可达:registry fail、反射器与中继 warn、
// 组合判定 crossnet fail(直连前提与兜底双失效=跨网必败)。
func TestDiagnoseRegistryDown(t *testing.T) {
	// 必然没人监听的端口
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()

	keyPath := filepath.Join(t.TempDir(), "node.key")
	writeKey(t, keyPath, strings.Repeat("ef", 32))

	// 显式 --relay 也指向死端口:避免本机恰有服务监听 12347 干扰判定
	checks := Diagnose(Options{
		Registry:    "http://" + dead,
		RelayAddr:   dead,
		NodeKeyPath: keyPath,
	}, 400*time.Millisecond)
	m := byName(checks)

	if c := m["key"]; c.Status != CheckOK {
		t.Errorf("密钥应 ok, got %s: %s", c.Status, c.Detail)
	}
	if c := m["registry"]; c.Status != CheckFail {
		t.Errorf("注册中心不可达应 fail, got %s: %s", c.Status, c.Detail)
	}
	if c := m["reflector"]; c.Status == CheckOK {
		t.Errorf("反射器不应通(死端口), got ok: %s", c.Detail)
	}
	if c := m["relay"]; c.Status == CheckOK {
		t.Errorf("中继不应通(死端口), got ok: %s", c.Detail)
	}
	if c, ok := m["crossnet"]; !ok {
		t.Error("反射器与中继双失效应触发 crossnet")
	} else if c.Status != CheckFail {
		t.Errorf("crossnet 应 fail, got %s: %s", c.Status, c.Detail)
	}
}

// TestDiagnosePartialRegistry 多注册中心部分可达:registry 聚合 warn
// (failover 仍可用,不算阻断);传输路径(反射器指主源=死;中继显式指活)
// 单独评——反射器 warn 但中继 ok ⇒ 不触发 crossnet。
func TestDiagnosePartialRegistry(t *testing.T) {
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := deadLn.Addr().String()
	_ = deadLn.Close()

	live := startHealthServer(t, 0)
	relayLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relayLn.Close() })

	keyPath := filepath.Join(t.TempDir(), "node.key")
	writeKey(t, keyPath, strings.Repeat("12", 32))

	checks := Diagnose(Options{
		Registry:         "http://" + dead,        // 主基址死
		RegistriesJoined: live + ",",              // CLI 逗号形态(含空段)→ Diagnose 自拆,与 New 同式
		RelayAddr:        relayLn.Addr().String(), // 中继显式可达
		NodeKeyPath:      keyPath,
	}, 400*time.Millisecond)
	m := byName(checks)

	if c := m["registry"]; c.Status != CheckWarn {
		t.Errorf("部分可达应 warn(failover 可用), got %s: %s", c.Status, c.Detail)
	}
	if c := m["relay"]; c.Status != CheckOK {
		t.Errorf("显式中继应 ok, got %s: %s", c.Status, c.Detail)
	}
	if c, ok := m["crossnet"]; ok {
		t.Errorf("中继可达不应触发 crossnet, got %s: %s", c.Status, c.Detail)
	}
}

// startHealthServer 起一个只提供 /health 的注册中心,返回基址。
func startHealthServer(t *testing.T, relayPort int) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		body := map[string]any{"status": "ok", "version": "test", "relay_port": relayPort}
		if relayPort > 0 {
			body["relay_pool"] = []string{net.JoinHostPort("127.0.0.1", strconv.Itoa(relayPort))}
		}
		_ = json.NewEncoder(w).Encode(body)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String()
}

// TestExpandFirstLocked 展开口径锁:单地址消费方(reflectOwn/discoverHealth)
// 与 registryChain 共用 expandFirst——URL 形原样、IP 补默认端口(离线可验,
// 不触发 DNS)、空串回退。裸域名的 DNS 路径由网络决定,不进单测。
func TestExpandFirstLocked(t *testing.T) {
	cases := []struct{ in, want string }{
		{"http://h:1/x/", "http://h:1/x"},
		{"http://h:9", "http://h:9"},
		{"1.2.3.4", "http://1.2.3.4:12346"},
		{"1.2.3.4:5678", "http://1.2.3.4:5678"},
		{"", ""},
	}
	for _, c := range cases {
		if got := expandFirst(c.in); got != c.want {
			t.Errorf("expandFirst(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// TestFetchHealthStatus 非 200 报错(doctor 与 discoverHealth 同判据)。
func TestFetchHealthStatus(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot) // 418 ⇒ fetchHealth 报错
		_, _ = w.Write([]byte(`{"relay_port":1}`))
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	if _, err := fetchHealth("http://"+ln.Addr().String(), time.Second); err == nil {
		t.Fatal("非 200 应报错")
	}
}

// TestDiagnoseDevicesAuditSyncChecks 设备表/审计链/同步计划索引只读自检：
// 缺失 ok；损坏/篡改/断链 fail-closed；正常 ok。
func TestDiagnoseDevicesAuditSyncChecks(t *testing.T) {
	dir := t.TempDir()
	devPath := filepath.Join(dir, "devices.json")
	keyPath := filepath.Join(dir, "node.key")
	writeKey(t, keyPath, strings.Repeat("ab", 32))

	// 缺失：全部 ok
	if c := checkDevices(devPath); c.Status != CheckOK || !strings.Contains(c.Detail, "尚未登记") {
		t.Fatalf("缺设备表应 ok: %+v", c)
	}
	if c := checkAudit(devPath); c.Status != CheckOK {
		t.Fatalf("缺审计日志应 ok: %+v", c)
	}
	if c := checkSyncIndexes(devPath); c.Status != CheckOK || !strings.Contains(c.Detail, "未配置") {
		t.Fatalf("缺同步计划应 ok: %+v", c)
	}

	// 正常设备表 + 审计链 + 同步计划/索引
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	id := testNodeID("diag")
	if _, err := st.Trust(id, "NAS", make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Revoke(testNodeID("rev"), "lost"); err != nil {
		t.Fatal(err)
	}
	if err := AppendAudit(DefaultAuditLogPath(devPath), AuditEvent{Event: "device_trusted", NodeID: id, Detail: "x"}); err != nil {
		t.Fatal(err)
	}
	if err := AppendAudit(DefaultAuditLogPath(devPath), AuditEvent{Event: "device_revoked", NodeID: testNodeID("rev"), Detail: "lost"}); err != nil {
		t.Fatal(err)
	}
	if c := checkDevices(devPath); c.Status != CheckOK || !strings.Contains(c.Detail, "trusted=1 revoked=1") {
		t.Fatalf("设备表检查异常: %+v", c)
	}
	if c := checkAudit(devPath); c.Status != CheckOK || !strings.Contains(c.Detail, "checked=2") {
		t.Fatalf("审计链检查异常: %+v", c)
	}
	pst, err := OpenSyncPlanStore(devPath)
	if err != nil {
		t.Fatal(err)
	}
	folderID := strings.Repeat("ab", 16)
	if _, err := pst.Add(SyncPlan{FolderID: folderID, PeerNodeID: id, Root: dir, Interval: "30s"}); err != nil {
		t.Fatal(err)
	}
	idx, err := OpenFolderIndex(devPath, folderID)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.PutBatch([]SyncEntry{
		{Name: "a.txt", Size: 1, MtimeMS: 1},
		{Name: "a.txt.sync-conflict-aaaa-1", Size: 1, MtimeMS: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if c := checkSyncIndexes(devPath); c.Status != CheckOK || !strings.Contains(c.Detail, "同步计划 1 个") ||
		!strings.Contains(c.Detail, "冲突副本 1") {
		t.Fatalf("同步计划检查异常: %+v", c)
	}

	// 设备表损坏 → fail
	corruptDev := filepath.Join(dir, "corrupt-devices.json")
	if err := os.WriteFile(corruptDev, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c := checkDevices(corruptDev); c.Status != CheckFail {
		t.Fatalf("损坏设备表应 fail: %+v", c)
	}
	// 审计链篡改 → fail
	auditPath := DefaultAuditLogPath(devPath)
	b, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	lines[0] = strings.Replace(lines[0], `"detail":"x"`, `"detail":"tampered"`, 1)
	if err := os.WriteFile(auditPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c := checkAudit(devPath); c.Status != CheckFail || !strings.Contains(c.Detail, "破损") {
		t.Fatalf("篡改审计链应 fail: %+v", c)
	}
	// 同步计划损坏 → fail；索引损坏 → fail
	planPath := SyncPlanPath(devPath)
	if err := os.WriteFile(planPath, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c := checkSyncIndexes(devPath); c.Status != CheckFail {
		t.Fatalf("损坏同步计划应 fail: %+v", c)
	}
	corruptDir := filepath.Join(dir, "corrupt-sync")
	if err := os.MkdirAll(filepath.Join(corruptDir, "sync"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, "sync", "plans.json"),
		[]byte(`{"version":1,"plans":[{"folder_id":"`+folderID+`","peer_node_id":"`+id+`","root":"/tmp","interval":"30s"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, "sync", folderID+".json"), []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c := checkSyncIndexes(corruptDir); c.Status != CheckFail {
		t.Fatalf("损坏同步索引应 fail: %+v", c)
	}
	// Diagnose 整体包含新增检查项
	checks := Diagnose(Options{Registry: "http://127.0.0.1:1", NodeKeyPath: keyPath, DevicesPath: devPath}, 150*time.Millisecond)
	m := byName(checks)
	for _, name := range []string{"devices", "audit", "sync"} {
		if _, ok := m[name]; !ok {
			t.Fatalf("Diagnose 缺 %s 检查项", name)
		}
	}
}
