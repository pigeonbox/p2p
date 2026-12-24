package client

// #167 节点身份（node.key）与同步状态生命周期对齐的回归测试：
//   - ResolveNodeKeyPath 缺省联动（显式 key > 随设备表同目录 > cache 缺省）；
//   - client.New / NewDaemon 落盘行为（身份随持久状态走）；
//   - doctor identity 自检（持久状态 + cache 密钥位 → warn）；
//   - 可读失败信号（解析 miss / 等待超时文案点名「身份已轮换」）。

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResolveNodeKeyPath(t *testing.T) {
	dir := t.TempDir()
	dev := filepath.Join(dir, "state", "devices.json")
	cache := DefaultNodeKeyPath()

	// 显式 key 最高优先（设备表/env 同给也不夺）
	if got := ResolveNodeKeyPath(dir+"/k.key", dev); got != dir+"/k.key" {
		t.Fatalf("显式 key 应最高优先, got %s", got)
	}
	if got := ResolveNodeKeyPath("  ", dev); got != filepath.Join(dir, "state", "node.key") {
		t.Fatalf("key 空白应随设备表同目录, got %s", got)
	}
	// 空白设备表参数不触发联动
	if got := ResolveNodeKeyPath("", "   "); got != cache {
		t.Fatalf("设备表空白应回落 cache 缺省, got %s", got)
	}
	// env PB_P2P_DEVICES_FILE 显式亦联动
	t.Setenv("PB_P2P_DEVICES_FILE", dev)
	if got := ResolveNodeKeyPath("", ""); got != filepath.Join(dir, "state", "node.key") {
		t.Fatalf("env 设备表应联动 key 同目录, got %s", got)
	}
	// env 与显式设备表同给：显式设备表优先
	if got := ResolveNodeKeyPath("", dir+"/other/devices.json"); got != filepath.Join(dir, "other", "node.key") {
		t.Fatalf("显式设备表应优先于 env, got %s", got)
	}
}

// TestNewNodeKeyFollowsDevicesStore client.New 落盘行为：env 设备表显式时
// node.key 创建在其同目录（容器只持久化 devices 目录即身份持久——#167 主场景）；
// 显式 key 优先级不变。
func TestNewNodeKeyFollowsDevicesStore(t *testing.T) {
	dir := t.TempDir()
	dev := filepath.Join(dir, "state", "devices.json")
	t.Setenv("PB_P2P_DEVICES_FILE", dev)

	c, err := New(Options{Registry: "http://127.0.0.1:1", Quiet: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "state", "node.key")); err != nil {
		t.Fatalf("node.key 应随 env 设备表同目录创建: %v", err)
	}
	if got := c.opt.DevicesPath; got != dev {
		t.Fatalf("设备表路径应为 env 值, got %s", got)
	}
}

// TestNewExplicitKeyWins 显式 key 优先级不因联动缺省而变化。
func TestNewExplicitKeyWins(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "explicit", "node.key")
	dev := filepath.Join(dir, "state", "devices.json")
	t.Setenv("PB_P2P_DEVICES_FILE", dev)

	if _, err := New(Options{Registry: "http://127.0.0.1:1", NodeKeyPath: key, Quiet: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(key); err != nil {
		t.Fatalf("显式 key 应原位创建: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "state", "node.key")); !os.IsNotExist(err) {
		t.Fatalf("显式 key 时不应在设备表目录铸造身份: %v", err)
	}
}

// TestNewDaemonNodeKeyFollowsDevicesStore 守护（长驻同步核心场景）同式联动。
func TestNewDaemonNodeKeyFollowsDevicesStore(t *testing.T) {
	dir := t.TempDir()
	dev := filepath.Join(dir, "state", "devices.json")
	t.Setenv("PB_P2P_DEVICES_FILE", dev)

	d, err := NewDaemon(Options{Registry: "http://127.0.0.1:1", Quiet: true}, DaemonOptions{Heartbeat: time.Second, LeaseTTL: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if got := d.DevicesPath(); got != dev {
		t.Fatalf("守护设备表路径应为 env 值, got %s", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "state", "node.key")); err != nil {
		t.Fatalf("守护 node.key 应随 env 设备表同目录创建: %v", err)
	}
}

// TestCheckIdentityPersistence doctor identity 自检：持久同步状态存在而
// 生效 key 位于 cache 缺省位 → warn（点名失联根因与修法）；key 同址/状态
// 为空 → ok。
func TestCheckIdentityPersistence(t *testing.T) {
	dir := t.TempDir()
	dev := filepath.Join(dir, "devices.json")
	st, err := OpenDeviceStore(dev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Trust(testNodeID("peer167"), "NAS", bytes.Repeat([]byte{3}, 32)); err != nil {
		t.Fatal(err)
	}

	// key 在 cache 缺省位 + 有可信设备 → warn，文案带修法
	c := checkIdentityPersistence(DefaultNodeKeyPath(), dev)
	if c.Status != CheckWarn || !strings.Contains(c.Detail, "身份") || !strings.Contains(c.Detail, "PB_P2P_DEVICES_FILE") {
		t.Fatalf("cache 密钥位+持久状态应 warn 并点名修法, got %+v", c)
	}
	// key 与设备表同址（联动缺省后形态）→ ok
	if c := checkIdentityPersistence(filepath.Join(dir, "node.key"), dev); c.Status != CheckOK {
		t.Fatalf("同址 key 应 ok, got %+v", c)
	}
	// cache 位但无任何持久状态（纯直传）→ ok
	empty := filepath.Join(t.TempDir(), "devices.json")
	if c := checkIdentityPersistence(DefaultNodeKeyPath(), empty); c.Status != CheckOK {
		t.Fatalf("cache 密钥位+空状态应 ok, got %+v", c)
	}
	// cache 位 + 仅同步计划（无可信设备）→ warn
	plans := filepath.Join(t.TempDir(), "devices.json")
	pst, err := OpenSyncPlanStore(plans)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pst.Add(SyncPlan{FolderID: strings.Repeat("ab", 16), PeerNodeID: testNodeID("peer167b"), Root: dir, Interval: "30s"}); err != nil {
		t.Fatal(err)
	}
	if c := checkIdentityPersistence(DefaultNodeKeyPath(), plans); c.Status != CheckWarn {
		t.Fatalf("cache 密钥位+同步计划应 warn, got %+v", c)
	}
}

// TestWrapSyncIdentityHint 等待类失败点名身份轮换；其余错误不污染。
func TestWrapSyncIdentityHint(t *testing.T) {
	if wrapSyncIdentityHint(nil) != nil {
		t.Fatal("nil 应原样")
	}
	plain := errors.New("信道拒绝: bad hello")
	if got := wrapSyncIdentityHint(plain); got != plain {
		t.Fatalf("非超时错误不应污染: %v", got)
	}
	timeout := fmt.Errorf("信道配对等待: read tcp 1.2.3.4->5.6.7.8: i/o timeout")
	got := wrapSyncIdentityHint(timeout)
	if !errors.Is(got, timeout) || !strings.Contains(got.Error(), "身份已轮换") {
		t.Fatalf("超时错误应包身份提示且保留原错误: %v", got)
	}
}

// TestSyncWithPeerIdentityRotationReadableMiss #167 端到端：对端身份轮换后
// （node.key 重铸、设备表仍在），解析方应得到点名「身份已轮换」的可读错误，
// 而非只有「核对口令」式泛化指引。同步角色由 node_id 大小决定（小者公告、
// 大者解析），故重铸轮换侧 key 直到它成为全局最大——保证被测路径是解析侧
// （公告侧 miss 会干等 channelJoinWait=10min，不可入测试）。
func TestSyncWithPeerIdentityRotationReadableMiss(t *testing.T) {
	f := newFixture(t, true)
	dir := t.TempDir()
	ca := newTrustedSyncTestClient(t, f, filepath.Join(dir, "a"))
	cb := newTrustedSyncTestClient(t, f, filepath.Join(dir, "b"))

	linkKey := bytes.Repeat([]byte{9}, 32)
	trustSyncTestPeer(t, ca.opt.DevicesPath, cb.id.id, "设备B", linkKey)
	trustSyncTestPeer(t, cb.opt.DevicesPath, ca.id.id, "设备A", linkKey)

	// A 身份轮换：新 key、同一设备表（真实容器重启形态——devices 在 PVC、
	// key 在易失层）。ca2 不发起同步 ⇒ 任何解析它的码必然 miss。
	newRotated := func() *Client {
		t.Helper()
		opt2 := testOpts(f, "a2")
		opt2.NodeKeyPath = filepath.Join(dir, "a2", "node.key")
		opt2.DevicesPath = ca.opt.DevicesPath // 同一持久设备表
		opt2.DisablePunch = true
		opt2.DisableUpgrade = true
		opt2.BeaconDisabled = true
		c, err := New(opt2)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	var ca2 *Client
	for i := 0; i < 64; i++ {
		ca2 = newRotated()
		// node_id 大者走解析侧；须同时大于新旧两侧身份才必然不公告。
		if ca2.id.id > ca.id.id && ca2.id.id > cb.id.id {
			break
		}
		_ = os.Remove(filepath.Join(dir, "a2", "node.key"))
		ca2 = nil
	}
	if ca2 == nil {
		t.Skip("64 次重铸未取得全局最大 node_id（概率 ~2^-64），视为环境异常")
	}

	idx, err := OpenFolderIndex(ca2.opt.DevicesPath, testSyncFolderID)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "root-a2")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}

	// ca2（解析侧）解析 cb：设备表 trusted ✓，但 cb 从不公告该码 ⇒ miss。
	_, err = ca2.SyncWithPeer(cb.id.id, testSyncFolderID, idx, root)
	if err == nil || !strings.Contains(err.Error(), "身份已轮换") {
		t.Fatalf("解析 miss 应点名身份轮换, got %v", err)
	}
}
