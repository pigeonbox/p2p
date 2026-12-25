package client

// 排障自检(doctor):密钥/注册中心/反射器/中继逐项只读探测。
//
// 与真实传输路径共用地址推导(expandFirst/registryBases/hostOf/relayAddr 同式)
// ——自检结论必须等价于「此刻发起一次传输会用到什么」,口径漂移的自检比没有
// 更害人。只读:不创建密钥、不注册节点、不发公告(密钥目录可写性用临时探针
// 文件验证,随即删除)。

import (
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pigeonbox/p2p/internal/reflect"
)

// 自检结论级别。
const (
	CheckOK   = "ok"   // 正常
	CheckWarn = "warn" // 降级:功能可用但有损失
	CheckFail = "fail" // 阻断:直传无法进行
)

// Check 排障自检单项结果(doctor 的输出单元)。
type Check struct {
	Name   string `json:"name"`         // key|identity|devices|audit|sync|registry|reflector|relay|crossnet
	Status string `json:"status"`       // ok|warn|fail
	Detail string `json:"detail"`       // 人类可读结论(含排障指引)
	MS     int64  `json:"ms,omitempty"` // 网络探测耗时(ms)
}

// Diagnose 逐项探测直传环境。timeout 为单项网络超时(<=0 取 3s)。
// 返回顺序固定:key → registry → reflector → relay →(直连与中继双失效时)
// crossnet。任一 fail 即直传不可用(doctor 以退出码 1 上报);warn 降级可用。
func Diagnose(opt Options, timeout time.Duration) []Check {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	// #167：与 client.New 同式推导生效 key/设备表路径（设备表显式时 key
	// 随其同目录），保证「自检结论=此刻真实会用的路径」。
	opt.NodeKeyPath = ResolveNodeKeyPath(opt.NodeKeyPath, opt.DevicesPath)
	// CLI 旗标的逗号形态与 New 同式拆入 Registries(doctor 不走 New——
	// 不创建密钥/不注册,但 --registries 的探测口径必须与传输一致)。
	for _, r := range strings.Split(opt.RegistriesJoined, ",") {
		if r = strings.TrimSpace(r); r != "" {
			opt.Registries = append(opt.Registries, r)
		}
	}
	checks := []Check{checkKey(opt.NodeKeyPath)}
	devPath := opt.DevicesPath
	if strings.TrimSpace(devPath) == "" {
		devPath = ResolveDeviceStorePath(opt.NodeKeyPath)
	}
	checks = append(checks,
		checkIdentityPersistence(opt.NodeKeyPath, devPath),
		checkDevices(devPath),
		checkAudit(devPath),
		checkSyncIndexes(devPath),
	)

	// 注册中心:全部基址逐一探测。全通 ok;部分通 warn(failover 仍可用);
	// 全断 fail(公告/解析/信道全断,传输必败)。relay_pool 取主基址——与生产
	// discoverHealth(expandFirst(主 registry))同源。
	bases := registryBases(opt)
	var relayPool []string
	switch len(bases) {
	case 0:
		checks = append(checks, Check{
			Name: "registry", Status: CheckFail,
			Detail: fmt.Sprintf("注册中心地址无法解析(为空或域名 DNS 不通): %q", opt.Registry),
		})
	default:
		var ok, degraded int
		var lines []string
		for i, b := range bases {
			start := time.Now()
			h, err := fetchHealth(b, timeout)
			ms := time.Since(start).Milliseconds()
			if err != nil {
				lines = append(lines, fmt.Sprintf("%s ✗ %v", b, err))
				continue
			}
			ok++
			if i == 0 {
				relayPool = h.RelayPool
			}
			// 服务器自报非 ok 状态(如 degraded)降级为 warn。
			if h.Status != "" && h.Status != "ok" {
				degraded++
			}
			lines = append(lines, fmt.Sprintf("%s ✓ status=%s version=%s relay_port=%d (%dms)",
				b, h.Status, h.Version, h.RelayPort, ms))
		}
		c := Check{Name: "registry", Status: CheckOK, Detail: strings.Join(lines, "; ")}
		switch {
		case ok == 0:
			c.Status = CheckFail
		case ok < len(bases) || degraded > 0:
			c.Status = CheckWarn
		}
		checks = append(checks, c)
	}

	// 反射器:生产 reflectOwn 的地址推导(展开后 host:port)。失败=拿不到
	// 公网候选,跨网直连退化为 LAN/中继 —— warn(传输仍有兜底)。
	refBase := opt.Registry
	if len(bases) > 0 {
		refBase = bases[0]
	}
	reflector := checkReflector(refBase, timeout)
	checks = append(checks, reflector)

	relay := checkRelay(opt, relayPool, timeout)
	checks = append(checks, relay)

	// 合成判定:直连前提与兜底同时失效 ⇒ 跨网传输必然失败(同网段仍可走
	// LAN 直连,不判死)。单项都只是 warn,组合起来才是阻断——单看各项
	// 容易漏掉「两头都断」的必败态。
	if reflector.Status != CheckOK && relay.Status != CheckOK {
		checks = append(checks, Check{
			Name: "crossnet", Status: CheckFail,
			Detail: "反射器与中继均不可达——跨网传输将失败(同网段仍可走 LAN 直连)",
		})
	}
	return checks
}

// checkDevices 设备表自检：损坏/高版本 fail-closed；不存在视为尚未初始化（ok）。
func checkDevices(devPath string) Check {
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	st, err := OpenDeviceStore(devPath)
	if err != nil {
		return Check{Name: "devices", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("设备表不可用（%s）: %v", devPath, err)}
	}
	var trusted, revoked int
	for _, rec := range st.Snapshot() {
		switch rec.State {
		case DeviceStateTrusted:
			trusted++
		case DeviceStateRevoked:
			revoked++
		}
	}
	detail := fmt.Sprintf("设备表可用（%s）: trusted=%d revoked=%d", devPath, trusted, revoked)
	if trusted == 0 && revoked == 0 {
		detail = fmt.Sprintf("设备表尚未登记设备（%s）", devPath)
	}
	return Check{Name: "devices", Status: CheckOK, MS: ms(), Detail: detail}
}

// checkAudit 审计哈希链自检：缺失/空（无事件）ok；篡改/删行/断链/损坏 fail。
func checkAudit(devPath string) Check {
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	auditPath := DefaultAuditLogPath(devPath)
	vr, err := VerifyAuditFile(auditPath)
	if err != nil {
		return Check{Name: "audit", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("审计日志校验失败（%s）: %v", auditPath, err)}
	}
	if !vr.OK {
		if vr.Status == AuditStatusTornTail {
			// 尾部撕裂（#170）：未提交残段，AppendAudit 续链前自动移存截断——可自愈，降级 warn。
			return Check{Name: "audit", Status: CheckWarn, MS: ms(),
				Detail: fmt.Sprintf("审计日志尾部撕裂（%s）: %s（断点 %s）；下次审计写入将自动修复", auditPath, vr.Reason, vr.FirstBrokenID)}
		}
		return Check{Name: "audit", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("审计哈希链破损（%s）: %s（断点 %s）", auditPath, vr.Reason, vr.FirstBrokenID)}
	}
	if vr.Checked == 0 && vr.Legacy == 0 {
		return Check{Name: "audit", Status: CheckOK, MS: ms(),
			Detail: fmt.Sprintf("审计日志尚未产生事件（%s）", auditPath)}
	}
	return Check{Name: "audit", Status: CheckOK, MS: ms(),
		Detail: fmt.Sprintf("审计哈希链完整（%s）: checked=%d legacy=%d", auditPath, vr.Checked, vr.Legacy)}
}

// checkSyncIndexes 同步计划/索引自检：计划或索引损坏 fail-closed；缺失/空 ok。
func checkSyncIndexes(devPath string) Check {
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	pst, err := OpenSyncPlanStore(devPath)
	if err != nil {
		return Check{Name: "sync", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("同步计划不可用（%s）: %v", SyncPlanPath(devPath), err)}
	}
	plans := pst.List()
	if len(plans) == 0 {
		return Check{Name: "sync", Status: CheckOK, MS: ms(), Detail: "未配置同步计划"}
	}
	totalEntries, conflicts := 0, 0
	for _, p := range plans {
		idx, ierr := OpenFolderIndex(devPath, p.FolderID)
		if ierr != nil {
			return Check{Name: "sync", Status: CheckFail, MS: ms(),
				Detail: fmt.Sprintf("同步计划 %s 索引不可用: %v", p.FolderID[:8], ierr)}
		}
		entries := idx.Snapshot()
		totalEntries += len(entries)
		for _, e := range entries {
			if strings.Contains(e.Name, ".sync-conflict-") {
				conflicts++
			}
		}
	}
	return Check{Name: "sync", Status: CheckOK, MS: ms(),
		Detail: fmt.Sprintf("同步计划 %d 个 · 索引条目 %d · 冲突副本 %d", len(plans), totalEntries, conflicts)}
}

// checkKey 节点密钥三态:存在且格式正确(ok)/缺失但目录可写(ok,首用自建)/
// 损坏(warn,自动重生成=节点身份变更)。目录不可创建/不可写 → fail。
func checkKey(path string) Check {
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	b, err := os.ReadFile(path)
	switch {
	case err == nil:
		seed, derr := hex.DecodeString(strings.TrimSpace(string(b)))
		if derr != nil || len(seed) != ed25519.SeedSize {
			return Check{Name: "key", Status: CheckWarn, MS: ms(),
				Detail: fmt.Sprintf("密钥 %s 已损坏(首次使用将自动重生成,节点身份会变更)", path)}
		}
		return Check{Name: "key", Status: CheckOK, MS: ms(),
			Detail: fmt.Sprintf("密钥 %s 就绪(ed25519 seed %d 字节)", path, len(seed))}
	case !os.IsNotExist(err):
		return Check{Name: "key", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("密钥 %s 不可读: %v", path, err)}
	}
	// 缺失:目录可写性探针——与生产 loadOrCreateNodeKey 同路径 MkdirAll,
	// 探针文件随即删除(不创建密钥本身)。
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Check{Name: "key", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("密钥目录 %s 不可创建: %v", dir, err)}
	}
	tmp, terr := os.CreateTemp(dir, ".doctor-key-*")
	if terr != nil {
		return Check{Name: "key", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("密钥目录 %s 不可写: %v", dir, terr)}
	}
	_ = os.Remove(tmp.Name())
	return Check{Name: "key", Status: CheckOK, MS: ms(),
		Detail: fmt.Sprintf("密钥 %s 尚未生成(首次使用自动创建),目录可写", path)}
}

// checkIdentityPersistence #167 身份生命周期自检：已存在会因身份轮换而失联的
// 持久状态（可信设备/同步计划）而生效 node.key 仍位于易失的 cache 缺省位
// → warn——容器/临时 HOME 重启即换身份，rendezvous code（身份绑定）分叉，
// 持续同步静默失联。key 已显式指定或随设备表同目录（ResolveNodeKeyPath
// 的联动缺省）→ 身份持久，ok。
func checkIdentityPersistence(keyPath, devPath string) Check {
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	if keyPath != DefaultNodeKeyPath() {
		return Check{Name: "identity", Status: CheckOK, MS: ms(),
			Detail: fmt.Sprintf("节点密钥 %s 显式指定或与设备表同址（身份持久）", keyPath)}
	}
	trusted := 0
	if st, err := OpenDeviceStore(devPath); err == nil {
		for _, rec := range st.Snapshot() {
			if rec.State == DeviceStateTrusted {
				trusted++
			}
		}
	}
	plans := 0
	if pst, err := OpenSyncPlanStore(devPath); err == nil {
		plans = len(pst.List())
	}
	if trusted == 0 && plans == 0 {
		return Check{Name: "identity", Status: CheckOK, MS: ms(),
			Detail: fmt.Sprintf("节点密钥 %s 位于 cache 缺省位（直传场景可接受；尚未配置持续同步）", keyPath)}
	}
	return Check{Name: "identity", Status: CheckWarn, MS: ms(),
		Detail: fmt.Sprintf(
			"节点密钥 %s 位于易失的 cache 缺省位，但已有持久同步状态（可信设备 %d、同步计划 %d）——容器/临时 HOME 下重启即身份轮换，rendezvous 分叉致持续同步静默失联。改用 --devices（或 env PB_P2P_DEVICES_FILE）指向持久目录（node.key 将随其同目录），全部命令统一同一 --key/--devices，身份轮换过的两端需重新配对",
			keyPath, trusted, plans)}
}

// checkReflector 单发反射查询——地址推导与生产 reflectOwn 一致(展开后
// host:port);单发不重试:自检要快,且反射器按源 IP 限流,不该烧重试额度。
func checkReflector(base string, timeout time.Duration) Check {
	addr := hostOf(base)
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	sock, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		return Check{Name: "reflector", Status: CheckFail, MS: ms(),
			Detail: fmt.Sprintf("UDP 套接字不可用: %v", err)}
	}
	defer func() { _ = sock.Close() }()
	pub, err := reflect.Query(sock, addr, timeout)
	if err != nil {
		return Check{Name: "reflector", Status: CheckWarn, MS: ms(),
			Detail: fmt.Sprintf("反射器 %s 不可达: %v ——无公网候选,跨网直连退化为 LAN/中继(查 reflector.enabled 与 UDP 出站)", addr, err)}
	}
	return Check{Name: "reflector", Status: CheckOK, MS: ms(),
		Detail: fmt.Sprintf("反射器 %s 可达,公网映射 %s", addr, pub)}
}

// checkRelay TCP 连通性探测。地址推导与 relayAddrs 同源:显式 --relay
// 优先;否则 /health 的 relay_pool（必须非空）。池语义:任一可连通即 OK
// （与传输路径 relayReachable 同判据）。
func checkRelay(opt Options, relayPool []string, timeout time.Duration) Check {
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	var addrs []string
	switch {
	case opt.RelayAddr != "":
		addrs = []string{opt.RelayAddr}
	case len(relayPool) > 0:
		addrs = relayPool
	default:
		return Check{Name: "relay", Status: CheckWarn, MS: ms(),
			Detail: "未配置 --relay 且注册中心 /health 未下发 relay_pool——无法发现中继"}
	}
	per := timeout / time.Duration(len(addrs))
	if per < 200*time.Millisecond {
		per = 200 * time.Millisecond
	}
	var lastErr error
	for _, addr := range addrs {
		conn, err := dialProxyTimeout("tcp", addr, per)
		if err == nil {
			_ = conn.Close()
			detail := fmt.Sprintf("中继 %s 可连通", addr)
			if len(addrs) > 1 {
				detail = fmt.Sprintf("中继池 %d 个,%s 可连通(顺延命中)", len(addrs), addr)
			}
			return Check{Name: "relay", Status: CheckOK, MS: ms(), Detail: detail}
		}
		lastErr = err
	}
	return Check{Name: "relay", Status: CheckWarn, MS: ms(),
		Detail: fmt.Sprintf("中继 %v 全部不可达: %v ——打洞失败时无兜底(查 relay.enabled/防火墙)", addrs, lastErr)}
}
