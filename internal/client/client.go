package client

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/httpjson"
	"github.com/pigeonbox/p2p/internal/directpolicy"
	"github.com/pigeonbox/p2p/internal/registry"
	"github.com/pigeonbox/p2p/internal/wire"
)

// Options 客户端参数。
type Options struct {
	Registry string // p2pd 基址,如 http://127.0.0.1:12346;裸域名触发 DNS 发现
	// Registries 额外注册中心(多源 failover;PB_P2P_REGISTRIES 亦并入)。
	// 按 rendezvous hashing 对每个口令确定性排序,两端同表自然汇聚同一节点。
	Registries []string
	// RegistriesJoined CLI 旗标形态(逗号分隔),New 时拆入 Registries。
	RegistriesJoined string
	// NodeKeyPath 节点身份密钥（缺省 ~/.fcb-p2p/node.key；显式最高优先，
	// 空时若 DevicesPath/env PB_P2P_DEVICES_FILE 显式则随其同目录——#167
	// 身份随状态走，避免持续同步因容器重启身份轮换而静默失联）
	NodeKeyPath string
	// RelayAddr 中继地址（缺省 registry host + :12347）
	RelayAddr string
	// DisablePunch 禁用打洞：跳过首轮快打洞/兜底监听/后台升级，直接走中继
	// （CLI --no-punch；与 NoRelay / RelayFallbackEnabled=false 冲突报错）。
	DisablePunch bool
	// DisableSyncStreams 禁用同步块并行段流（v0.49 运维开关；CLI --no-sync-streams /
	// env PB_P2P_NO_SYNC_STREAMS）：hello 不宣告 block_streams，块交换恒单流顺序。
	DisableSyncStreams bool
	// DisableUpgrade 仅关闭「落中继后的后台直连升级」；打洞与兜底仍照常
	// （测试用：防升级协程与测试注入竞态；CLI 不暴露）。
	DisableUpgrade bool
	// NoRelay 仅直连:跳过中继兜底,打洞失败即报错(强制直连/诊断用)
	NoRelay bool
	// Direct 直传策略(p2p#51:中继回退的触发条件与延迟)。
	// nil=按环境变量读(directpolicy.Load;缺省逐字等于今日行为);
	// 非 nil=调用方显式指定(仍过钳制:非法值回退缺省)。
	Direct *directpolicy.Policy
	// BeaconDisabled 关闭本地发现（p2p#88 A1；缺省启用——registry 缺席时
	// 同网段配对的兜底）。env: PB_P2P_BEACON_ENABLED=0|false|off 亦可关。
	BeaconDisabled bool
	// BeaconPort 本地发现 UDP 端口（0=缺省 41027）。env: PB_P2P_BEACON_PORT。
	BeaconPort int
	// PunchBudget 打洞预算（默认 4s）
	PunchBudget time.Duration
	// Quiet 关闭过程日志
	Quiet bool
	// ChooseFiles 接收侧逐文件授权回调(nil=全部接受)。CLI 交互提示/
	// --yes 由上层实现后注入;网页/子进程模式传 nil。
	ChooseFiles func(mf manifestMsg) []manifestEntry
	// AcceptText 接收侧文本/剪贴板消息接受门（wire v6；nil=拒绝——缺省不
	// 自动接受文本，也不自动写系统剪贴板）。返回 (是否接受, 拒绝原因)。
	AcceptText func(msg TextMessage) (bool, string)
	// OnPeer PAKE 成功且对端身份核对后回调对端 node_id（早于传输/接受门；
	// CLI 用于输出 peer 事件/人读短 ID，p2pc-web 等不需要时可留 nil）。
	OnPeer func(nodeID string)
	// DevicesPath 持久设备表路径（Layer B P1；空=随 NodeKeyPath 同目录
	// devices.json，env PB_P2P_DEVICES_FILE 优先）。仅用于撤销校验/信任记录。
	DevicesPath string
	// SendExclude 发送侧排除：子串匹配（大小写不敏感，匹配 manifest 相对路径；
	// CLI --exclude）。仅在本地裁剪 manifest，wire 零改动。
	SendExclude []string
	// SendExcludeFiles 发送侧精确排除：相对路径（ToSlash）精确匹配（CLI --exclude-file）。
	SendExcludeFiles []string
	// RecvRename 接收侧同名文件已存在时另存「name (1).ext」而非覆盖（CLI --rename；
	// 缺省 false = 现状覆盖/续传）。不改 wire。
	RecvRename bool
}

// DefaultNodeKeyPath 默认密钥位置（用户缓存目录）。
func DefaultNodeKeyPath() string {
	if base, err := os.UserCacheDir(); err == nil {
		dir := filepath.Join(base, "fcb-p2p")
		// 预建目录:NAS/容器场景 HOME 常指向不存在或不可写的路径
		// (/home/zhangyi 不存在),此处探明可写性,失败回退临时目录。
		if err := os.MkdirAll(dir, 0o700); err == nil {
			return filepath.Join(dir, "node.key")
		}
	}
	// 无 HOME/HOME 不可写:回退系统临时目录(密钥随容器生命周期,可接受)
	return filepath.Join(os.TempDir(), "fcb-p2p-node.key")
}

// Client 直传客户端。
type Client struct {
	opt Options
	id  *nodeIdentity
	log *slog.Logger
	reg *registryAPI

	relayMu    sync.Mutex
	relayCache []string // 中继池发现结果(一次发现,整场复用;p2p#89 单元素=旧行为)

	// LAN 配对门失败计数（p2p#88：单 IP 会话内 PAKE 门失败上限，防在线枚举占位）
	lanFailMu sync.Mutex
	lanFail   map[string]int

	// P1：本会话经身份核对的对端 node_id 与 PAKE 派生的长期链路密钥。
	peerMu      sync.Mutex
	lastPeerID  string
	lastLinkKey [32]byte
}

// New 构造客户端（加载/生成节点身份密钥）。
func New(opt Options) (*Client, error) {
	if opt.Registry == "" {
		return nil, fmt.Errorf("registry 地址必填")
	}
	// R1.4：PB_P2P_PROXY 语法非法时启动即拒（不静默回落直连）。
	if _, err := proxyFromEnv(); err != nil {
		return nil, err
	}
	// #167：key 与设备表的缺省联动——显式 key 优先；key 未给而设备表显式
	// （flag 或 env PB_P2P_DEVICES_FILE）时 key 随设备表同目录（身份随状态
	// 走，容器只持久化 devices 目录不再身份轮换）；都未给 = cache 缺省不变。
	opt.NodeKeyPath = ResolveNodeKeyPath(opt.NodeKeyPath, opt.DevicesPath)
	if opt.DevicesPath == "" {
		opt.DevicesPath = ResolveDeviceStorePath(opt.NodeKeyPath)
	}
	// 打洞预算:调用方显式给了就用调用方的(测试/诊断),否则用策略值
	// (缺省 4s,与 2026-11-15 前的硬编码一致)。
	punchExplicit := opt.PunchBudget > 0
	for _, r := range strings.Split(opt.RegistriesJoined, ",") {
		if r = strings.TrimSpace(r); r != "" {
			opt.Registries = append(opt.Registries, r)
		}
	}
	id, err := newNodeIdentity(opt.NodeKeyPath)
	if err != nil {
		return nil, err
	}
	log := slog.Default()
	if opt.Quiet {
		log = slog.New(discardHandler{})
	}
	// 直传策略(p2p#51):显式指定优先,否则读环境变量;取值非法则钳回缺省
	// (缺省逐字等于今日行为⇒ 不配置时行为完全一致)。
	var policyWarn []string
	if opt.Direct == nil {
		d, warns := directpolicy.Load()
		opt.Direct = &d
		policyWarn = warns
	} else {
		d, warns := directpolicy.Normalize(*opt.Direct)
		opt.Direct = &d
		policyWarn = warns
	}
	if !punchExplicit {
		opt.PunchBudget = opt.Direct.PunchBudget
	}
	if opt.PunchBudget <= 0 {
		opt.PunchBudget = 4 * time.Second
	}
	for _, w := range policyWarn {
		log.Warn("直传策略取值非法,已回退缺省", "warn", w)
	}
	// 本地发现开关（p2p#88）：缺省启用；env PB_P2P_BEACON_ENABLED=0|false|off
	// 关闭（与 Options 显式禁用取或——显式/环境任一说关即关；无 CLI 旗标）。
	if v, ok := os.LookupEnv("PB_P2P_BEACON_ENABLED"); ok &&
		(v == "0" || v == "false" || v == "off") {
		opt.BeaconDisabled = true
	}
	return &Client{opt: opt, id: id, log: log, reg: newRegistryAPI(opt.Registry)}, nil
}

// codeAlphabet Crockford base32（去 I/L/O/U 歧义）。
const codeAlphabet = "0123456789ABCDEFGHJKMNPQRSTWXYZ"

// GenerateCode 生成 12 位强口令（3×4 分组,≈60bit 熵——远超联邦公告门槛）。
func GenerateCode() (string, error) {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	var sb strings.Builder
	for i, b := range raw {
		if i > 0 && i%4 == 0 {
			sb.WriteByte('-')
		}
		sb.WriteByte(codeAlphabet[int(b)%len(codeAlphabet)])
	}
	return sb.String(), nil
}

// relayAddrs 中继地址（p2p#89）：显式 RelayAddr ⇒ 单元素；否则读注册中心
// /health 的 relay_pool（必须非空）。结果按 Client 缓存，不再回退历史端口。
func (c *Client) relayAddrs() ([]string, error) {
	if c.opt.RelayAddr != "" {
		return []string{c.opt.RelayAddr}, nil
	}
	c.relayMu.Lock()
	defer c.relayMu.Unlock()
	if len(c.relayCache) > 0 {
		return c.relayCache, nil
	}
	h, err := c.discoverHealth()
	if err != nil {
		return nil, fmt.Errorf("中继地址发现: /health: %w", err)
	}
	if len(h.RelayPool) == 0 {
		return nil, fmt.Errorf("中继地址发现: /health 缺少 relay_pool")
	}
	addrs := append([]string(nil), h.RelayPool...)
	c.relayCache = addrs
	// 排障:「连不上中继」先看这里——拨哪个、池里几个、从哪发现的。
	c.debug("中继地址发现", "addr", addrs[0], "pool", addrs,
		"source", "registry /health relay_pool", "registry", c.opt.Registry)
	return addrs, nil
}

// relayReachable 逐个探测中继(p2p#89 池语义:任一可连通即有兜底)。
// 预算按池均分:单元素时 perAddr == 整体预算(与旧单地址探测逐字一致);
// 池 N 个时总耗时 ≤ 预算(每项下限 200ms,防均分到 0 变成瞬间误判)。
func relayReachable(addrs []string, budget time.Duration) bool {
	if len(addrs) == 0 {
		return false
	}
	per := budget / time.Duration(len(addrs))
	if per < 200*time.Millisecond {
		per = 200 * time.Millisecond
	}
	for _, addr := range addrs {
		if conn, err := dialProxyTimeout("tcp", addr, per); err == nil {
			_ = conn.Close()
			return true
		}
	}
	return false
}

// healthResp 注册中心 /health 自报(端口拓扑由服务器自报,客户端不硬编码)。
type healthResp struct {
	Status    string   `json:"status"`
	Version   string   `json:"version"`
	RelayPort int      `json:"relay_port"`
	RelayPool []string `json:"relay_pool"` // 中继池(p2p#89);/health 必发，客户端不再回退单端口
}

// fetchHealth GET {base}/health,带超时;非 200/解码失败报错。
// discoverHealth 与排障自检(doctor)共用:自检探的必须是真实传输用的
// 同一个端点,两套探法漂移会让自检结论与实际传输路径对不上。
func fetchHealth(base string, timeout time.Duration) (healthResp, error) {
	var h healthResp
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/health", nil)
	if err != nil {
		return h, err
	}
	hc := http.DefaultClient
	if pc := httpClientForProxy(); pc != nil {
		hc = pc
	}
	resp, err := hc.Do(req)
	if err != nil {
		return h, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return h, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	// 收编 oekit/pkg/httpjson.DecodeJSON（v0.89.0 #832）：有界读体（1MiB）+
	// 排空剩余 body 复用连接；异常大响应显式 ErrBodyTooLarge。
	if err := httpjson.DecodeJSON(resp, &h, 1<<20); err != nil {
		return h, fmt.Errorf("health 响应解析: %w", err)
	}
	return h, nil
}

// discoverHealth GET {registry}/health(读 relay_port/relay_pool 等自报);
// 失败返回零值(调用方回退默认)。裸域名先经 expandFirst 补 scheme/端口——
// 直接拼 /health 无协议头必然失败,自发现形同虚设(恒回退 12347,非默认
// 端口部署直连不到中继)。
func (c *Client) discoverHealth() (healthResp, error) {
	return fetchHealth(expandFirst(c.opt.Registry), 2*time.Second)
}

// setupNode 注册节点租约；返回 best-effort 注销函数。
func (c *Client) setupNode(reg *registryAPI) func() {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "device"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := reg.register(ctx, c.id, hostname, time.Hour); err != nil {
		c.log.Warn("节点注册失败(继续尝试)", "err", err)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reg.deregister(ctx, c.id)
	}
}

// resolveRetry 解析带重试:500ms 基准间隔(±20% 抖动,多接收方并发等公告
// 时不至于齐步冲击注册中心),超过 wait 后以最后一次错误返回。
//
// 收编 oekit/concurrency/retry.DoValue(2026-11-02):
//   - 「±20% 抖动」原是 jitterDur(500ms,0.2) 的居中均匀分布 [400ms,600ms);
//     retry 的 JitterRatio 是单边向上 [d,d*(1+ratio)) ⇒ 取 Delay=400ms+JitterRatio=0.5
//     恰好同为 [400ms,600ms) 均匀分布,防雷群语义逐位等价;
//   - 「超过 wait 以最后一次错误返回」的墙钟 deadline 用 Retryable 门控表达:
//     过期即不可重试 ⇒ DoValue 立即返回最后一次错误,再包 "解析: %w"(与原
//     实现逐字一致;原实现的 deadline 检查同样在 attempt 之后,连 per-attempt
//     5s 超时溢出 deadline 的边界行为也一致);
//   - Attempts 是安全兜底(理论上界 wait/最小退避+2),实际总是 deadline 门控先截停。
//   - 行为差异:无。jitterDur 随之删除。
//
// 429 的 Retry-After 建议参与退避(httpjson sink → retry.DelayHint 单源,
// 2026-12-05):传输层(httpjson.RetryAfterTransport)把建议写进 sink,仅当
// **本轮**失败确为 429 才采信(门控),建议覆盖计算退避、受 MaxDelay 封顶、
// 不叠抖动——服务端限流窗口的直接指令,客户端抖动会打乱窗口调度
// (concurrency v0.43 DelayHint 三段契约)。复用同一 sink 跨尝试 ⇒ 每轮
// 物理调用前 ClearRetryAfter,防上一轮旧窗口被当成本轮证据(httpx #496 纪律)。
func (c *Client) resolveRetry(reg *registryAPI, code string, wait time.Duration) (string, error) {
	deadline := time.Now().Add(wait)
	sinkCtx := httpjson.WithRetryAfterSink(context.Background())
	id, err := retry.DoValue(sinkCtx, retry.Config{
		Attempts:    int(wait/(400*time.Millisecond)) + 2,
		Delay:       400 * time.Millisecond,
		MaxDelay:    2 * time.Second, // 服务端建议封顶(正常路径 400~600ms 远低于此)
		JitterRatio: 0.5,             // =500ms±20% 均匀抖动(防雷群)
		DelayHint: func(err error) (time.Duration, bool) {
			var se *httpjson.StatusError
			if errors.As(err, &se) && se.Code == http.StatusTooManyRequests {
				if hint := httpjson.RetryAfterFrom(sinkCtx); hint > 0 {
					c.debug("429 限流,按服务端建议退避", "hint", hint.String())
					return hint, true
				}
			}
			return 0, false
		},
		Retryable: func(error) bool { return !time.Now().After(deadline) },
	}, func(attempt int) (string, error) {
		httpjson.ClearRetryAfter(sinkCtx) // 本轮的限流建议只属于本轮
		actx, cancel := context.WithTimeout(sinkCtx, 5*time.Second)
		defer cancel()
		id, err := reg.resolve(actx, code)
		if err != nil {
			// 排障:解析"卡住"时区分「一直404 等对方公告」与「网络不通」。
			c.debug("解析未命中,窗口内重试", "base", reg.base, "attempt", attempt, "err", err)
		}
		return id, err
	})
	if err != nil {
		return "", fmt.Errorf("解析: %w", err)
	}
	return id, nil
}

// progress 每 1MB 打一条进度日志。
//
// ⚠️ 回调会被**多条流的 goroutine 并发调用**（transfer.go 每个 stream 各一条），
// 此前 last 是裸 int64 闭包变量 ⇒ data race（-race 可复现；读数撕裂会让日志
// 抖成「每 100KB 一条」或长时间不打印）。改为原子量：仅用于限频，无需严格序。
func (c *Client) progress() func(got, total int64) {
	var last atomic.Int64
	return func(got, total int64) {
		if got-last.Load() >= 1<<20 || got == total {
			last.Store(got)
			c.log.Info("传输进度", "got", got, "total", total)
		}
	}
}

// ---- v4 会话编排:双栈候选+端口映射+先通后优 ----

// xswap 传输源原子槽:先通后优的文件边界换源点。
type xswap struct {
	mu      sync.Mutex
	cur     *xport
	all     []*xport // 建立过的全部承载,收尾统一 finish
	armed   bool     // 发送侧:直连就绪,下一边界换源
	swapped bool
	// closed/role:收尾后到达的 upgrade 通道必须**就地回收**
	// （2026-11-06）。finish 取 all 快照后就放手了，而升级协程可能在此之后
	// 才 store 成功（监听窗口 25s > 传输耗时）⇒ 该 xport 永远不在任何人的
	// 收尾清单里 ⇒ QUIC 连接 + 套接字泄漏（每次传输一条）。role 记住收尾角色，
	// 让后到的通道按同一侧语义 finish。
	closed bool
	role   bool
}

// arm 标记直连就绪(发送侧;由升级协程调用)。
func (x *xswap) arm() {
	x.mu.Lock()
	x.armed = true
	x.mu.Unlock()
}

// boundary 发送侧文件边界:已 arm 且未换过 → 写 MsgSwap 并换源,返回 true。
func (x *xswap) boundary() (swap bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.armed && !x.swapped {
		x.swapped = true
		return true
	}
	return false
}

func (x *xswap) store(v *xport) {
	x.mu.Lock()
	if x.closed {
		role := x.role
		x.mu.Unlock()
		// 收尾已发生 ⇒ 没人会再来回收它，就地 finish（否则泄漏，见 closed 注释）。
		v.finish(role)
		return
	}
	x.cur = v
	x.all = append(x.all, v)
	x.mu.Unlock()
}

func (x *xswap) get() *xport {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.cur
}

func (x *xswap) finish(isSender bool) {
	x.mu.Lock()
	all := x.all
	x.all = nil // 已回收，防重复 finish
	x.closed = true
	x.role = isSender
	x.mu.Unlock()
	for _, v := range all {
		v.finish(isSender)
	}
}

// punchSockets 建 v4/v6 各一套接字(显式分族——双栈通配下 QUIC 地址族混用
// 会静默丢包),并对 v4 申请端口映射(家用路由场景把对称 NAT 变直连)。
func (c *Client) punchSockets() (sock4, sock6 *net.UDPConn, mapped string, release func()) {
	release = func() {}
	sock4, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		return nil, nil, "", release
	}
	if sock6, err = net.ListenUDP("udp6", &net.UDPAddr{}); err != nil {
		sock6 = nil // 无 v6 环境:纯 v4
	}
	if ext, rel, ok := mapUDPPort(sock4); ok {
		if usableExt(ext) {
			mapped = ext.String()
			c.log.Info("端口映射成功", "external", mapped)
			release = rel
		} else {
			rel() // 空映射(如 0.0.0.0:0)归还租约,按无映射走打洞/中继
			c.log.Info("端口映射外部地址不可用,忽略", "external", ext.String())
		}
	}
	return sock4, sock6, mapped, release
}

// buildCandidates 双栈候选:反射公网映射+LAN 候选(v4/v6 各自)+端口映射地址。
func (c *Client) buildCandidates(sock4, sock6 *net.UDPConn, mapped string) *candInfo {
	ci := &candInfo{UDPLAN: lanCandidates(sock4), UDPLAN6: lanCandidates(sock6), UDPMapped: mapped, VerdictCap: true, FamCap: true}
	if pub, err := reflectOwn(sock4, c.opt.Registry); err == nil {
		ci.UDPPublic = pub.String()
	} else {
		c.log.Warn("公网映射地址反射失败,直连候选可能缺失(退化为仅 LAN 候选+中继)", "err", err)
	}
	if sock6 != nil {
		if !registryMayHaveIPv6(c.opt.Registry) {
			// registry 确定无 IPv6 端点（IPv4 字面量或 DNS 只有 A）⇒ IPv6 反射
			// 必失败且串行等 3×1.5s（R6 实测准备期大头之一）⇒ 直接跳过。
			c.debug("registry 仅 IPv4，跳过 IPv6 反射（必失败，省准备期）")
		} else if pub6, err6 := reflectOwn(sock6, c.opt.Registry); err6 == nil {
			ci.UDPPublic6 = pub6.String()
		} else {
			c.log.Warn("IPv6 公网映射地址反射失败(退化为仅 LAN 候选+中继)", "err", err6)
		}
	}
	return ci
}

// debugCandidates 排障:候选交换后打双方候选摘要——「为何没直连」的第一
// 现场(本端/对端各有几条 v4/v6 公网与 LAN 候选、有无端口映射)。
// 地址本身不落日志(对端网络拓扑属隐私,计数已够判退化路径)。
func (c *Client) debugCandidates(own, peer *candInfo) {
	c.debug("候选交换完成",
		"own_v4", len(own.UDPLAN), "own_pub4", own.UDPPublic != "", "own_mapped", own.UDPMapped != "",
		"own_v6", len(own.UDPLAN6), "own_pub6", own.UDPPublic6 != "",
		"peer_v4", len(peer.UDPLAN), "peer_pub4", peer.UDPPublic != "",
		"peer_v6", len(peer.UDPLAN6), "peer_pub6", peer.UDPPublic6 != "")
}

// establish 传输承载建立(双角色状态机):
//
//	快打洞(1.5s)双侧独立进行:
//	  双侧成功 → 发送方监听/接收方拨号,直连(常态);
//	  仅发送方成功 → 监听等 8s,超时落中继,后台升级(监听窗口 25s+offer)
//	                等接收方补拨——非对称打洞不再整场失败(真机 215 实测抓出);
//	  仅接收方成功 → 接收方先拨(8s),失败落中继,后台等 offer 补拨;
//	  双侧失败   → 中继先行,后台各打 30s 长洞 → offer/补拨 升级。
//	升级全程不影响已在进行的传输(文件边界 MsgSwap 换源)。
//
// quicOpBudget 直连通道(快打洞/长打洞)的 QUIC **接受/拨号**预算。
//
// ⚠️ 发送侧与拨号侧必须**同值**(p2p#20,2026-11-03 实测):
// QUIC 窗口各自从**自己**打洞结束那刻起算 ⇒ 两侧打洞结束时刻相差 Δ 时,
// 拨号方必须活过 Δ 才能等到对侧开始监听。
// 此前拨号侧固定 8s、发送侧 PunchBudget+5s ⇒ 不对称 ⇒ 直连在打洞耗时接近预算时
// 必败("quic 拨号: context deadline exceeded")。实测健康路径的对侧就绪差值
// Δ 已达 6~8s(贴着 8s 边缘)⇒ 负载一抖就红。
//
// ⇒ 统一取「打洞预算 + 握手余量」:任一侧最晚在 PunchBudget 后就绪,
// 对侧窗口覆盖它 ⇒ 必成。生产默认 PunchBudget=4s ⇒ 9s(与原 8s 同量级,
// 「快速失败落中继」的设计意图保留);测试预算三轮放宽后 PunchBudget=45s ⇒ 50s
// （放宽史 3s→6s→20s→45s,见 #23）。
func (c *Client) quicOpBudget() time.Duration {
	return c.opt.PunchBudget + 5*time.Second
}

// upgradeOpBudget 升级通道(后台 offer/补拨)的 QUIC 预算。
//
// 升级是**后台**动作(全程中继兜底)⇒ 窗口可以放宽;
// 但**两侧必须同值**:监听侧等补拨、拨号侧等监听,不同步 ⇒
// 拨号侧会在监听就绪前超时(p2p#20 同款根因)。
const upgradeOpBudget = 25 * time.Second

// 配对时序常量(p2p#91 核查提取,值与历史字面量逐字一致)。
//
// 公告 TTL 必须 ≥ 信道等待(joinChannel):发送侧的 announce 若先于等待窗
// 过期,后到的接收方 resolve 不到源节点,而发送侧还在等待——两个窗口倒挂
// 即配对必然失败。15min > 10min 留 5min 余量,同时覆盖失败路径保留公告
// 等 supervisor 重派的设计(Send 注释)。断言见 keepalive_invariants_test.go。
const (
	announceTTL     = 15 * time.Minute
	channelJoinWait = 10 * time.Minute
)

// listenFirst 发送侧 QUIC 监听:单族直接听;双栈两族**竞速**。
//
// 根因(p2p#33 根因①,2026-11-12):双栈快打洞两侧独立竞速、胜出族无协商,
// 发送侧胜 v4、接收侧胜 v6 时拨号族≠监听族 ⇒ 单族监听下另一族的拨入无人
// 应答,QUIC 必等满 quicOpBudget(测试 50s/生产 9s)超时。两族各起一个监听
// 后,对端拨到哪族哪边先握手成功;先成者胜,败者随 ctx 取消即刻收摊
// (不关套接字——留给回退/升级/收尾)。套接字由 punchDual quiesce 保证
// 打洞循环已停(transport.go:135 交接前提)。
//
// 预算必须与拨号侧同源(p2p#20)⇒ 实参显式写 c.quicOpBudget()
// (quic_budget_guard_test 逐调用点锁形态)。
func (c *Client) listenFirst(socks []*net.UDPConn, session []byte, cert tls.Certificate, peerFP string) (*xport, string, error) {
	return c.listenFirstCtx(context.Background(), socks, session, cert, peerFP)
}

// listenFirstCtx = listenFirst + **可取消的父上下文**（p2p#111 S1 并行化：
// 对端判定到达即收摊，不必空转到预算耗尽）。
//
// ⚠️ 预算仍必须与拨号侧同源同长（p2p#20）⇒ 实参显式写 c.quicOpBudget()
// （quic_budget_guard_test 逐调用点锁形态）。
func (c *Client) listenFirstCtx(parent context.Context, socks []*net.UDPConn, session []byte, cert tls.Certificate, peerFP string) (*xport, string, error) {
	live := make([]*net.UDPConn, 0, 2)
	seen := make(map[*net.UDPConn]bool, 2)
	for _, s := range socks {
		if s != nil && !seen[s] {
			seen[s] = true
			live = append(live, s)
		}
	}
	if len(live) == 0 {
		return nil, "", fmt.Errorf("quic 建立: 无可用 UDP 套接字")
	}
	if len(live) == 1 {
		x, err := establishQUICBudget(parent, live[0], session, cert, peerFP, nil, true, c.quicOpBudget(), c.log)
		return x, famOf(live[0]), err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	type res struct {
		x   *xport
		fam string
		err error
	}
	ch := make(chan res, len(live))
	for _, s := range live {
		sock := s
		async.GoSafeLabeled("quic-listen-race", func() {
			x, err := establishQUICBudget(ctx, sock, session, cert, peerFP, nil, true, c.quicOpBudget(), c.log)
			ch <- res{x: x, fam: famOf(sock), err: err}
		})
	}
	// 先回先出:接收侧只拨一次(单族 punch 验证地址),至多一个监听收得到拨入
	// ——任一监听出结果即定胜负。成功=直连成;失败=快路径已无对端可等,立即
	// 回退,不等另一族空转到预算(那正是 50s 空转的另一半)。
	r := <-ch
	// 先显式取消、再把兄弟监听的结果**收干**才返回:保证本函数返回时没有任何
	// 在途 Transport(tr.Close 已同步复位 conn),调用方可立即把套接字交回
	// 回退长打洞/升级通道(p2p#33 交接卫生)。
	cancel()
	for i := 1; i < len(live); i++ {
		<-ch
	}
	if r.err != nil {
		return nil, "", r.err
	}
	return r.x, r.fam, nil
}

// listenOutcome 发送侧监听的结局。
type listenOutcome struct {
	x   *xport
	fam string
	err error
}

// postExchangeTimeout 打洞后自述的等待上限（对端广告了能力却沉默时的兜底）。
//
// 对端自述在它自己的打洞结束后立刻发出（快打洞预算 ≤1.5s）⇒ 正常只需一个 RTT；
// 2s 给慢链路/高负载留余量，又不至于把「对端坏了」拖成一次长等待。
const postExchangeTimeout = 2 * time.Second

// startListen 启动发送侧监听并（需要时）回执「可以拨了」。
//
// socks：只含目标族 ⇒ **定向监听**（S3：族已知 ⇒ 不丢族 ⇒ 消除双族错位扑空）；
// 含两族 ⇒ 双族竞速（现状行为，用于族未知时）。
//
// 回执（ack）：在监听协程**启动之后**立即发 ⇒ 对端拨号不早于监听就绪。
// 即便对端的拨入先到，UDP 收包有缓冲 ⇒ 监听起来后仍能读到 ⇒ 不会扑空。
func (c *Client) startListen(parent context.Context, socks []*net.UDPConn, session []byte, cert tls.Certificate, peerFP string, needAck bool, ch *channel, k [32]byte) <-chan listenOutcome {
	out := make(chan listenOutcome, 1)
	async.GoSafeLabeled("p2p-sender-listen", func() {
		x, fam, err := c.listenFirstCtx(parent, socks, session, cert, peerFP)
		out <- listenOutcome{x: x, fam: fam, err: err}
	})
	_laddr := ""
	if len(socks) > 0 && socks[0] != nil {
		_laddr = socks[0].LocalAddr().String()
	}
	c.log.Info("族协商:启动监听", "socks", len(socks), "ack", needAck, "local", _laddr)
	if needAck && ch != nil {
		async.GoSafeLabeled("p2p-sender-ack", func() {
			if err := sendAck(ch, k); err != nil {
				c.debug("族协商回执发送失败", "err", err)
			}
		})
	}
	return out
}

// waitAck 拨号方等回执；无信令信道（测试/兜底路径）时 ackOK 已关闭 ⇒ 立即返回。
// 回执超时（对端失联/信道受损）时降级为直接拨号。
func (c *Client) waitAck(ackOK <-chan struct{}) {
	select {
	case <-ackOK:
		c.log.Info("族协商:收到回执")
	case <-time.After(postExchangeTimeout):
		c.log.Info("族协商:回执超时,照旧拨号")
	}
}

// regBase 为本次会话所用注册中心基址(遥测上报目标;空=不上报,p2p#51)。
func (c *Client) establish(sw *xswap, sock4, sock6 *net.UDPConn, mapped string, session []byte, cert tls.Certificate, peer *candInfo, isSender bool, ch *channel, regBase string) (x *xport, via string, err error) {
	// p2p#51 直连率遥测：补齐网络环境分桶与回退耗时。
	// 结果分类在各分支显式赋值,return 后统一 best-effort 上报(异步+短超时,
	// 见 telemetry.go)。未分类的返回不上报——宁缺勿错标。
	rep := newSessionReporter(regBase)
	var telePath, teleReason string
	defer func() {
		switch {
		case err != nil && teleReason != "":
			c.reportSession(rep, registry.TelemetryFailed, "", teleReason, 0)
		case err == nil && telePath != "":
			c.reportSession(rep, registry.TelemetryEstablished, telePath, "", 0)
		}
	}()
	k := wire.DeriveKey(session, "cand")
	// --no-punch 要求走中继：与仅直连配置直接冲突，明确报错（不静默忽略）。
	if c.opt.DisablePunch && (c.opt.NoRelay || !c.opt.Direct.RelayFallbackEnabled) {
		teleReason = "relay_failed"
		return nil, "", fmt.Errorf("--no-punch 需要走中继，但与仅直连配置冲突（--no-relay 或 PB_P2P_DIRECT_RELAY_FALLBACK_ENABLED=false）")
	}
	// 快打洞预算(=回退触发延迟,p2p#51 可配):缺省 1.5s,与旧硬编码一致。
	fast := c.opt.PunchBudget
	if fb := c.opt.Direct.FastPunchBudget; fast > fb {
		fast = fb
	}
	var tgt *punchTarget
	var punchErr error
	if c.opt.DisablePunch {
		// 真跳过打洞：仍参与下方 S3 判定互告（failed=true），让对端立即落中继，
		// 不空等监听/拨号预算。
		punchErr = errors.New("打洞已禁用（--no-punch）")
	} else {
		tgt, punchErr = punchDual(sock4, sock6, peer, k, fast, mapped, c.log)
	}

	// 打洞判定互告（可选能力，p2p#111）：把自己的 punch 结论告知对端。
	//
	// 为什么要这个信号：S1 的兜底监听只有在「对端 punch 成功并拨入」时才有价值；
	// 对称 NAT 下（双方打洞必败 ⇒ 直连率恒 0）**对端永远不会拨入** ⇒ 监听必然
	// 空转满一个 quicOpBudget（生产 9s）⇒ 实测端到端首字节 +8.87s
	// （docs/SYMMETRIC-NAT-RETEST.md）。
	//
	// 为什么不能「先落中继、监听放后台」：发送侧一旦先走上中继，而对端 punch 成功
	// ⇒ 对端只会拨发送侧 ⇒ 承载错配（一中继/一直连）⇒ 正是 S1 要消灭的挂死形态
	// ⇒ 必须先知道「对端会不会拨入」再定承载 ⇒ 结论只能来自对端自己的 punch 结果。
	//
	// ============ 打洞后自述 + 族协商（S3）============
	//
	// 本侧自述两件事：
	//   failed=我打洞失败没有（对端据此判断「我会不会拨入」）
	//   fam   =我要拨的那一族（对端据此**定向监听**那一族 ⇒ 消除双族错位扑空）
	//
	// v6 协议必选路径：不再保留旧 verdict 帧或按对端能力位降级。
	// ⚠️ 一个信道槽位只允许**一个**读者 ⇒ 自述/回执的收发全部在这一个协程里完成
	// （否则与升级路径的读帧并发 ⇒ gorilla 只允许单读者）。
	peerPost := make(chan controlFrame, 1)
	ackOK := make(chan struct{})
	postDone := make(chan struct{})
	if ch != nil {
		myFam := ""
		if tgt != nil {
			myFam = famOf(tgt.sock)
		}
		async.GoSafeLabeled("p2p-post-exchange", func() {
			defer close(postDone)
			if err := sendControl(ch, k, controlFrame{T: controlPost, Failed: punchErr != nil, Fam: myFam}); err != nil {
				c.debug("打洞自述发送失败", "err", err)
				return
			}
			f, err := recvControl(ch, k)
			if err != nil {
				c.debug("打洞自述接收失败", "err", err)
				return
			}
			peerPost <- f
			if !isSender && punchErr == nil {
				// 接收侧（拨号方）：等发送侧回执（它定向监听就绪后才发）
				// ⇒ 拨号不早于监听就绪 ⇒ 不会扑空。
				if err := recvAck(ch, k); err == nil {
					close(ackOK)
				}
			}
		})
	} else {
		close(postDone)
		close(ackOK)
	}

	// 发送侧（监听方）等对端自述：据此决定「定向监听哪一族」或「直接落中继」。
	peerFailed := false
	peerFam := ""
	havePeerPost := false
	if isSender && ch != nil {
		select {
		case f := <-peerPost:
			peerFailed = f.Failed
			peerFam = f.Fam
			havePeerPost = true
		case <-time.After(postExchangeTimeout):
			c.log.Info("对端打洞自述超时,按双族竞速继续")
		}
		c.log.Info("族协商:对端自述", "failed", peerFailed, "fam", peerFam)
	}

	if punchErr == nil {
		// 交接前提(2026-10-15 定长墙根因 + p2p#33):punchDual 返回前已统一
		// quiesce——打洞循环必停、读截止归零,无需再手清;败族套接字**不再关闭**
		// (双族都要留给发送侧双族监听竞速/回退长打洞/升级通道)。
		var x *xport
		var derr error
		var via string
		if isSender {
			// 发送侧：**定向监听**对端那一族（S3）——族已知 ⇒ 不丢族 ⇒ 消除
			// 「双族错位下对端拨的那族被放弃 ⇒ 拨入扑空」（p2p#33 根因①的残余）。
			// 族未知（自述超时/无信道）⇒ 双族竞速。
			if peerFailed {
				// 对端打洞失败 ⇒ 对端不会拨入 ⇒ 监听无意义 ⇒ 直接落中继
				// （省掉一个 quicOpBudget 的空转，与 S1 并行化的早退同源）。
				derr = fmt.Errorf("对端打洞失败:对端不会拨入")
			} else {
				socks := targetPunchSocks(sock4, sock6, havePeerPost, peerFam)
				lo := <-c.startListen(context.Background(), socks, session, cert, peer.CertFP,
					havePeerPost && peerFam != "", ch, k)
				x, derr = lo.x, lo.err
				via = "quic-direct(" + lo.fam + ")"
			}
		} else {
			// 拨号方：等回执（发送侧定向监听就绪）⇒ 再拨 ⇒ 不会扑空。
			c.waitAck(ackOK)
			// 拨号目标 = **punch 验证过的对端地址**(p2p#33 根因①):旧实现传
			// peer.pickUDP 静态候选,与 establishQUICBudget 文档背离且可能拨到
			// 从未验证可达的地址。
			c.log.Info("族协商:拨号目标", "addr", tgt.addr.String(), "local", tgt.sock.LocalAddr().String(), "peer_v6", strings.Join(peer.UDPLAN6, ","), "peer_v4", strings.Join(peer.UDPLAN, ","))
			x, derr = establishQUICBudget(context.Background(), tgt.sock, session, cert, peer.CertFP, tgt.addr, false, c.quicOpBudget(), c.log)
			via = "quic-direct(" + famOf(tgt.sock) + ")"
		}
		if derr == nil {
			telePath = "punch"
			return x, via, nil
		}
		c.log.Warn("快打洞成功但直连建立失败,落中继+后台升级", "err", derr)
	}

	// 中继可达性探测(缺省 2s,p2p#51 可配):不可用则长打洞兜底(旧行为);
	// 仅直连模式(-no-relay)或策略禁用中继回退时跳过探测。
	// 池语义(p2p#89):任一中继可连通即有兜底,预算按池均分。
	noRelay := c.opt.NoRelay || !c.opt.Direct.RelayFallbackEnabled
	relayOK := false
	var relayPool []string
	var relayDiscErr error
	if !noRelay {
		addrs, derr := c.relayAddrs()
		if derr != nil {
			relayDiscErr = derr
			c.log.Warn("中继地址发现失败", "err", derr)
		} else {
			relayPool = addrs
			relayOK = relayReachable(addrs, c.opt.Direct.RelayProbeTimeout)
		}
	}
	if !relayOK {
		fallReason := "中继不可用"
		switch {
		case c.opt.NoRelay:
			fallReason = "仅直连模式"
		case !c.opt.Direct.RelayFallbackEnabled:
			fallReason = "中继回退已禁用(策略)"
		}
		if c.opt.DisablePunch {
			teleReason = "relay_failed"
			if relayDiscErr != nil {
				return nil, "", fmt.Errorf("--no-punch 强制走中继，但中继地址发现失败: %w", relayDiscErr)
			}
			return nil, "", fmt.Errorf("--no-punch 强制走中继，但%s（检查 --relay/注册中心/中继开关）", fallReason)
		}
		c.log.Info(fallReason+",长打洞兜底", "budget", c.opt.PunchBudget.String())
		// 回退长打洞的套接字前提(p2p#33 根因②):快路径若试过 QUIC,失败路径已
		// tr.Close()——quic-go 对用户 conn 是「停读循环+读截止归零+不关 fd」
		// (TestTransportCloseRestoresRawConn 钉版),叠加 punchDual 的 quiesce
		// ⇒ 两族套接字可显式复用,不再「污染空转」;败族也从未被关(快路径已改)。
		tgt2, err2 := punchDual(sock4, sock6, peer, k, c.opt.PunchBudget, mapped, c.log)
		if err2 != nil {
			teleReason = "punch_failed"
			return nil, "", fmt.Errorf("打洞失败且%s: %w", fallReason, err2)
		}
		var x *xport
		var derr error
		var via string
		if isSender {
			// 与快路径同款:双族监听竞速(回退段两侧同样各自竞速,错位依旧可能)。
			var fam string
			x, fam, derr = c.listenFirst([]*net.UDPConn{sock4, sock6}, session, cert, peer.CertFP)
			via = "quic-direct(" + fam + ")"
		} else {
			// ⚠️ 拨号侧预算必须与发送侧**同值**(p2p#20):两侧的 QUIC 窗口各自从
			// **自己**打洞结束那刻起算 ⇒ 打洞结束时刻相差 Δ 时,拨号方必须活过 Δ。
			// 此前拨号侧固定 8s、发送侧 PunchBudget+5s ⇒ 不对称 ⇒ 拨号方常在
			// 对侧就绪前就超时("quic 拨号: context deadline exceeded")。
			// 拨号目标=punch 验证过的 tgt2.addr(p2p#33 根因①,同快路径)。
			x, derr = establishQUICBudget(context.Background(), tgt2.sock, session, cert, peer.CertFP, tgt2.addr, false, c.quicOpBudget(), c.log)
			via = "quic-direct(" + famOf(tgt2.sock) + ")"
		}
		if derr != nil {
			_ = tgt2.sock.Close()
			teleReason = "quic_failed"
			return nil, "", fmt.Errorf("quic 建立: %w", derr)
		}
		telePath = "fallback"
		return x, via, nil
	}

	// S1 对称兜底（2026-12-11，承载路径协商设计稿 S1 阶段）：**发送侧**在快打洞
	// 失败时，不立即回退中继，而是先做一次 listen 兜底 —— 接住「对端 punch 成功
	// 并拨号我」的情形。
	//
	// 为什么只对发送侧：接收侧是**拨号方**，而它在 punch 失败时**没有经验证的
	// 拨号目标**（拨静态候选正是 p2p#33 根因①修掉的错）⇒ 接收侧无法靠兜底
	// 直连，只能走中继。发送侧是**监听方**：只要在监听，就能接住对端随后拨入。
	//
	// 为什么这能消除挂死：实测（2026-12-11 取证）同一会话出现两个不同的
	// 「会话回退中继 reason=」——发送侧 punch_failed（⇒ 走中继）、接收侧
	// direct_failed（⇒ 等对端拨入）。发送侧既已走中继就**永远不会拨入**
	// ⇒ 接收侧必然等满 QUIC 预算，双方承载错配。
	// ⇒ 发送侧先 listen 兜底：对端拨入即被接住 ⇒ 直连成立，两侧判定对齐。
	//
	// 预算：复用 listenFirst 内部的 c.quicOpBudget() ⇒ 与拨号侧**同源同长**
	// （p2p#20 的纪律：两侧 QUIC 窗口必须同源；quic_budget_guard_test 逐调用点
	// 锁形态，本改动不新增 establishQUICBudget 调用点 ⇒ 守卫天然覆盖）。
	// 本兜底的 listen 起点 ≈ 对端 punch 结束时刻 ≈ 对端 dial 窗口起点
	// ⇒ 同源同长正好覆盖，不会「我先放弃、它还在拨」。
	//
	// 代价（如实记录）：发送侧 punch 失败时，中继回退推迟一个 quicOpBudget
	//（生产默认 PunchBudget=4s ⇒ 9s）。换来的是消除「双方判定不一致」造成的
	// 挂死（实测整包 -race 7 跑 2 红）—— 挂死是「传输彻底卡住、需用户重试」，
	// 9s 是「慢一点」，量级不对等，取后者。
	//
	// 【2026-12-13 并行化，见 docs/S1-PARALLEL-FALLBACK.md】上面那条 9s 已被
	// 实测坐实（对称 NAT 环境：监听窗口 8.97–9.02s、端到端首字节 +8.87s）⇒
	// 改为**三件事并行**：中继预连接 + 兜底监听 + 读「对端打洞判定」。
	// 对端判定=失败 ⇒ 对端不会拨入 ⇒ 监听无意义 ⇒ **立即**落中继（不再空转）
	// ⇒ 对称 NAT 下首字节与「无 S1 基线」持平；对端判定=成功 ⇒ 继续等拨入
	// （兜底能力与旧版一致，判据 sender_symmetric_fallback_test.go 仍绿）。
	// 不能改成「先落中继、监听放后台」：那会让「对端 punch 成功」时形成
	// 承载错配（发送侧中继/接收侧直连）⇒ 正是本兜底要消灭的挂死形态。
	//
	// 只在「快打洞失败且中继可达」时启用：中继不可达时下面的长打洞兜底分支
	// 已经让发送侧 listen（无需本兜底）；快打洞成功时直连已试过（无需重试）。
	// relayPre 中继预连接通道（S1 并行化：落中继时零额外等待）。
	var relayPre *xport
	if isSender && punchErr != nil && !c.opt.DisablePunch {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// ① 中继预连接：TCP 建连+令牌即返回（配对在中继侧异步完成）。
		type relayRes struct {
			x   *xport
			err error
		}
		relayCh := make(chan relayRes, 1)
		async.GoSafeLabeled("p2p-s1-relay-preconnect", func() {
			rx, rerr := establishRelayPool(session, relayPool, relayToken(session), isSender)
			relayCh <- relayRes{x: rx, err: rerr}
		})

		if peerFailed {
			// 对端也打洞失败 ⇒ 对端不会拨入 ⇒ 兜底监听无意义 ⇒ **立即**落中继
			// （不等监听预算）⇒ 这正是 v0.17.0 的「判定到达即早退」，现在由打洞后
			// 自述（S3）**直接**给出 ⇒ 连等都不用等。
			c.log.Info("发送侧对称兜底:对端打洞也失败,立即落中继(不等监听预算)")
			rr := <-relayCh
			if rr.err != nil {
				teleReason = "relay_failed"
				return nil, "", fmt.Errorf("中继接入失败: %w", rr.err)
			}
			relayPre = rr.x
		} else {
			// ② 兜底监听：**定向**监听对端那一族（族已知 ⇒ 不丢族 ⇒ 消除扑空）
			//    ③ 回执「可以拨了」（对端拨入前必须先让它知道监听已就绪）。
			socks := targetPunchSocks(sock4, sock6, havePeerPost, peerFam)
			lo := <-c.startListen(ctx, socks, session, cert, peer.CertFP,
				havePeerPost && peerFam != "", ch, k)
			if lo.err == nil {
				// 对端拨入 ⇒ 直连成立；预连接的中继随即作废（不在中继侧空挂）。
				cancel()
				async.GoSafeLabeled("p2p-s1-relay-discard", func() {
					if rr := <-relayCh; rr.x != nil {
						rr.x.cleanup()
					}
				})
				telePath = "punch-symmetric-fallback"
				return lo.x, "quic-direct(" + lo.fam + ")", nil
			}
			// 监听预算耗尽（对端始终没拨入）⇒ 落中继。
			c.log.Info("发送侧对称兜底未接到对端拨入,落中继", "err", lo.err)
			rr := <-relayCh
			if rr.err != nil {
				teleReason = "relay_failed"
				return nil, "", fmt.Errorf("中继接入失败: %w", rr.err)
			}
			relayPre = rr.x
		}
		// 落中继前收干判定协程：避免与后面的升级读帧**并发读同一条 WS**
		// （gorilla websocket 只允许单读者）。判定正常早已到达 ⇒ 立即返回；
		// 若仍在阻塞（对端失联）⇒ 断开信道中止阻塞读（升级通道随之失效，
		// 传输仍在中继上，不受影响）。
		select {
		case <-postDone:
		case <-time.After(200 * time.Millisecond):
			if ch != nil {
				ch.close()
			}
		}
	}

	// 中继先行(p2p#51):走到这里=回退决策已定,打点+一行结构化日志——
	// 回退此前是黑盒,现在 metrics(p2p_relay_fallback_total)与日志双可查。
	// p2p#51:同时带上**回退触发耗时**(直连尝试开始→回退决策)与网络分桶,
	// 让「为什么回退」与「回退前等了多久」都可查。
	fbReason := fallbackReason(punchErr == nil)
	c.log.Info("会话回退中继", "reason", fbReason)
	c.reportSession(rep, registry.TelemetryRelayFallback, "", fbReason, time.Since(rep.started))

	// 中继通道：S1 并行化时**已预连接**（relayPre）⇒ 直接复用，零额外等待。
	var rerr error
	if relayPre != nil {
		x = relayPre
	} else if len(relayPool) == 0 {
		teleReason = "relay_failed"
		if relayDiscErr != nil {
			return nil, "", fmt.Errorf("中继接入失败: %w", relayDiscErr)
		}
		return nil, "", fmt.Errorf("中继接入失败: 未配置/发现中继池")
	} else {
		x, rerr = establishRelayPool(session, relayPool, relayToken(session), isSender)
	}
	if rerr != nil {
		teleReason = "relay_failed"
		return nil, "", fmt.Errorf("中继接入失败: %w", rerr)
	}
	telePath = "relay"
	if c.opt.DisablePunch || c.opt.DisableUpgrade || ch == nil {
		return x, "relay", nil
	}
	// 启动后台升级前先收干打洞自述读协程（gorilla websocket 只允许单读者）：
	// 接收侧在 punchErr!=nil 路径不与 peerPost 同步，可能先于该协程完成
	// recvControl 就进入升级读 offer ⇒ -race 并发读（#133 CI 实录）。
	// 超时则放弃后台升级（仍在中继上，安全降级）。
	if ch != nil {
		select {
		case <-postDone:
		case <-time.After(postExchangeTimeout):
			c.log.Info("打洞自述读协程未收干,跳过后台升级")
			return x, "relay", nil
		}
	}
	// 升级遥测起点=中继就绪时刻(p2p#51:升级耗时从中继就绪起算)。
	up := &upgradeCtx{rep: rep, since: time.Now()}
	if isSender {
		c.startUpgradeSender(sw, x, sock4, sock6, mapped, session, cert, peer, ch, k, tgt, up)
	} else {
		c.startUpgradeReceiver(sw, x, sock4, sock6, session, cert, ch, k, up)
	}
	return x, "relay(后台升级中)", nil
}

// fallbackReason 回退原因分类(p2p#51)。
//
// directFailed=true = 快打洞成功但直连(QUIC)建立失败 ⇒ direct_failed;
// 否则=打洞本身没通 ⇒ punch_failed。
//
// 负对照:把两个分支写反 ⇒ 回退原因分布整体对调,而指标本身照样绿
// (只断言「有上报」不会发现)⇒ 必须逐值断言。
func fallbackReason(directFailed bool) string {
	if directFailed {
		return "direct_failed"
	}
	return "punch_failed"
}

func famOf(sock *net.UDPConn) string {
	if ip, err := net.ResolveUDPAddr("udp", sock.LocalAddr().String()); err == nil && ip.IP.To4() == nil {
		return "v6"
	}
	return "v4"
}

// sockOf 按地址族取本端套接字。
func sockOf(sock4, sock6 *net.UDPConn, family string) *net.UDPConn {
	if family == "v6" {
		return sock6
	}
	return sock4
}

// targetPunchSocks 发送侧监听套接字集合：对端族已知且本端该族套接字存在
// ⇒ 定向单族；否则双族竞速。
func targetPunchSocks(sock4, sock6 *net.UDPConn, havePeerPost bool, peerFam string) []*net.UDPConn {
	if havePeerPost && peerFam != "" {
		if s := sockOf(sock4, sock6, peerFam); s != nil {
			return []*net.UDPConn{s}
		}
	}
	return []*net.UDPConn{sock4, sock6}
}

// startUpgradeSender 升级编排(发送侧):监听窗口 25s + offer(带新候选);
// answer 到达即 arm,发送主流程在下一文件边界写 MsgSwap 换源。
// fastTgt 非空(快打洞成功但接收方未至)时直接复用,否则补打 30s 长洞。
func (c *Client) startUpgradeSender(sw *xswap, relayX *xport, sock4, sock6 *net.UDPConn, mapped string, session []byte, cert tls.Certificate, peer *candInfo, ch *channel, k [32]byte, fastTgt *punchTarget, up *upgradeCtx) {
	// 后台升级编排为即发即弃:panic 面=QUIC/TLS 握手(第三方库)与打洞栈,
	// 收编后走既有"留在中继"降级路径,不拖垮传输进程。
	async.GoSafe(func() {
		tgt := fastTgt
		if tgt == nil {
			t, err := punchDual(sock4, sock6, peer, k, 30*time.Second, mapped, c.log)
			if err != nil {
				c.log.Info("后台打洞未通(全程中继)", "reason", err.Error())
				c.reportUpgrade(up, registry.UpgradeFailed)
				return
			}
			tgt = t
		}
		fam := famOf(tgt.sock)
		ownNew := c.buildCandidates(sock4, sock6, mapped)
		ownNew.CertFP = peer.CertFP // 复用会话证书(指纹不变)
		boxed, serr := ownNew.seal(k)
		if serr != nil {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		// 先监听(接收方拨入),offer 随后——顺序不能反(真机踩坑:先 offer
		// 后监听会让接收方拨号扑空,双侧互相等待超时)
		dxCh := make(chan *xport, 1)
		async.GoSafe(func() {
			dx, err := establishQUICBudget(context.Background(), tgt.sock, session, cert, ownNew.CertFP, nil, true, upgradeOpBudget, c.log)
			if err == nil {
				dxCh <- dx
			}
		})
		offer, _ := json.Marshal(map[string]any{"u": "offer", "fam": fam, "cand": boxed})
		if err := ch.send(offer); err != nil {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		select {
		case dx := <-dxCh:
			sw.store(dx)
			sw.arm()
			c.log.Info("直连升级就绪(文件边界换源)", "family", fam)
			c.reportUpgrade(up, registry.UpgradeUpgraded)
		case <-time.After(30 * time.Second):
			c.log.Info("升级应答超时(全程中继)", "family", fam)
			c.reportUpgrade(up, registry.UpgradeTimeout)
		}
	})
}

// startUpgradeReceiver 升级编排(接收侧):等 offer(同时自身快/长打洞在
// establish 已处理),按 offer 族拨发送方新候选,成功回 ready。
func (c *Client) startUpgradeReceiver(sw *xswap, relayX *xport, sock4, sock6 *net.UDPConn, session []byte, cert tls.Certificate, ch *channel, k [32]byte, up *upgradeCtx) {
	// 同发送侧:即发即弃的升级编排,panic 收编后留在中继,不影响传输主流程。
	async.GoSafe(func() {
		// recvOffer：跳过可能滞留在信道里的**打洞判定帧**（p2p#111）——
		// 只有「发送侧且自己失败」那一侧会读判定 ⇒ 另一侧的判定帧留在缓冲里
		// ⇒ 不跳过就会被误当 offer ⇒ 升级失败。
		raw, err := recvOffer(ch, k)
		if err != nil {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		var offer struct {
			U    string          `json:"u"`
			Fam  string          `json:"fam"`
			Cand json.RawMessage `json:"cand"`
		}
		if err := json.Unmarshal(raw, &offer); err != nil || offer.U != "offer" {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		sock := sockOf(sock4, sock6, offer.Fam)
		plain, oerr := open(k, offer.Cand)
		if sock == nil || oerr != nil {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		var peerNew candInfo
		if err := json.Unmarshal(plain, &peerNew); err != nil {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		remote := peerNew.pickUDP(offer.Fam)
		if remote == nil {
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		// 预算与监听侧**同值**(upgradeOpBudget):监听侧等补拨、拨号侧等监听,
		// 不同步 ⇒ 拨号侧会在监听就绪前超时(p2p#20 同款根因)。
		dx, derr := establishQUICBudget(context.Background(), sock, session, cert, peerNew.CertFP, remote, false, upgradeOpBudget, c.log)
		if derr != nil {
			c.log.Info("升级拨号失败(留中继)", "err", derr)
			c.reportUpgrade(up, registry.UpgradeFailed)
			return
		}
		sw.store(dx)
		ready, _ := json.Marshal(map[string]any{"u": "ready"})
		_ = ch.send(ready)
		c.log.Info("直连升级拨号完成(等待发送方边界换源)", "family", offer.Fam)
		c.reportUpgrade(up, registry.UpgradeUpgraded)
	})
}

// Send 多文件发送(文件/目录混填)。code 为空则自动生成;返回实际使用的口令。
func (c *Client) Send(paths []string, code string) (string, error) {
	if code == "" {
		var err error
		if code, err = GenerateCode(); err != nil {
			return "", err
		}
	}
	dereg, annErr := c.setupNodeAnnounce(code)
	if annErr != nil {
		// 公告未落地 ⇒ 对端 resolve 必 miss ⇒ registry 路径对本会话已死
		// （p2p#88：断 registry 的同网段配对走 beacon 兜底，不等 joinChannel）。
		if c.opt.BeaconDisabled {
			return "", annErr
		}
		c.log.Warn("registry 公告失败,转本地发现（beacon）兜底", "err", annErr)
		code, lerr := c.sendLAN(paths, code)
		if lerr != nil {
			return code, fmt.Errorf("公告与本地发现均失败: 公告=%v; 本地=%w", annErr, lerr)
		}
		return code, nil
	}
	// 失败路径保留公告（2026-10-14 GB 级自动续传设计）：公告按 15min TTL 自消，
	// 失败即注销会与 supervisor 重派的新尝试公告竞态——旧进程的 deferred
	// 注销把新公告级联删掉，接收方 resolve 永远 miss（冻结复现实锤）。
	// 成功路径注销语义不变（文件已送达，公告立即失效是正确行为）。
	sendOK := false
	defer func() {
		if sendOK {
			dereg()
		}
	}()

	code, err := c.sendChannel(paths, code)
	sendOK = err == nil
	return code, err
}

// sendChannel 信道段(公告/配对就绪后):接入→协商→PAKE→候选→承载→传输。
// 配对码模式以兑换到的 secret 为 code 复用本段——数据面零协议分支。
// registry 信道不可用 ⇒ 转本地发现兜底（p2p#88，beacon+LAN 信道）。
func (c *Client) sendChannel(paths []string, code string) (string, error) {
	ch, err := joinChannel(c.log, c.opt.Registry, code, c.id, channelJoinWait)
	if err != nil {
		if c.opt.BeaconDisabled {
			return "", err
		}
		c.log.Warn("registry 信道不可用,转本地发现（beacon）兜底", "err", err)
		return c.sendLAN(paths, code)
	}
	defer ch.close() // 注:候选交换后信道归升级协程独占,此处关闭即其生命周期
	return c.gatedSend(ch, paths, code, c.opt.Registry)
}

// gatedSend 配对门（协商+PAKE，口令正确性判定）+ 传输尾段（registry 路径一次成型）。
func (c *Client) gatedSend(ch *channel, paths []string, code, regBase string) (string, error) {
	session, err := c.gateSend(ch, code)
	if err != nil {
		return code, err
	}
	return c.postGateSend(ch, session, paths, code, regBase)
}

// gateSend 发送侧配对门：协商 + PAKE。首个 AEAD 使用即口令正确性判定
// （错口令=密钥不一致=解密失败）。
func (c *Client) gateSend(ch *channel, code string) ([]byte, error) {
	if ch != nil {
		// P1：已撤销设备在配对门之前直接拒绝（fresh 读盘，撤销下个会话即生效）。
		if err := c.checkPeerRevoked(ch.peerID); err != nil {
			return nil, err
		}
	}
	if err := negotiateVersion(ch); err != nil {
		return nil, err
	}
	c.debug("协议版本协商通过", "proto", protoVersion)
	c.log.Info("对端已接入,开始 PAKE")
	session, err := runPake([]byte(code), true, ch.exchange())
	if err != nil {
		return nil, err
	}
	if ch != nil {
		c.recordPeer(ch.peerID, session)
		c.notifyPeer(ch.peerID)
	}
	return session, nil
}

// postGateSend PAKE 之后的传输尾段（证书/打洞/候选/承载/发送）。
// regBase=遥测上报目标（LAN 兜底传空=不上报，p2p#51 口径）。
func (c *Client) postGateSend(ch *channel, session []byte, paths []string, code, regBase string) (string, error) {
	cert, ownFP, err := sessionCert()
	if err != nil {
		return code, fmt.Errorf("会话证书: %w", err)
	}
	sock4, sock6, mapped, releaseSockets := c.punchSockets()
	defer releaseSockets()
	own := c.buildCandidates(sock4, sock6, mapped)
	own.CertFP = ownFP
	peer, err := exchangeCandidates(ch, wire.DeriveKey(session, "cand"), own)
	if err != nil {
		_ = sock4.Close()
		_ = sock6.Close()
		return code, err
	}
	c.debugCandidates(own, peer)

	sw := &xswap{}
	x, via, err := c.establish(sw, sock4, sock6, mapped, session, cert, peer, true, ch, regBase)
	if err != nil {
		_ = sock4.Close()
		_ = sock6.Close()
		return code, err
	}
	sw.store(x)
	defer func() { sw.finish(true) }()
	c.log.Info("传输通道建立", "via", via)

	n, err := sendAll(sw.get, paths, c.progress(), sw.boundary, newSendPolicy(c.opt.SendExclude, c.opt.SendExcludeFiles))
	if err != nil {
		return code, err
	}
	c.log.Info("发送完成", "code", code, "files", n)
	return code, nil
}

// sendLAN 本地发现发送腿（亮码方）：beacon 发射 + 临时 TCP 监听等拨入。
// 门失败换下一个拨入者（单 IP 连败计数封顶——在线枚举占位防线）；
// **门过了才走传输尾段且不回环**（码已证明，后续失败不重开配对）。
func (c *Client) sendLAN(paths []string, code string) (string, error) {
	if c.opt.BeaconDisabled {
		return "", fmt.Errorf("本地发现已禁用（PB_P2P_BEACON_ENABLED）")
	}
	ctx, cancel := context.WithTimeout(context.Background(), channelJoinWait)
	defer cancel()
	for {
		ch, ip, err := c.lanAcceptOnce(ctx, code)
		if err != nil {
			return "", fmt.Errorf("本地发现: %w", err)
		}
		session, gerr := c.gateSend(ch, code)
		if gerr != nil {
			ch.close()
			c.log.Warn("LAN 配对门未过", "ip", ip, "err", gerr)
			if c.lanNoteFailure(ip) {
				return "", fmt.Errorf("本地发现: 对端 %s 配对门连败 %d 次,放弃: %w", ip, lanMaxFailPerIP, gerr)
			}
			continue // 窗口内回到监听,等下一个拨入者
		}
		out, serr := c.postGateSend(ch, session, paths, code, "")
		ch.close()
		return out, serr
	}
}

// Receive 多文件接收,返回落盘路径清单。
func (c *Client) Receive(code, dir string) ([]string, error) {
	// resolve 先行:钉定发送方身份(防信道被第三方抢入)。HRW 链逐节点解析,
	// miss/不可达顺延下一节点;命中节点的租约注册与信道同源。
	var winner *registryAPI
	var senderID string
	for _, base := range c.registryChain(code) {
		reg := newRegistryAPI(base)
		id, err := c.resolveRetry(reg, code, 4*time.Second)
		if err == nil {
			winner, senderID = reg, id
			break
		}
		c.log.Warn("注册中心解析未命中,顺延下一节点", "base", base, "err", err)
	}
	if winner == nil {
		// 全部注册中心**不可达** ⇒ 转本地发现兜底（p2p#88）；可达但 miss
		// （口令敲错/公告过期）保持今日快速报错——registry 在时行为不因
		// beacon 存在而变（验收「缺省零变化」的分辨点）。
		if !c.opt.BeaconDisabled && !c.anyRegistryReachable(code) {
			c.log.Warn("注册中心均不可达,转本地发现（beacon）兜底")
			return c.receiveLAN(code, dir, "")
		}
		return nil, fmt.Errorf("解析: 全部注册中心均无该口令")
	}
	return c.receiveFrom(winner.base, code, dir, senderID)
}

// anyRegistryReachable 任一注册中心 /health 可达（失败路径专用——只在
// resolve 全败后花一次探测,区分「不可达→LAN 兜底」与「可达但 miss→原报错」）。
func (c *Client) anyRegistryReachable(code string) bool {
	for _, base := range c.registryChain(code) {
		if _, err := fetchHealth(expandFirst(base), 2*time.Second); err == nil {
			return true
		}
	}
	return false
}

// receiveFrom 解析钉定后的信道段(接入→身份核对→协商→PAKE→候选→承载→接收)。
// 配对码模式传入 claim 兑换到的 creator 作为钉定来源,跳过公告解析。
// registry 信道不可用 ⇒ 转本地发现兜底（expectedPeer 继续作核对锚）。
func (c *Client) receiveFrom(regBase, code, dir, expectedPeer string) ([]string, error) {
	reg := newRegistryAPI(regBase)
	d := c.setupNode(reg)
	defer d()

	ch, err := joinChannel(c.log, regBase, code, c.id, channelJoinWait)
	if err != nil {
		if c.opt.BeaconDisabled {
			return nil, err
		}
		c.log.Warn("registry 信道不可用,转本地发现（beacon）兜底", "err", err)
		return c.receiveLAN(code, dir, expectedPeer)
	}
	defer ch.close()
	session, err := c.gateRecv(ch, code, expectedPeer)
	if err != nil {
		return nil, err
	}
	return c.postGateRecv(ch, session, code, dir, regBase)
}

// gateRecv 接收侧配对门：身份核对（resolve 交叉核对的锚）+ 协商 + PAKE。
func (c *Client) gateRecv(ch *channel, code, expectedPeer string) ([]byte, error) {
	if expectedPeer != "" && ch.peerID != expectedPeer {
		return nil, fmt.Errorf("身份核对失败: 信道对端 %s ≠ 预期节点 %s", ch.peerID, expectedPeer)
	}
	if ch != nil && ch.peerID != "" {
		// P1：已撤销设备拒绝（fresh 读盘；与 gateSend 同口径）。
		if err := c.checkPeerRevoked(ch.peerID); err != nil {
			return nil, err
		}
	}
	if err := negotiateVersion(ch); err != nil {
		return nil, err
	}
	c.debug("协议版本协商通过", "proto", protoVersion)
	c.log.Info("已配对且身份核对通过,开始 PAKE")
	session, err := runPake([]byte(code), false, ch.exchange())
	if err != nil {
		return nil, err
	}
	if ch != nil {
		c.recordPeer(ch.peerID, session)
		c.notifyPeer(ch.peerID)
	}
	return session, nil
}

// postGateRecv PAKE 之后的传输尾段（证书/打洞/候选/承载/接收）。
// regBase=遥测上报目标（LAN 兜底传空=不上报，p2p#51 口径）。
func (c *Client) postGateRecv(ch *channel, session []byte, code, dir, regBase string) ([]string, error) {

	cert, ownFP, err := sessionCert()
	if err != nil {
		return nil, fmt.Errorf("会话证书: %w", err)
	}
	sock4, sock6, mapped, releaseSockets := c.punchSockets()
	defer releaseSockets()
	own := c.buildCandidates(sock4, sock6, mapped)
	own.CertFP = ownFP
	peer, err := exchangeCandidates(ch, wire.DeriveKey(session, "cand"), own)
	if err != nil {
		_ = sock4.Close()
		_ = sock6.Close()
		return nil, err
	}
	c.debugCandidates(own, peer)

	sw := &xswap{}
	x, via, err := c.establish(sw, sock4, sock6, mapped, session, cert, peer, false, ch, regBase)
	if err != nil {
		_ = sock4.Close()
		_ = sock6.Close()
		return nil, err
	}
	sw.store(x)
	defer func() { sw.finish(false) }()
	c.log.Info("传输通道建立", "via", via)

	// wire v6：连接建立后首个控制帧决定会话类型（文件 manifest 或文本消息）。
	firstType, firstBody, err := x.ctrl.ReadMsgWithDeadline(ctrlWaitBudget)
	if err != nil {
		return nil, fmt.Errorf("首个控制帧接收: %w", err)
	}
	if firstType == wire.MsgText {
		if err := c.handleTextMessage(x.ctrl, firstBody); err != nil {
			return nil, err
		}
		return []string{}, nil
	}
	out, err := recvAllAfterFirst(x, sw.get, dir, c.opt.ChooseFiles, c.progress(), firstType, firstBody, recvPolicy{Rename: c.opt.RecvRename})
	if err != nil {
		return out, err
	}
	c.log.Info("接收完成", "files", len(out))
	return out, nil
}

// receiveLAN 本地发现接收腿（敲码方）：beacon 听匹配盲值 → 拨入 → 门循环
// （hello 与 beacon 双源核对在 lanDialPeer 内；错码/冒充者换下一个公告源，
// 单 IP 连败计数封顶）。expected 非空时叠 resolve 锚三重核对。
func (c *Client) receiveLAN(code, dir, expected string) ([]string, error) {
	if c.opt.BeaconDisabled {
		return nil, fmt.Errorf("本地发现已禁用（PB_P2P_BEACON_ENABLED）")
	}
	ctx, cancel := context.WithTimeout(context.Background(), channelJoinWait)
	defer cancel()
	for {
		ch, ip, err := c.lanDialPeer(ctx, code, expected)
		if err != nil {
			return nil, fmt.Errorf("本地发现: %w", err)
		}
		session, gerr := c.gateRecv(ch, code, expected)
		if gerr != nil {
			ch.close()
			c.log.Warn("LAN 配对门未过", "ip", ip, "err", gerr)
			if c.lanNoteFailure(ip) {
				return nil, fmt.Errorf("本地发现: 对端 %s 配对门连败 %d 次,放弃: %w", ip, lanMaxFailPerIP, gerr)
			}
			continue // 回到 beacon 监听,换下一个公告源
		}
		out, rerr := c.postGateRecv(ch, session, code, dir, "")
		ch.close()
		return out, rerr
	}
}

// setupNodeAnnounce 发送侧合并流程:HRW 链逐节点 注册+公告,成功即选定信道
// 节点;全败返回报错注销函数。
func (c *Client) setupNodeAnnounce(code string) (func(), error) {
	chain := c.registryChain(code)
	for _, base := range chain {
		reg := newRegistryAPI(base)
		d := c.setupNode(reg)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		expires := time.Now().Add(announceTTL)
		err := reg.announce(ctx, c.id, code, expires)
		cancel()
		if err == nil {
			c.log.Info("公告就绪", "base", base)
			return d, nil
		}
		d()
		c.log.Warn("注册中心公告失败,顺延下一节点", "base", base, "err", err)
	}
	return func() {}, fmt.Errorf("公告: 全部注册中心不可用(%d 个)", len(chain))
}

// discardHandler Quiet 模式的空日志处理器。
type discardHandler struct{}

func (discardHandler) Enabled(_ context.Context, _ slog.Level) bool  { return false }
func (discardHandler) Handle(_ context.Context, _ slog.Record) error { return nil }
func (h discardHandler) WithAttrs([]slog.Attr) slog.Handler          { return h }
func (h discardHandler) WithGroup(string) slog.Handler               { return h }

// debug 排障日志(Debug 级,--log-level debug 才可见)。c.log 可能为 nil
// (零值 Client 见单测,如 var c Client 直调 resolveRetry),此时丢弃——
// 新增排障打点统一走这里,不必每次判空。
func (c *Client) debug(msg string, args ...any) {
	if c.log != nil {
		c.log.Debug(msg, args...)
	}
}
