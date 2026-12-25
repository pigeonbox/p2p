# 排障手册（TROUBLESHOOTING）

直传不通时按「症状 → 第一步 → 日志看点」走。三端日志同源：

- **p2pc / p2pc-web**：`--log-level debug`（缺省 `info`；env `PB_P2P_LOG_LEVEL` 改缺省）
- **p2pd**：配置 `log.level: debug` 或 env `PB_P2P_LOG_LEVEL=debug`
- 非法级别**启动即拒**（不静默回退）；debug 行前缀 `∴`，与信息行 `·` 区分

## 先跑自检

```bash
p2pc doctor --registry http://r:12346          # 人读
p2pc doctor --registry http://r:12346 --json   # 机读(退出码 1=有阻断项)
```

| 检查项 | 探什么 | fail 含义 |
|---|---|---|
| `key` | 节点密钥存在/格式/目录可写（损坏=warn，首用自动重生成=身份变更） | 密钥不可用且目录不可写 |
| `registry` | 全部注册中心基址 `/health`（含裸域名 DNS 展开） | 全不可达：公告/解析/信道全断 |
| `reflector` | 同端口 UDP 反射器单发查询（打洞前提） | UDP 套接字不可用 |
| `relay` | 中继 TCP 连通（地址推导与传输路径逐字同式） | —（单项只是 warn） |
| `crossnet` | 合成判定：反射器与中继**同时**失效 | 跨网传输必败（同网段仍可 LAN 直连） |
| `devices` | 本地设备表 `devices.json`（缺失/未登记=OK；损坏/高版本=fail） | 设备表损坏/高版本：备份并修复或移走（`PB_P2P_DEVICES_FILE` 可定位） |
| `audit` | 本地 `audit.log` 哈希链校验（缺失/空=OK；篡改/断链/未入链=fail） | 审计日志破损：按 `devices audit --verify --json` 定位断点并保全证据 |
| `sync` | 本地 `sync/plans.json` 与各计划索引（无计划=OK；损坏/高版本=fail） | 同步索引/计划损坏：备份后移走损坏文件并重建计划/索引 |

自检只读：不创建密钥、不注册节点、不发公告。`warn` 不改退出码（降级仍可传）。

## 机器可读错误码（`--json` error 事件）

`p2pc send --json` / `p2pc recv --json` 的 `error` 事件带 `{"event":"error","code":"...","msg":"...","hint":"..."}`
（人读模式在 `✗` 行后打印同一 `提示:`）。先用 `p2pc capabilities --json` 获取实时错误码清单，
完整说明与自动化配方见 [AI-USAGE.md](./AI-USAGE.md) §2.2：

| code | 含义 | 动作 |
|---|---|---|
| `version_mismatch` | 双端 wire 协议版本不同（严格等值；v6 拒 v5/v4） | 双端升级到同版本，`p2pc version --json` 核对 |
| `device_revoked` | 对端处于设备表撤销墓碑 | `p2pc devices remove` 后双方重新 `--trust` |
| `device_store_error` | 设备表/索引存储损坏、高版本或权限错误 | `p2pc devices list --json` 检查/修复或移走坏文件 |
| `pair_code_invalid` | 配对码不存在/过期/被拒/已用 | 让对方重新亮码（5 分钟有效、一次性） |
| `peer_not_found` | 注册中心解析不到口令 | 核对口令/注册中心（`p2pc doctor --json`）；确认发送方已公告 |
| `proxy_invalid` | `PB_P2P_PROXY` 语法非法 | 修正为 `socks5://` 或 `http://`，或留空直连 |
| `text_message_invalid` | 文本超限/非法 UTF-8/被拒收 | ≤64KiB UTF-8；大内容用文件发送；启用接受门 |
| `no_files` | 发送过滤后无文件 | 检查路径与 `--exclude`/`--exclude-file` |
| `timeout` | 网络/注册中心/控制面等待超时 | `p2pc doctor --json`；可加 `--no-punch` 走中继 |
| `command_failed` | 其它运行时失败 | 读 `msg` / stderr 重试或排查 |

## 症状 → 排查路径

| 症状 | 第一步 | 日志看点 |
|---|---|---|
| 连不上（信道接入/解析失败） | `p2pc doctor` 看 `registry` | `✗ registry` 行直接给错因；裸域名报「无法解析」=DNS 不通；多源时开 debug 看 `∴ 注册中心链(HRW 序)`——两端必须同表同序才汇聚同一节点 |
| 亮码后一直等对方 | 两端各开 `--log-level debug` | 本端 `∴ 信道已接入,等待对方上线` = 服务端已收妥、**差对端**（对方没亮码/口令不一致/对方连不上）；服务端 `信令进入等待配对` 同证 |
| 对方说「信令被拒」 | 看 **p2pd** 日志（Warn 缺省可见） | `信令拒绝:*`：`hello 缺失或非法`(客户端版本/网络)、`node_id 非法`、`签名校验失败`、`时间戳过期(时钟漂移?)`、`节点未注册或租约已过期`、`接入凭据重放`；占用类 `信令拒绝:配额或占用 reason=…` |
| 走不了直连（慢、绕中继） | `p2pc doctor` 看 `reflector` | `∴ 候选交换完成 own_pub4=0 …` = 没拿到公网候选；`∴ 单族打洞失败 fam=v4/v6 err=… targets_public=false` 区分「对端候选缺」vs「NAT 不可达」；服务端查 `reflector.enabled` 与 UDP 出站 |
| 回退不到中继 / 中继连不上 | `p2pc doctor` 看 `relay` | `∴ 中继地址发现 addr=… pool=[…] source=registry /health relay_pool`——拨哪个、池里几个；未显式 `--relay` 时要求 `/health` 下发 `relay_pool`（缺失会明确报错）；池>1 时拨号失败**顺延**，doctor 报「中继池 N 个…顺延命中」；服务端 `中继拒绝:*`：`单 IP 并发达上限`/`等待配对槽已满`/`活动信道已达上限` |
| 版本不兼容 | 升级较旧一端 | 报错 `传输协议版本不兼容: 本端 vN,对端 vM——请升级较旧的一端` |
| 传输中途断 | 两端 debug + p2pd 日志 | 服务端 `∴ 中继管道结束 reason=…`：`空闲或生命周期超时`（**4min 空闲**——2026-12-13 F1 拍板自 2min 抬升，须覆盖控制面 180s 预算/30min 上限）、`对端断开`（网络中断）、`进程停机`；`信令断开:非 data 帧/帧超限` = 协议违规（客户端 bug）；`信令对端离开` / `信令会话超时回收`。**换算口径**：30min 上限在缺省 10Mbps 下 ≈ **2.25GB/会话**——更大文件走中继会在 30min 处被断，靠断点续传续传（出处与处置见 `docs/KEEPALIVE-AUDIT.md` §4 F2） |
| 打洞慢 / CI 偶发打洞失败 | 两端 debug | `打洞成功 fam=… elapsed=… budget=…` 读耗时；`单族打洞失败` 读单族死因；`∴ 中继等待超时清扫 reaped=…` 看服务端等待槽压力 |
| registry 全挂、但同网段想配对（p2p#88 本地发现） | 两端 `--log-level debug` | 发送侧 `registry 公告失败,转本地发现（beacon）兜底`；接收侧 `注册中心均不可达,转本地发现（beacon）兜底`。卡住看：`LAN 未发现对端（beacon 窗口内无匹配盲值）` = 两端口令不一致 / beacon 端口被挡（`PB_P2P_BEACON_PORT`，缺省 41027/udp）；`LAN 拨入 … 拒绝` = 对方临时 TCP 端口不可达（主机防火墙）；`LAN 配对门连败` = 有人反复占位。**注意**：registry 可达但口令敲错仍走原快速报错（`解析: 全部注册中心均无该口令`），不会进兜底 |
| 传输卡住不动（双方都没报错） | 两端 debug，看双方走的承载路径 | 控制面等待（manifest / meta / fileAck / final）**现在有 180s 上限**，超时即报 `manifest 接收: … i/o timeout` 这类明确错误，不会再无限期挂着。仍挂 ⇒ 读「传输挂死：承载路径不一致」一节 |
| 配置不生效 | p2pd 启动日志 | 未识别键 → `未识别的配置键(将忽略,检查拼写): …`；`log.level` 非法**启动即拒**；启动 JSON 行 `log_level=…` 确认生效值。配置四方对账测试（setDefaults↔knownKeys↔结构体↔Load 实读）守「死配置」回归 |
| 同步漏文件 / 被排除 | 查看同步根目录 `.p2pignore` | 规则语法：无 `/` 按 basename 任意深度、含 `/` 或前导 `/` 按根相对路径、尾随 `/` 仅目录、`#` 注释；`.p2pignore` 自身不同步；被新忽略的既有文件会墓碑化（两端删除传播） |
| 持续同步静默失联（`sync_error`「全部注册中心均未找到对端公告」/ 公告侧等到超时，口令/网络都对，配对明明成功过） | 两端 `p2pc doctor` 看 `identity` | rendezvous code 绑定双方 node_id——任一端 node.key 未持久化（容器重启后 cache 层丢失；或配对进程与长驻 runner `--key` 用法不一致，**不带 `--key` 的每次调用都铸造新身份**）即分叉，双侧各挂在等待里。v0.48+ 错误文案自带「身份已轮换」提示；修法：两端持久化 node.key（显式 `--devices`/`PB_P2P_DEVICES_FILE` 时 key 缺省同目录，v0.48+）、全部命令统一同一 `--key`/`--devices`，身份已轮换的两端重新 `--trust` 配对 |
| 同步流量未压缩 | 两端 `p2pc version --json` 与 `done` 字段 | 双方均须支持 `block_compress` 协商（v0.41+）；旧端自动原始帧回退不报错；`wire_bytes_received/wire_bytes_served` < `bytes_*` 即压缩生效（小文件/不可压缩数据不压缩） |
| Windows 接收报「Windows 兼容」/文件名非法 | 源文件/同步条目名 | Windows 目标拒绝 `:`（NTFS ADS）、`<>"|?*`、结尾点/空格、保留设备名（CON/PRN/AUX/NUL/COM1-9/LPT1-9/CONIN$/CONOUT$ 含带扩展名）；改名后重传 |
| p2pc-web 直下预览不显示/被下载 | 浏览器地址 `?inline=1` / `?thumb=1` | 仅白名单媒体（图片/音视频/PDF）可内联预览，HTML/SVG/XML/JS 永远强制附件下载；`?thumb=1&w=` 仅 jpeg/png/gif 服务端缩略，其它图片回退原图；检查 CSP/安全头是否被反代改写 |
| p2pc-web 收件链接打开 404/上传被拒 | 链接是否已用/过期（15 分钟一次性）与 `--out` 权限 | 成功投递后链接立即失效；失败（空文件/超限/超文件数）会归还链接可重试，过期需回主机页重新生成；上传页 POST 需带 `X-P2PC-Inbox` 头（页面自动带）且拒绝跨站请求 |
| p2pc-web 上传/分享/收件报「磁盘剩余空间不足」(HTTP 507) | 接收目录所在卷剩余空间 | 上传前按 Content-Length 预留 64MiB；清理 `--out` 所在卷或换目录；收件链接失败不消耗可重试；未知 Content-Length 不阻断 |
| p2pc-web 上传大文件失败/占满 `/tmp` | `--out` 目录权限与剩余空间 | v0.44+ 暂存落在 `out/.p2pcweb-tmp`（同盘）；旧行为写系统临时目录。确认 `--out` 所在卷可写且空间充足；陈旧暂存启动自动清理 24h 前项 |
| `devices audit --verify` 判 torn_tail / doctor `audit` 项 warn（审计事件曾停止落盘） | 见下方「audit verify fail 处置表」 | 尾部撕裂（存储层尾部数据页丢失，NUL/半行残段）可自愈；broken_chain 必须人工介入 |


## audit verify fail 处置表（#170）

`p2pc devices audit --verify --json` 的 `status` 字段分三级处置：

| status | 含义 | 处置 |
|---|---|---|
| `ok` | 哈希链完整 | 无需动作 |
| `torn_tail` | **尾部撕裂**：最后一条完整行之后有无结尾换行的未提交残段（实测形态：存储层「大小已延展、数据页未落」，残段多为 NUL；rpi+local-path 等延迟分配存储可复现）。残段从未提交哈希，不在链内 | **v0.48.1+ 自动自愈**：下次 `AppendAudit` 续链前把撕裂字节原样移存 `audit.log.torn-<UTC时间戳>`（0600 留证）并截断到最后一完整行，Warn 一条后正常续链。旧版本可手工照做（soak 实操：备份原文件 → `truncate -s <最后完整行末>` → `--verify` 应 `ok`）。doctor `audit` 项对该状态降级为 warn（可自愈），`devices audit --verify` 人读输出为 `⚠`（不判红） |
| `broken_chain` | **链中破坏**：完整行之间 JSON 非法/未入链行/哈希断链（篡改或删行） | **绝不自愈**（防掩盖篡改）：备份原文件后人工核查（对比 `.torn-*`/备份、核对事件时间线）；确认非篡改后按旧版本手工口径截断到断点前，或整档废弃重建（新链从创世锚起）。`devices audit --verify` 人读输出 `✗` 并 exit 1 |

判定口径：JSONL 纪律是单次 `write(line+'\n')`——文件不以 `'\n'` 结尾 ⇒ 末段未提交（torn_tail）；完整行之间的任何破损都是 broken_chain。撕裂即使碰巧是「完整 JSON 缺尾换行」也按未提交处理（与 AppendAudit 自愈口径一致）。

## 传输挂死：承载路径不一致

### 现象

- 双方都不报错，传输**无限期卡住**（不返回、也不超时）。
- 观察到的栈（2026-12-11 实录，`internal/client` 整包 `-race` 跑 7 次有 2 次复现，
  每次卡到测试 4 分钟超时）：
  - 发送侧：`establish` → `listenFirst`（等接收方拨入）
  - 接收侧：`recvAll` → `ctrl.ReadMsg()`（等 manifest 帧）
- 另一条可查的证据（更直白）：开 `PB_P2P_TEST_LOG=1` 跑测试，在日志里搜
  `会话回退中继 reason=` —— 同一会话出现**两个不同的 reason**
  （一侧 `punch_failed`、另一侧 `direct_failed`）即路径判定不一致，
  原文摘录见下一节。

### 根因（已直接实证）

**承载路径（直连 / 中继）的选择是两侧各自独立决策，没有协商机制。**

两侧各自判断「打洞是否通」「中继是否可达」，结果不一致时：

- 一侧判定走**直连** ⇒ 发送侧 `listenFirst` 等接收方拨入；
- 另一侧判定走**中继** ⇒ 已拿到中继承载，等对端的 manifest。

⇒ 双方读写**不同的承载**，永远对不上。这是协议级缺陷，**根治需要承载路径
协商**（两侧显式交换所选路径并对齐），属架构改动，未在本轮实施。

**实证日志**（2026-12-11 取证复现到的**同一会话**片段，原文摘录）：

```
03:30:27 WARN 打洞失败(双族均未通) elapsed=1.54ms budget=1ms      ← 发送侧
03:30:27 INFO 会话回退中继 reason=punch_failed                       ← 发送侧判中继
03:30:27 INFO 打洞成功 fam=v4 elapsed=441µs budget=1ms               ← 接收侧判直连（与发送侧相反）
03:30:27 INFO quic 交接开始 role=receiver-dial budget=5.001s         ← 接收侧等对端拨入
03:30:27 INFO 传输通道建立 via=relay(后台升级中)                     ← 发送侧已走中继 ⇒ 不会拨入
03:30:32 WARN quic 拨号失败(对端未在预算内监听/无响应) waited=5.010s
03:30:32 WARN 快打洞成功但直连建立失败,落中继+后台升级
03:30:32 INFO 会话回退中继 reason=direct_failed                      ← 接收侧等满预算才回退
```

⇒ 发送侧「punch 失败 ⇒ 走中继」与接收侧「punch 成功 ⇒ 等对端拨入」**互斥**：
发送侧既已在中继上，就**永远不会去拨**接收侧的直连监听 ⇒ 接收侧必然等满 5s 预算
才回退。慢机/高负载下这段等待与对端其他等待叠加 ⇒ 表现为挂死。与早前 goroutine dump
的栈（发送侧停在 `listenFirst`、接收侧停在 `recvAll` 等 manifest）完全吻合。

同族的已知错位：双栈下发送侧双族监听竞速、接收侧只拨一次（p2p#33 根因①）。

**注意**：这**只是症状被止血**（控制面等待有界）。根因侧已加**对称兜底**
（2026-12-12，承载路径协商 S1）：发送侧快打洞失败时先 listen 兜底，接住
「对端 punch 成功并拨号我」的情形 ⇒ 双方不再一条直连一条中继。
**根治（路径协商）仍未实施** —— 详见设计稿。

**根治方案与分阶段实施计划**见 [《承载路径协商设计稿》](./CARRIER-PATH-NEGOTIATION.md)：
含两个候选方案（punch 结果交换 / 对称兜底）、判据设计、影响面与真机验证要求。

### 本轮止血（2026-12-11）

**控制面**帧等待（manifest / meta / fileAck / final / MsgSwap）改为**有界读**：
`wire.Conn.ReadMsgWithDeadline(budget)`，预算 `ctrlWaitBudget` = 60s。

- 底层 rw 若支持读截止（`*net.TCPConn` / `quic.Stream` 都支持）⇒ 设截止后读、
  **读后清除**（否则后续数据面长读会被误杀）；
- 底层不支持（如测试的内存管道）⇒ 退化为既有无界读，行为不变。

⇒ 挂死从「永久阻塞」变成「**有明确超时的失败**」：`manifest 接收: … i/o timeout`。

**数据面**（chunk / segment）**不设上限**：大文件传输可能持续很久，套固定
deadline 会误杀正常传输。

### 判据

`internal/wire/deadline_test.go` 三条：

1. 有界读在对端不回应时**按预算返回**（不是永久阻塞，也不是立刻失败）；
2. `d<=0` 退化为无界读（既有语义不变）；
3. 有界读结束后**清除**读截止，后续慢速读不被误杀。

负对照：把实现换成裸 `ReadMsg` ⇒ 判据 1 挂死（测试超时 panic）。

### 仍会挂的情形

承载路径不一致的**协议级根因未根治**：本次只是让失败可见、可诊断、不再无限期占用
进程。若两端仍卡在承载选择上，需要在会话建立阶段引入路径协商。

## debug 面清单（开了能看到什么）

客户端（p2pc / p2pc-web，`--log-level debug`）：

- `协议版本协商通过 proto=…`
- `注册中心链(HRW 序) chain=… n=…`（多源 failover 分片）
- `中继地址发现 addr/pool/source/registry`（`addr`=优先级头名；`pool` 仅池>1 时有顺延意义，均为本端基础设施地址，非对端候选——不触隐私红线）
- `解析未命中,窗口内重试 base/attempt/err`（含 `注册中心解析未命中,顺延下一节点` 的 Warn）
- `429 限流,按服务端建议退避 hint=…`（服务端 429 带 `Retry-After`，客户端采信为退避间隔）
- `候选交换完成 own_* / peer_*`（只记计数/布尔，**不记地址**——隐私红线）
- `信道已接入,等待对方上线 registry/timeout`
- `单族打洞失败 fam/err/targets_public/targets_lan`

服务端（p2pd，拒绝类为 Warn 缺省可见；其余 debug）：

- 信令：`信令拒绝:*`、`信令配对成功`、`信令进入等待配对`、`信令对端离开`、`信令会话超时回收`、`信令断开:*`
- 中继：`中继配对成功`、`中继拒绝:*`、`中继进入等待配对`、`中继管道结束 reason=…`、`中继等待超时清扫`
- 反射器：非超时读错误落 Error（`p2p#39`，不许静默停摆）
- 优雅停机（core/lifecycle 相位制，Info 恒可见）：`stopped accepting new requests` →
  `resource closed`（http 排水）→ 停机快照（PhaseFinal，HTTP 排水**之后**拍最终态）→
  `shutdown completed`；`resource close failed resource=…` = 该资源关闭超时/失败

## 安全红线（改日志前先读）

- 中继 bearer token（64-hex）**永不落日志**
- `code_hash` 只记前 8 位（`hash8`）
- 候选只记计数/布尔，不记地址；对端 IP 仅服务端自身访问日志可见

## 环境速查

| 变量 / 配置键 | 作用 | 缺省 |
|---|---|---|
| `PB_P2P_LOG_LEVEL` | 三端共用日志级别 `debug\|info\|warn\|error` | `info` |
| `p2pd` `log.level` | 服务端日志级别（同上；非法启动拒） | `info` |
| `PB_P2P_REGISTRIES` | 额外注册中心（逗号分隔，多源 failover） | — |
| `PB_P2P_CODE` | `recv -` 读口令（argv 不留码） | — |
| `PB_P2P_DEVICES_FILE` | 持久设备表路径；显式时 node.key 亦缺省同目录（身份随状态走） | 随 `--key` 目录 `devices.json` |

相关：快速用法见 [README](../README.md)；自建节点运营见 [PUBLIC-NODES.md](./PUBLIC-NODES.md)。
