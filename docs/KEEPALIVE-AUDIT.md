# 保活/公告纪律核查报告（p2p#91）

> 口径：**「NAT 映射不失活」**——保活/续期/清扫的节奏必须快于「链路自己以为还活着」的
> 衰退速度。参照 Syncthing 的保活纪律（BEP PING 90s / Reannounce-After / 429 节流语义）。
> 日期：2026-12-12 ｜ 源码基线：p2p main `dcdb6dc`（v0.15.0 后）｜ 本版为 **#107 与
> #109 合并稿**（#107 交付 NAT 口径与跨层守卫，#109 补三处跨层/常量发现与双源默认值对账）。
> 范围：`docs/`、守卫测试、以及**值逐字不变**的常量提取（`transport.go`/`client.go`）。

## 0. 一句话结论

五层的保活口径**逐层核对后基本都已落地**（多数是前几轮修掉的）；本轮新增的产出是
**把跨层口径钉成机器断言**（此前只有 config 层的单层不变量断言）。

**发现 1 处真实缺口**：客户端**无周期续租**（节点租约一次性注册 TTL=1h）——但经核对，
它属**应用层租约语义**（节点在目录里的有效期），**不是** NAT 保活缺口（NAT 保活由
信令 WS 的 ping 20s 与 QUIC keepalive 15s 承担）。已在报告中标明语义边界（§2）。

**发现 1 处判据补强**：原 config 层只断言「ping < idle」（p2p#38 家族），**未覆盖**
「ping 必须小于 NAT 映射超时下界」——ping 调到 40s 时 config 层仍绿，但 WS 的 TCP
映射会先失效 ⇒ 静默劣化。已补跨层断言（§3.1）。

**另发现 3 处跨层/常量缺口（#109 增量，§4）**：

- **F1（中）** 中继 idle 2min < 控制面预算 180s ⇒ **中继路径的人工授权窗口只有直连的一半**（120s vs 180s）；
- **F2（低）** 中继 30min 生命周期 × 10Mbps ≈ **2.25GB 单会话体积上限**，超限靠断点续传恢复，体积换算未入文档；
- **F3（中）** 配对窗口三常量 15min(公告)/10min(信道等待)/5min(未配对 janitor) **实际生效 = 5min**，`channelJoinWait` 的 10min 是死配置。

F1/F3 涉及缺省值变更，**本单原只报告不改**——**2026-12-13 已拍板修复**：
F1 中继 idle 2min→**4min**、F3 unpaired_ttl 5min→**10min**（随行判据
`internal/client/keepalive_budget_test.go` 两条，处置详见 §4）。

## 1. 逐层核查表

| 层 | 现状值（实测，附出处） | 口径要求 | 结论 |
|---|---|---|---|
| wire/QUIC | keep-alive **15s**（`internal/client/transport.go`，已提取 `quicKeepAlivePeriod`）、MaxIdleTimeout **60s**（`quicMaxIdleTimeout`） | 保活间隔 < NAT UDP 映射超时下界（常见 30–120s）；keepalive < MaxIdleTimeout（quic-go 语义，否则 PING 永不触发） | ✅ 15s < 30s 下界且 < 60s，两半口径均满足（§3 断言各钉一半） |
| 信令 WS | ping **20s**（缺省 `config.go:216`，配置 `configs/config.yaml:51`）、idle **120s**（`config.yaml:47`）、write_wait **10s**（`config.yaml:52`） | ① ping < idle（否则读截止先于 ping ⇒ 连接被误杀）② ping < NAT 映射下界（否则 WS 的 TCP 映射先失效） | ✅ ① 20s < 120s（**已有机械断言**：`config_test.go:142` + `signaling/hub_guard_test.go`）② 20s < 30s ✅（#107 补断言） |
| 中继 | 空闲 **4min**（`internal/relay/relay.go:42`，2026-12-13 F1 拍板自 2min 抬升）、生命周期 **30min**（`relay.go:43`），p2p#49 已实现且有级联清除测试（`mailbox_test.go:220`） | 空闲/生命周期须覆盖同步与长传输场景；空闲是「无字节即关」 | ✅ **F1 已修（2026-12-13）**：4min=240s > 控制面预算 `ctrlWaitBudget=180s`（`transfer.go:84`），中继路径人工授权窗口不再被先截断，判据 `client/keepalive_budget_test.go`。⚠️ F2 仍在：30min 生命周期 × 10Mbps ≈ 2.25GB 体积上限（§4） |
| registry 租约 | min/max TTL **5m/24h**（`configs/config.yaml:30-31`）；客户端注册 TTL **1h**（`client.go:229`）；**过期判定双保险**：读路径 `store.Expired`（`store.go:45`）+ **Sweep 物理回收，周期 30s**（`cmd/p2pd/main.go:33,118`） | TTL / 心跳周期 / Sweep 周期三者构成的失联窗口须可解释 | ⚠️ **Sweep 存在且有生产调用点** ⇒ 物理回收滞后 ≤30s ✅；**但客户端无周期续租** ⇒ 节点在注册后 1h 自然过期（应用层语义，非 NAT 保活问题，见 §2；>1h 信令重连会撞过期，记为 F4 前置提醒） |
| 重公告 | registry 侧 429 **带 Retry-After**（`server/ratelimit_retryafter_test.go:12`）；客户端**端到端采信**（`client/client.go:269`）且有测试锁定（`client/resolve_retryafter_test.go:11`） | 客户端不得超频；退避须守服务端 Retry-After | ✅ 已有端到端测试锁定。**F3 已修（2026-12-13）**：公告 15min(`announceTTL`) / 信道等待 10min(`channelJoinWait`) / 未配对 janitor **10min**(`signaling.unpaired_ttl`，自 5min 抬升)——实际生效 = 10min，层级 15≥10=10 自洽，判据 `client/keepalive_budget_test.go` |

## 2. 「客户端无周期续租」的语义澄清（不算 NAT 缺口）

实测：客户端只在建立会话时注册一次（`client.go:229`，TTL=1h），无 heartbeat/renew 循环。

**为何不判为缺口**：节点租约是**应用层**语义（节点在注册中心目录里的有效期），
与 NAT 映射保活是两件事——NAT 保活由**信令 WS 的 ping（20s）**与 **QUIC keepalive（15s）**承担，
两者都与节点租约无关。节点 1h 后从目录消失符合「公告/节点是短租约对象」的设计。
长驻 `mailbox` Watcher 已有心跳续租（`invite.go:174-187`），覆盖常驻场景。

**但语义未写清**：仓内文档未显式说明「节点租约无续租 ⇒ 1h 后自动摘除」，
容易被误读成「注册了就能长期在目录里」⇒ 建议后续在 `docs/PRODUCT.md` 的注册中心
一节补一句（**属文档澄清，不改行为**）。

**F4 前置提醒（#109）**：将来若做「信令长驻/断线重连」（hello 重验租约的路径），
必须先补周期续租——否则 >1h 的进程重连会被 `4003 节点未注册或租约已过期` 拒之门外。
现状无此路径（信令通道候选交换后即关、升级复用同通道），故仅为未来工作登记。

## 3. 本轮新增的守卫（把口径钉成断言）

### 3.1 NAT/跨层口径（`internal/client/keepalive_audit_test.go`，#107）

1. `TestQUICKeepAliveBeatsNATMapping` —— QUIC keep-alive < NAT 映射超时下界（30s）。
2. `TestSignalingPingBeatsIdleTimeout` —— 信令 ping 同时满足 < idle **且** < NAT 映射下界。

**为什么必须新增**（与既有判据互补，不是重复）：

- 既有 config 层断言只覆盖「ping < idle」（p2p#38 家族）⇒ **ping = 40s 时它仍绿**
  （40s < 120s），但 40s > NAT 下界 30s ⇒ WS 的 TCP 映射先于 ping 失效 ⇒ 静默劣化。
- 本判据覆盖的正是这段区间 ⇒ 两层判据**互补**，缺一不可。

**负对照（实跑）**：

- keep-alive 改 60s ⇒ 守卫红（`未小于 NAT 映射超时下界 30s`）；
- ping 改 40s（仍 < idle ⇒ config 层断言仍绿）⇒ 本守卫红 ⇒ 证明补的是 config 层覆盖不到的区间；
- 还原 ⇒ 绿。

### 3.2 quic-go 语义半边 + 配对时序（`quic_keepalive_test.go`、`keepalive_invariants_test.go`，#109）

3. `TestQUICKeepAliveInvariants` —— `quicKeepAlivePeriod < quicMaxIdleTimeout`：quic-go 语义下
   keepalive ≥ MaxIdleTimeout 则 PING 永不触发（连接先被 idle 杀死），保活形同虚设。
   **与 3.1 分工**：3.1 钉「keepalive 别调大（≥30s）」，本条钉「MaxIdleTimeout 别调小（≤keepalive）」——
   两个方向各一条，缺一不可（MaxIdleTimeout 降到 10s 时只有本条会红）。
   注：常量已提取为 `quicKeepAlivePeriod`/`quicMaxIdleTimeout`（值与历史字面量逐字一致），
   本测试直接引用符号，**杜绝字面量漂移**。
4. `TestAnnounceOutlivesChannelWait` —— `announceTTL ≥ channelJoinWait`：公告先于等待窗过期
   则接收方 resolve 落空、发送方白等，配对必然失败。当前 15min ≥ 10min；5min 余量同时覆盖
   「失败路径保留公告等 supervisor 重派」的设计（`Send` 注释）。
   **注意**：本断言只钉两常量的相对关系；**实际生效窗口是三者最小值（F3）**，见 §4。

### 3.3 双源默认值对账（`config/keepalive_alignment_test.go`、`relay/keepalive_alignment_test.go`，#109）

同一组默认值在 **config.setDefaults（p2pd 生产路径）** 与 **库内 DefaultConfig/包常量（程序化构造路径）**
各写一遍，漂移即 p2p#38 同款「零告警死配置」——validate 用一套值放行、运行时跑另一套值。

5. `TestSignalingDefaultsMatchLibraryDefaults` —— 信令 6 时长 + 4 整数字段双源逐项对账
   （负对照：任一侧单改 ⇒ 红）。
6. `TestSignalingDefaultPingBelowIdle` —— 出厂默认本身 `ping ∈ (0, idle)`（防「只改 setDefaults
   不跑 validate」的嵌入构造路径拿到违例默认）。
7. `TestConfigDefaultsMatchRelayDefaults` —— 中继 3 时长 + 3 整数双源对账，外加
   **带宽折算 ≥ 限速下限**（`mbps×1e6/8 ≥ minBytesPerSec`，否则配置意图被静默钳制）。

**负对照（实跑）**：config 侧 `signaling.ping_period` 默认单改 30s ⇒ 用例 5 红；
`relay.go` 的 `idleTimeout` 单改 3min ⇒ 用例 7 红；还原 ⇒ 绿。

### 3.4 F1/F3 跨包预算判据（`internal/client/keepalive_budget_test.go`，2026-12-13 拍板随行）

双源对账（§3.3）只钉「两处同值」——两处**一起改错**仍绿。本组钉值本身必须满足的跨包关系：

8. `TestRelayIdleCoversCtrlWaitBudget` —— `relay.idle_timeout > ctrlWaitBudget(180s)`（F1 判据；
   负对照：idle 回退 2min ⇒ 红）。
9. `TestUnpairedTTLCoversChannelJoinWait` —— `signaling.unpaired_ttl ≥ channelJoinWait(10min)`
   且 `announceTTL ≥ unpaired_ttl`（F3 层级判据；负对照：unpaired 回退 5min ⇒ 红）。

## 4. 发现与处置（#109 增量；F1/F3 已于 2026-12-13 拍板修复，本节保留原始发现）

### F1（中）中继 idle 2min < 控制面预算 180s ⇒ 中继路径授权窗口只有直连的一半 —— ✅ 已修（2026-12-13 拍板）

- **链路**：manifest → 接收端**逐文件授权（人工停顿，双方无字节）** → `MsgAccept`。
- **直连路径**：QUIC keepalive 15s 撑着，发送端 `ReadMsgWithDeadline(180s)`（`transfer.go:84`）等满 3 分钟。
- **中继路径（修复前）**：`relay.idleTimeout=2min` 先到 ⇒ 管道被关（`TROUBLESHOOTING.md:36` 原记「2min 空闲」），
  发送端在第 120s 收到连接关闭——**授权窗口实际只有 2 分钟，180s 预算是死数字**。
- **不挂死**（有界失败、断点续传可恢复），但**同一用户两条路径待遇不同**。
- **处置（2026-12-13 拍板=选项 a）**：缺省抬到 **4min**（240s，>180s 留 60s 余量）——
  `relay.go` 包常量 + `config.setDefaults` 双源同改（双源对账用例 7 钉住），
  判据 `TestRelayIdleCoversCtrlWaitBudget` 钉「> ctrlWaitBudget」；
  `TROUBLESHOOTING.md:36` 同步改「4min 空闲」。`PB_P2P_RELAY_IDLE_TIMEOUT` 运营覆盖通道不变。

### F2（低）中继 30min 生命周期 × 10Mbps ≈ 2.25GB 单会话体积上限

- 30min × 10Mbps/8 = 2.25GB：**默认配置下超过约 2.25GB 的文件走中继必在 30min 处被断**
  （`maxLifetime` 不因流量顺延），靠断点续传 + 重派恢复。
- `TROUBLESHOOTING.md:36` 已记「30min 上限」，但**体积换算未写**——用户不知道 10GB 文件要断 4 次。
- **处置**：本报告补记换算；文档补句随后续文档 PR。不改代码（30min 是 p2p#49 资源治理拍板值）。

### F3（中）配对窗口三常量不一致：15min / 10min / 5min，实际生效 = 5min —— ✅ 已修（2026-12-13 拍板）

| 常量 | 修复前 | 修复后 | 出处 |
|---|---|---|---|
| `announceTTL`（公告寿命） | 15min | 15min（不变） | `client.go` setupNodeAnnounce（已提取常量） |
| `channelJoinWait`（发送/接收方信道等待） | 10min | 10min（不变） | `client.go` sendChannel/receiveFrom（已提取常量） |
| `signaling.unpaired_ttl`（**未配对会话 janitor 回收**） | 5min | **10min** | `config.go` setDefaults → `signaling.go` DefaultConfig |

- **修复前**：实际有效配对窗口 = 最小者 = 5min——第 5 分钟 janitor 广播「会话超时」杀掉未配对会话，
  `channelJoinWait` 的 10min 是**死配置**（永远等不到就先被服务端杀）；三个常量语义倒挂。
- **处置（2026-12-13 拍板=选项 b）**：`unpaired_ttl` 抬到 **10min** 真给 10min 窗口——
  双源同改（`config.setDefaults` + `signaling.DefaultConfig`，对账用例 5 钉住）；
  约束仍满足：≤ `session_ttl` 10min（归一上限）、≥ `pairing.code_ttl` 5min（码过期前信道还在）。
  判据 `TestUnpairedTTLCoversChannelJoinWait` 钉「≥ channelJoinWait 且 announceTTL ≥ 之」。

### F4（前置提醒）见 §2——未来做信令长驻/重连时必须先补节点续租。

## 5. 出处

- **Syncthing 规范**（`syncthing/docs` `specs/`，2026-12-10 拉取）：`bep-v1.rst`（PING 90s/消息类型）、
  `globaldisco-v3.rst`（Reannounce-After/429 节流）、`localdisco-v4.rst`（30–60s 公告）、
  `relay-v1.rst`（不透明管道）。
- **本仓**：`docs/PRODUCT.md`（维护模式/冻结区）、`docs/TROUBLESHOOTING.md:36`（4min/30min 排障口径，
  F1 修复后）、`internal/{client,relay,signaling,registry,config}` 源码（file:line 见各节）。
- **关联单**：p2p#91（本单）、p2p#38（信令不变量）、p2p#46（janitor 短 TTL）、p2p#49（中继治理）、
  p2p#39（反射器静默停摆）、**p2p#98/#99**（控制面 180s 有界预算——F1 的分母出处，其值本报告只引用不重复计功）。

---

*核查完毕。**F1/F3 已于 2026-12-13 拍板修复**（idle 2→4min、unpaired_ttl 5→10min，判据 §3.4）；
F2 已随 #111 补入 TROUBLESHOOTING 换算句；F4 为未来工作前置提醒。*
