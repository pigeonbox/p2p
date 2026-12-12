# 保活/公告纪律核查报告（p2p#91）

> 口径：**「NAT 映射不失活」**——保活/续期/清扫的节奏必须快于「链路自己以为还活着」的
> 衰退速度。参照 Syncthing 的保活纪律（BEP PING 90s / Reannounce-After / 429 节流语义）。
> 日期：2026-12-12 ｜ 源码基线：p2p main `6ad64b8`（v0.15.0）｜ 报告只动 `docs/` 与守卫测试。

## 0. 一句话结论

五层的保活口径**逐层核对后基本都已落地**（多数是前几轮修掉的）；本轮新增的产出是
**把跨层口径钉成机器断言**（此前只有 config 层的单层不变量断言）。

**发现 1 处真实缺口**：客户端**无周期续租**（节点租约一次性注册 TTL=1h）——但经核对，
它属**应用层租约语义**（节点在目录里的有效期），**不是** NAT 保活缺口（NAT 保活由
信令 WS 的 ping 20s 与 QUIC keepalive 15s 承担）。已在报告中标明语义边界。

**发现 1 处判据补强**：原 config 层只断言「ping < idle」（p2p#38 家族），**未覆盖**
「ping 必须小于 NAT 映射超时下界」——ping 调到 40s 时 config 层仍绿，但 WS 的 TCP
映射会先失效 ⇒ 静默劣化。本轮补了跨层断言（见 §3）。

## 1. 逐层核查表

| 层 | 现状值（实测，附出处） | 口径要求 | 结论 |
|---|---|---|---|
| wire/QUIC | keep-alive **15s**（`internal/client/transport.go:183`） | 保活间隔 < NAT UDP 映射超时下界（常见 30–120s） | ✅ 15s < 30s 下界，映射不会先于我们失效 |
| 信令 WS | ping **20s**（缺省 `config.go:216`，配置 `configs/config.yaml:51`）、idle **120s**（`config.yaml:47`）、write_wait **10s**（`config.yaml:52`） | ① ping < idle（否则读截止先于 ping ⇒ 连接被误杀）② ping < NAT 映射下界（否则 WS 的 TCP 映射先失效） | ✅ ① 20s < 120s（**已有机械断言**：`config_test.go:142` + `signaling/hub_guard_test.go`）② 20s < 30s ✅（本轮补断言） |
| 中继 | 空闲 **2min**（`internal/relay/relay.go:42`）、生命周期 **30min**（`relay.go:43`），p2p#49 已实现且有级联清除测试（`mailbox_test.go:220`） | 空闲/生命周期须覆盖同步与长传输场景；空闲是「无字节即关」 | ✅ 大文件传输持续有字节流 ⇒ 不触发空闲关；30min 生命周期覆盖长传输。**口径边界**：纯静默的长连接（双方均无字节）>2min 会被关 |
| registry 租约 | min/max TTL **5m/24h**（`configs/config.yaml:30-31`）；客户端注册 TTL **1h**（`client.go:229`）；**过期判定双保险**：读路径 `store.Expired`（`store.go:45`）+ **Sweep 物理回收，周期 30s**（`cmd/p2pd/main.go:33,118`） | TTL / 心跳周期 / Sweep 周期三者构成的失联窗口须可解释 | ⚠️ **Sweep 存在且有生产调用点**（`main.go:118` 的 sweep-loop）⇒ 物理回收滞后 ≤30s ✅；**但客户端无周期续租** ⇒ 节点在注册后 1h 自然过期（应用层语义，非 NAT 保活问题，见 §2） |
| 重公告 | registry 侧 429 **带 Retry-After**（`server/ratelimit_retryafter_test.go:12`）；客户端**端到端采信**（`client/client.go:269`）且有测试锁定（`client/resolve_retryafter_test.go:11`） | 客户端不得超频；退避须守服务端 Retry-After | ✅ 已有端到端测试锁定 |

## 2. 「客户端无周期续租」的语义澄清（不算 NAT 缺口）

实测：客户端只在建立会话时注册一次（`client.go:229`，TTL=1h），无 heartbeat/renew 循环。

**为何不判为缺口**：节点租约是**应用层**语义（节点在注册中心目录里的有效期），
与 NAT 映射保活是两件事——NAT 保活由**信令 WS 的 ping（20s）**与 **QUIC keepalive（15s）**承担，
两者都与节点租约无关。节点 1h 后从目录消失符合「公告/节点是短租约对象」的设计。

**但语义未写清**：仓内文档未显式说明「节点租约无续租 ⇒ 1h 后自动摘除」，
容易被误读成「注册了就能长期在目录里」⇒ 建议后续在 `docs/PRODUCT.md` 的注册中心
一节补一句（**属文档澄清，不改行为**）。

## 3. 本轮新增的守卫（把口径钉成断言）

`internal/client/keepalive_audit_test.go` 两条：

1. `TestQUICKeepAliveBeatsNATMapping` —— QUIC keep-alive < NAT 映射超时下界（30s）。
2. `TestSignalingPingBeatsIdleTimeout` —— 信令 ping 同时满足 < idle **且** < NAT 映射下界。

**为什么必须新增**（与既有判据互补，不是重复）：

- 既有 config 层断言只覆盖「ping < idle」（p2p#38 家族）⇒ **ping = 40s 时它仍绿**
  （40s < 120s），但 40s > NAT 下界 30s ⇒ WS 的 TCP 映射先于 ping 失效 ⇒ 静默劣化。
- 本轮判据覆盖的正是这段区间 ⇒ 两层判据**互补**，缺一不可。

**负对照（实跑）**：

- keep-alive 改 60s ⇒ 守卫红（`未小于 NAT 映射超时下界 30s`）；
- ping 改 40s（仍 < idle ⇒ config 层断言仍绿）⇒ 本守卫红 ⇒ 证明补的是 config 层覆盖不到的区间；
- 还原 ⇒ 绿。

**判据口径的一条自省**：初版还额外要求「间隔 ≤ 下界/2（2 倍余量）」，把 ping=20s 判红——
那是**把统计分布当定值来加严**，无依据（充要判据是「间隔 < 分布下界」，因为两次保活
之间的最大空闲就是该间隔）。已去掉该额外要求，只保留真正的口径。

## 4. 与 Syncthing 参照口径的差距（留档，不改行为）

| 参照 | 本仓现状 | 差距 |
|---|---|---|
| BEP PING 90s（明确写「keep NAT/firewalls from timing out」） | QUIC keepalive 15s + 信令 ping 20s | ✅ **更快**（口径满足；Syncthing 的 90s 是它自己的网络前提） |
| Reannounce-After / Retry-After / 429 节流由服务端裁决，客户端不得超频 | 429 带 Retry-After，客户端端到端采信 | ✅ 一致 |
| 本地发现 30–60s 一发 | 本仓**无本地发现**（走 registry） | 不适用 |

## 5. 本轮未做 / 留待后续

- **常量修正**：本轮**未发现需要改缺省值的项** ⇒ 无「修正的单测钉缺省值」可写
  （p2p#51 的 21 组矩阵对账方法本轮未触发）；缺省值一律**逐字未动**。
- `docs/PRODUCT.md` 的「节点租约无续租 ⇒ 1h 自动摘除」语义澄清：属文档改动，
  本轮未做（与本报告同 PR 提交会更清晰，但需确认 PRODUCT.md 的组织方式）。
- **保活参数未做 env 注入、未加 CLI 旗标**（按 issue 要求：策略走 env 注入、不加 CLI 旗标
  ——本轮无修正 ⇒ 无需注入）。

## 6. 相关

- p2p#38（信令 ping/write_wait 零告警死配置）、p2p#39（反射器静默退出）、p2p#49（中继无生命周期）
  —— 本报告即这三例的**统一口径复核**。
- p2p#91（本单）、p2p#51（依赖矩阵对账方法）。
- 《承载路径协商设计稿》—— 同一仓的另两条协议级追踪（见 `docs/CARRIER-PATH-NEGOTIATION.md`）。
