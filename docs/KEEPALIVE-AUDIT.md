# 保活/公告纪律核查报告（五层体检）

> 状态：**核查报告（p2p#91 交付物）**。日期：2026-12-12。
> 口径来源：NAT UDP 映射存活窗 30–120s、Syncthing BEP PING 90s、本仓 `ctrlWaitBudget` 180s。
> 关联：p2p#91（本单）、p2p#38（信令不变量）、p2p#46（janitor 短 TTL）、p2p#49（中继治理）、p2p#39（反射器静默停摆）。
> **维度覆盖说明**：「控制面等待必须有界」已由 p2p#98/#99（60s→180s 有界预算 + 不误杀慢速对端判据）顺手落地——本报告在该维度**登记不重复计功**，仅引用其值。
> 方法：源码取证（file:line 可查，基于 main @ 6ad64b8 / v0.15.0）+ 不变量断言落测试。**只报告，不改任何缺省值**——涉及默认值变更的处置（F1/F3）需拍板。

## 〇 结论一页表

| 层 | 现状值 | 口径要求 | 结论 |
|---|---|---|---|
| 一、wire/QUIC | QUIC keepalive 15s / MaxIdleTimeout 60s；wire 有界读 `ReadMsgWithDeadline`（180s 控制面预算）；wire 无 Ping 消息类型（11 类固定） | keepalive < MaxIdleTimeout（quic-go 语义）；keepalive ≤ NAT 窗下界 30s；控制面等待必须有界 | ✅ **达标**。keepalive 15s 两侧满足；有界读已由 p2p#98/#99 落地（`ctrlWaitBudget=180s`、`internal/wire/deadline_test.go` 守卫）。wire 无 Ping 是取舍：直连靠 QUIC 层、中继靠 TCP+空闲超时，非缺口 |
| 二、信令 WS | PingPeriod 20s < IdleTimeout 2min，WriteWait 10s（`signaling.go:55-58`） | Ping < Idle 否则读截止先于首次 ping、健康连接被踢 | ✅ **已闭环（p2p#38）**。双道断言在位：`NewHub` 构造期 fail-fast（`signaling.go:112-115`）+ `config.validate` 启动期拒绝（`config.go:424-430`）；测试 `hub_guard_test.go`（4 违例+边界）与 `TestSignalingPingPeriodBelowIdleTimeoutRejected`。本核查不重复 |
| 三、中继 | idle 2min / lifetime 30min / waiting 60s / 活动信道 1024 / 单 IP 16（`relay.go:30-45`）；config 默认与包常量双源同值 | 空闲不失活；生命周期上限有界且有文档 | ⚠️ **两处发现（F1/F2）**，见 §6 |
| 四、registry 租约 | 节点 TTL 1h 无续租（`client.go:229`）；Sweep 30s；MinNodeTTL 5min / Max 24h；公告 MaxTTL 168h | 租约覆盖会话时长；过期回收有界 | ✅ **达标（一次性会话模型自洽）**。会话分钟级 ≪ 1h；信令通道候选交换后即关、升级复用同通道 ⇒ 不存在 >1h 的信令重连需求；长驻 `mailbox` Watcher 有心跳续租（`invite.go:174-187`）。边缘注记见 §6 F4 |
| 五、重公告/429 | 公告 15min 单发无重循环（`client.go:1001`）；429 Retry-After 闭环（`client.go:253-279`）；resolveRetry 500ms±20% 抖动 | 重试节奏服从服务端 429/Retry-After；公告寿命 ≥ 配对窗口 | ⚠️ **429 闭环 ✅（2026-12-05 落地，`resolve_retryafter_test.go` 在守）；但配对窗口三常量不一致（F3），见 §6 |

## 一、wire/QUIC 层

| 现状值 | 出处 |
|---|---|
| `KeepAlivePeriod=15s`、`MaxIdleTimeout=60s`（已提取为 `quicKeepAlivePeriod`/`quicMaxIdleTimeout`，值逐字不变） | `internal/client/transport.go`（qcfg 构造） |
| `HandshakeIdleTimeout=budget+2s`（p2p#23：握手死活归 opCtx 单一裁决） | 同上 |
| wire 单帧上限 1MB；控制面读走 `ReadMsgWithDeadline`，预算 `ctrlWaitBudget=180s` | `internal/wire/wire.go`、`internal/client/transfer.go:84` |
| wire 消息类型 1–11 固定，**无 Ping** | `internal/wire/wire.go` |

**结论**：直连路径保活由 QUIC 层承担（15s PING）；中继路径由 TCP + 中继 idle 超时承担。wire 不加 Ping 是合理取舍——加类型即动冻结区（`internal/wire/**` 破坏性冻结，PRODUCT.md:109），且 QUIC/TCP 两层已覆盖。新增断言 `quic_keepalive_test.go`：keepalive < MaxIdleTimeout（quic-go 语义，否则 PING 永不触发）且 ≤30s（NAT 窗下界）。

## 二、信令 WS 层

| 现状值 | 出处 |
|---|---|
| `PingPeriod=20s < IdleTimeout=2min`，`WriteWait=10s` | `signaling.go:55-58`（DefaultConfig）、`config.go:214-217`（setDefaults） |
| 不变量双道强制：`NewHub` panic（构造期）+ `validate` error（启动期） | `signaling.go:112-115`、`config.go:424-430` |
| janitor 间隔 = min(ttlFloor/2, 30s)，下限 250ms；UnpairedTTL 5min 短 TTL 提前回收 | `signaling.go:371-395`（p2p#46） |
| SessionTTL 10min；UnpairedTTL 5min 与配对码 CodeTTL 5min 对齐 | `signaling.go:54-63`、`registry/pairing.go:40-44` |

**结论**：p2p#38 的「不变量从注释升级为断言」**已经做完且是双道的**——本单不重复造。本次新增的是**默认值双源对账**（config.setDefaults ↔ signaling.DefaultConfig 各写一遍，漂移即 p2p#38 同款死配置）：`config/keepalive_alignment_test.go` 钉 6 个时长 + 4 个整数字段，外加「出厂默认本身 ping<idle」形态断言（防「只改 setDefaults 不跑 validate」的嵌入构造路径）。

## 三、中继层

| 现状值 | 出处 |
|---|---|
| `idleTimeout=2min`、`maxLifetime=30min`、`maxActiveChannels=1024`、`waitingTimeout=60s`、`maxConnsPerIP=16`、`minBytesPerSec=32KB/s` | `relay.go:30-45` |
| config 默认与包常量**当前同值**（idle 2min / lifetime 30min / active 1024 / waiting 60s / mbps 10） | `config.go:236-239` vs `relay.go` |
| 生产路径传 config 值、零值回退走包常量（双源） | `cmd/p2pd/main.go:156` → `relay.Serve` 归一化 |
| 空闲超时、生命周期超时已入排障文档 | `docs/TROUBLESHOOTING.md:36` |

**结论**：双源当前一致但无断言——新增 `relay/keepalive_alignment_test.go` 对账（3 时长 + 3 整数 + 带宽折算 ≥ 限速下限）。跨层错配 F1/F2 见 §6。

## 四、registry 租约层

| 现状值 | 出处 |
|---|---|
| `setupNode` 注册 TTL=1h，**无续租循环**，进程退出注销 | `client.go:221-235` |
| Sweep 30s；MinNodeTTL 5min / MaxNodeTTL 24h；announce MaxTTL 168h | `cmd/p2pd/main.go:33`、`config.go:203-206` |
| 信令准入校验租约（hello 时一次性） | `signaling/handler.go:139-143` |
| 长驻 `mailbox` Watcher 每轮心跳续租 | `invite.go:174-187` |

**结论**：一次性会话模型（register→配对→传输→deregister，分钟级）下 1h TTL 自洽。Sweep 30s ≪ MinNodeTTL 5min，过期回收有界。**F4 边缘注记**：>1h 的会话若需信令重连（hello 重验租约）会撞过期——但现状信令通道候选交换后即关、升级复用同通道，不存在该重连路径；将来若做「信令长驻/重连」需先补续租。`--discoverable` 长驻模式已有 Watcher 续租覆盖。

## 五、重公告/429 层

| 现状值 | 出处 |
|---|---|
| 公告 15min 单发（已提取 `announceTTL`，值不变），无重公告循环 | `client.go:1001` |
| 失败路径**保留公告**至 TTL 自消，避免与 supervisor 重派竞态 | `client.go:838-843` 注释 |
| 429：`httpjson.RetryAfterTransport` → sink → `retry.DelayHint`，本轮门控、MaxDelay 封顶 | `client.go:253-279`、`resolve_retryafter_test.go` |
| resolveRetry 500ms±20% 抖动（防并发接收方齐步冲击） | `client.go:239+` |

**结论**：429/Retry-After 闭环与 Syncthing globaldisco 的 `Reannounce-After`/`429` 节流语义同构 ✅。公告寿命（15min）≥ 信道等待（10min）✅——已提取 `announceTTL`/`channelJoinWait` 常量并断言（`keepalive_invariants_test.go`）。但「实际有效配对窗口」由第三个常量决定：见 F3。

## 六、发现与处置

### F1（中）中继 idle 2min < 控制面预算 180s ⇒ 中继路径授权窗口只有直连的一半

- **链路**：manifest → 接收端逐文件授权（人工停顿）→ `MsgAccept`。停顿期间无字节流动。
- **直连路径**：QUIC keepalive 15s 撑着，发送端 `ReadMsgWithDeadline(180s)` 等满 3 分钟。
- **中继路径**：`relay.idleTimeout=2min` 先到 ⇒ 管道被关（TROUBLESHOOTING.md:36 已记「2min 空闲」），发送端在第 120s 收到连接关闭错误，**授权窗口实际只有 2 分钟**。
- **不挂死**（有界失败、断点续传可恢复），但**同一用户在两条路径上待遇不同**，且 180s 预算在中继路径是死数字。
- **缓解（现成）**：`PB_P2P_RELAY_IDLE_TIMEOUT` 已可调（`config.go:79`），运营侧抬到 ≥180s 即对齐。
- **处置**：**本报告不改缺省值**（改 idle 默认=动资源治理，需拍板）。建议后续单拍板三选一：a) 缺省抬到 180s+；b) 保持 2min 并在 TROUBLESHOOTING 明写「中继路径授权窗口 2min」；c) 维持现状。**在拍板前，本报告是该问题的真相源。**

### F2（低）中继 30min 生命周期 × 10Mbps ≈ 2.25GB 单会话体积上限

- 30min × 10Mbps/8 = 2.25GB：**默认配置下超过约 2.25GB 的文件走中继必在 30min 处被掐**（`maxLifetime` 不因流量顺延，`relay.go` expireAt 语义），靠断点续传 + 重派恢复。
- TROUBLESHOOTING.md:36 已记「30min 上限」，但**体积换算未写**——用户不知道 10GB 文件要断 4 次。
- **处置**：本报告补记换算；文档补句可随后续文档 PR。不改代码（30min 是 p2p#49 资源治理拍板值）。

### F3（中）配对窗口三常量不一致：15min / 10min / 5min，实际生效 = 5min

| 常量 | 值 | 出处 |
|---|---|---|
| `announceTTL`（公告寿命） | 15min | `client.go:1001` |
| `channelJoinWait`（发送/接收方信道等待） | 10min | `client.go:857,938` |
| `signaling.unpaired_ttl`（**未配对会话 janitor 回收**） | 5min | `config.go:222` → `signaling.go:391-395` |

- **实际有效配对窗口 = 最小者 = 5min**：第 5 分钟 janitor 广播「会话超时」杀掉未配对会话，`channelJoinWait` 的 10min 是**死配置**（永远等不到就先被服务端杀）。
- 不挂死、有界失败、报错可读——**但三个常量语义倒挂**，读代码会得出「等 10min」的错误预期。
- **处置**：本报告钉事实；对齐需拍板（a) `channelJoinWait` 降到 ≤5min 与现实一致；b) `unpaired_ttl` 抬到 10min 真给 10min 窗口；c) 维持并注释）。涉及缺省行为，**不在本单改**。

### F4（注记）节点租约 1h 无续租

见 §4 结论：一次性会话模型自洽，长驻 Watcher 已续租。**将来做信令长驻/重连时必须先补续租**——记入本报告防遗忘。

## 七、本次新增断言清单

| # | 测试 | 断言 | 负对照 |
|---|---|---|---|
| 1 | `internal/client/quic_keepalive_test.go` | keepalive < MaxIdleTimeout 且 ≤30s | keepalive 改 61s ⇒ 红 |
| 2 | `internal/client/keepalive_invariants_test.go` | `announceTTL ≥ channelJoinWait` | announceTTL 改 5min ⇒ 红 |
| 3 | `internal/config/keepalive_alignment_test.go` | 信令默认值双源对账（6 时长+4 整数）+ 出厂默认 ping<idle 形态 | 任一侧默认值单改 ⇒ 红 |
| 4 | `internal/relay/keepalive_alignment_test.go` | 中继默认值双源对账（3 时长+3 整数+带宽折算≥限速下限） | 任一侧默认值单改 ⇒ 红 |
| 5 | 既有（p2p#38，不重复造） | `validate` + `NewHub` 双道 Ping<Idle + `hub_guard_test`/`TestSignalingPingPeriodBelowIdleTimeoutRejected` | — |

配套代码改动（**值逐字不变**，纯提取）：`transport.go` 提取 `quicKeepAlivePeriod`/`quicMaxIdleTimeout`；`client.go` 提取 `announceTTL`/`channelJoinWait`。

## 八、Syncthing 对照（口径出处）

| Syncthing | 规范出处 | 本仓对应 |
|---|---|---|
| BEP `PING` 每 90s（防 NAT/firewall 超时） | `specs/bep-v1.rst` | 直连=QUIC keepalive 15s；中继=TCP+idle 超时（wire 无 Ping，见 §1 结论） |
| globaldisco `Reannounce-After`/`Retry-After`/`429` 节流 | `specs/globaldisco-v3.rst` | 429 Retry-After 闭环 ✅（§5）；公告单发+TTL 自消（一次性会话模型，无需重公告） |
| localdisco 30–60s 周期公告 | `specs/localdisco-v4.rst` | 不适用（无常驻发现；registry 公告走 TTL 租约） |
| 设备常驻 + 周期 ping 模型 | 全局 | 本仓是**一次性会话**模型：靠「会话短 + 有界预算」而非周期 ping；两模型保活要求不同，不可直接照搬 90s 口径 |

---

*核查完毕。F1/F3 涉及缺省值变更，待拍板（可并入 D3 豁免范围讨论）；F2 随文档补句；F4 为未来工作前置提醒。*
