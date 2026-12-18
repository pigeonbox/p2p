# 本地发现（LAN beacon）小设计 —— p2p#88 / Layer A1

> 状态：**已实现**（2026-12-13 随 Layer A1 落地，验收全过——断 registry e2e
> `TestSendReceiveWithoutRegistry` 21.8s 全流程通）。本档为设计真相源；
> 实现与设计的差异见 §10。
> 原始状态：设计稿（2026-12-13，D3 豁免已拍板；单子要求「实现前的小设计」）。
> 参照：Syncthing `localdisco-v4.rst`（UDP 单向公告、magic、30–60s 一发、instance_id）；
> 本仓 `internal/reflect`（`fcb-reflect-v1` 文本魔行惯例）。
> 硬口径：不加 CLI 旗标、不新增第三方依赖、**跨网段（registry 在）行为与现状逐字节一致**。

## 1. 目标 / 非目标

**目标**：同网段、**registry 缺席**（NAS 断外网 / 自建 registry 未起 / 公共节点不可达）时，
send/recv 配对全流程照常走通。OpenWrt/fnOS 内网恰是 registry 最容易缺席的场景。

**非目标**：跨网段发现（registry 路径原样）；替代打洞/中继（配对后候选交换、PAKE、传输全复用现状）；
NAT 后跨子网广播（广播只在 L2 有效——跨子网本来就有 registry）。

## 2. 现状依赖面（配对三件套全绑 registry）

| 环节 | 现状 | registry 缺席时 |
|---|---|---|
| 发布 | `reg.announce(id, code, expires)`（client.go:1283） | 断 |
| 查找 | `reg.resolve(code)` → 对端 node_id（client.go:320） | 断 |
| 信道 | `joinChannel` → WS `/v1/channel/<CodeHash(code)>`，hello 签名 → `paired` → `data` 帧载 PAKE 轮次与候选交换（channel.go） | 断 |

**关键复用面**：channel 配对后只是**不透明双向字节帧**（`{"type":"data","payload":…}`），
`exchange()` 是 runPake 的收发契约——**换传输即可复用**；hello 的 node_id 签名与
resolve 的 id 交叉核对（client.go:904）是身份口径，LAN 路径必须原样保留。

## 3. 威胁模型与盲值分层（本设计的核心裁决）

**红线**：beacon 是 **LAN 明文广播**——载荷泄露给同网段全部被动方。既有的
`CodeHash = SHA256(code)`（registry/sign.go:50）只经 TLS 到 registry，**广播它 =
把验证子发给每个旁听者**。而本仓有两档码，熵差天壤：

| 档 | 空间 | 熵 | 广播码派生值的后果 |
|---|---|---|---|
| 12 位强口令（`GenerateCode`，32 字符表×12，`b%32` 无偏） | ≈2^60 | **强** | 离线枚举不可行 ⇒ 可广播 |
| 4 位配对码（`pairing.code_len=4`，10^4） | 2^13 | **弱** | 离线枚举秒出 ⇒ **广播即失窃**（p2p#37 枚举教训） |

**任何**「口令派生的确定性验证子」对低熵码都必然可离线枚举（盐必须随包公开，
否则对端无法验算；迭代 KDF 挡 GPU：10^4 × N 对 10^9/s 的 SHA256 GPU 恒等于秒级）。
因此**分层**：

- **12 位口令流**：`blind = SHA256("fcb-beacon-v1" || code)`——域分隔后广播。
  与 `CodeHash` **不同值**（防把 channel URL 的 hash 直接当盲值跨协议重放）。
  60bit ⇒ 被动枚举不可行；**主动方仍须过 PAKE**（盲值只是预筛，不是门）。
- **4 位配对码流**：**载荷不带任何码相关材料**（比「盲化」更盲——泄露面为零，
  相对现状**零新增**）。配对门 = 既有 **PAKE**（其转录本抗离线字典，正是它存在的意义）
  + 在线速率面：单连接一次只跑一个 PAKE 尝试（配对本就 1v1）+ 单 IP 未配对并发配额
  （p2p#46 `max_unpaired_per_ip` 同款口径，LAN 拨入侧复用）⇒ 10^4 空间在线枚举
  被限速到远超 5min TTL。
- **被动方看 4 位流的 beacon**：只见「某设备在配对」+ node_id + 端口——与今天
  观察 registry 流量（TLS 外不可见）相比，**不泄露码、不泄露验证子**。

## 4. beacon v1 协议（`internal/beacon`，对齐 `fcb-reflect-v1` 文本魔行惯例）

- 传输：UDP，IPv4 广播 `255.255.255.255` + IPv6 组播 `ff12::5fcb`（Syncthing 同款
  link-local 组播段）；监听端口 **41027/udp**（可配 `beacon.port`，不加旗标）。
- 节奏：**仅配对窗口内**发射（亮码起→配对完成/超时止），3s 一发（窗口最长 15min，
  比 Syncthing 30–60s 密——配对是短时人机交互，秒级可见性优先；空闲期零发包，
  这是「缺省零变化」的含义之一）。
- 帧（单行，空格分隔，`\n` 结尾，≤200B）：

  ```
  fcb-beacon-v1 <node_id_hex> <kind:blind|presence> <value> <tcp_port> <session_nonce> <instance_id>
  ```

  - `kind=blind`（12 位口令流）：`value = hex(SHA256("fcb-beacon-v1"‖code))`
  - `kind=presence`（4 位码流）：`value = "-"`（**无码材料**）
  - `tcp_port`：亮码方**每配对会话新建的临时 TCP 监听**（ephemeral，结束即关——
    不开固定端口、不加防火墙负担）
  - `session_nonce`：会话随机数（区分同网段并发配对）
  - `instance_id`：进程实例（对齐 Syncthing 语义：变化=对端重启，仅作诊断）

## 5. 「二选一」裁决：**registry 优先、beacon 兜底**（非竞速）

- registry 在 ⇒ **完全走现状路径**，beacon 照发（纯附加）但结果**弃用**——
  跨网段/同网段有 registry 的行为与现状逐字节一致（验收硬条件，竞速会改路径选序，不取）。
- resolve 失败/超时（现状 `resolveRetry` 4s 窗口耗尽）⇒ 转 beacon 兜底：
  听到匹配 `blind`（12 位流）或全部 `presence`（4 位流）→ 拨入其 `tcp_port`。
- 降级是**单向**的：beacon 路径失败不再回头打 registry（避免双倍等待）；
  错误信息必须能区分两条路径（排障：`beacon` 字样入错误链）。

## 6. LAN 信道：channel 换传输复用

- `channel` 抽象收窄为 **JSON 帧编解码接口**：`wsCodec`（现状）+ `lanCodec`
  （TCP 上长度前缀 JSON——帧语义与 WS 逐帧一一对应，`send/recv/exchange` 契约不变）。
- 握手序（LAN，无服务端）：敲码方 dial → 双方互发 `hello`（node_id + 签名，
  **与 registry hello 同载荷同验法**——身份口径不降级）→ 双方各知对端
  → 之后 `data` 帧原样：PAKE 三轮 → 候选交换（含 LAN 候选，来源=拨入连接的
  对端 IP，punch.go UDPLAN 现状字段）→ 进入既有 `establish` 流程。
- 亮码方在 accept 前查单 IP 未配对并发配额（§3）；PAKE 失败即关连接、释放槽位
  （接受循环，防占位 DoS）。
- **配对之后的一切（打洞/中继/传输）零改动**——beacon 只把「找到对端 + 拿到
  一条信道」从 registry 换成本地，其后走同一条 `establish`。

## 7. 配置与降级开关

- `beacon.enabled`（默认 **true**——「缺省不配置」下配对行为零变化，仅窗口内
  多了 UDP 发包；内网断网场景**无需任何配置**即可用，这是本功能的存在意义。
  运维可显式关：`beacon.enabled: false`）
- `beacon.port`（默认 41027）
- 无 CLI 旗标（沿 p2p#51 豁免口径）；零新依赖（SHA256/rand/net 全标准库）。

## 8. 验收对照（#88）

| 验收 | 判据 |
|---|---|
| 断 registry 冒烟：同网段 send/recv 全流程通 | e2e：不启 registry，12 位与 4 位两流各一例 |
| 跨网段（registry 在）行为一致、缺省零变化 | 现有全量测试零改动通过；beacon 发包不影响结果（结果弃用路径有断言） |
| 盲值不可反查口令的负对照 | 单测：给定盲值 brute-force 12 位空间不可行（域分隔值 ≠ CodeHash、单向性）；**4 位流载荷断言不含任何码派生材料**（负对照：注入即红） |
| 不加旗标、零新依赖 | go.mod 零 diff；配置仅 yaml 键 |

## 9. 已知边界

- 广播只在 L2/同子网有效（跨子网=有 registry 的场景，非目标）；
- 接受侧依赖对方临时 TCP 端口可达（同网段默认无障碍；被主机防火墙拦时回退
  registry 路径——错误链可辨）；
- 4 位码流的在线限速面是新增防线（现状 registry 侧有 per-hash 限流，LAN 侧
  本设计补对等物）——实现时配额值与 p2p#46 对齐，负对照单测钉住。

---

*设计完。实现拆分建议：① internal/beacon（协议+收发+盲值分层）→ ② channel
编解码接口化（wsCodec/lanCodec）→ ③ 降级状态机接线（send/recv/反向亮码三形态）
→ ④ e2e 断 registry 冒烟。①② 可先行（纯增量），③④ 是行为面。*

## 10. 实现与设计的差异（2026-12-13 落地时定）

- **覆盖流**：LAN 兜底接入 `sendChannel`/`Receive`/`receiveFrom` 三缝——
  **12 位口令流（send/recv）全链路覆盖**（验收冒烟即此流）。配对码 mint 流
  （`SendPaired`/`ReceivePairedAsCreator` 的铸码/等待）与 `ReceivePaired` 的
  claim 步走注册中心 HTTP，registry 缺席时本就无码可铸 ⇒ **不在 v1 范围**
  （其 `receiveFrom` 尾段在 claim 成功后仍享兜底）。
- **beacon 只发不听（亮码方）**：单向公告对齐 Syncthing；敲码方听+拨入，
  亮码方仅临时 TCP 监听——不存在「双端同抢41027」的绑定冲突。
- **IPv6 组播尽力而为**：加入失败自动降级纯 v4（v6-only 网为已知边界）；
  IPv4 广播 + **127.0.0.1 自环副本**保证同机双端/测试确定性送达。
- **accept 串行 + 每会话单次胜出**：并发配额退化为「同时只处理一个拨入」
  （慢速占位被 5s hello 截止掐掉）；PAKE 门单 IP 连败 3 次封顶（在线枚举
  防线）；门**过了才走传输尾段且不回环**。
- **「registry 优先」的分辨点**：可达但 miss（敲错码）保持今日快速报错，
  兜底只在**不可达**时触发（`anyRegistryReachable` 一次探测分辨）——
  由 `TestReceiveWrongCodeFailsFastOnLiveRegistry` 钉住。

## 11. R2 扩展：opt-in 近场 presence（2026-12-18，默认关）

- **定位**：仅 `p2pc-web`「我的设备」页显式开启后生效（配置 `presence: true`，默认 `false`）：周期广播
  `kind=presence` 并监听附近开启的 p2pc-web，用于展示「附近设备」；不参与配对、不自动连接/信任/接受。
- **零码材料**：`value="-"` 恒不含口令/码派生值（§3 分层不变）；仅携带 node_id（公钥）/nonce/instance。
- **独立端口 41028**（`beacon.DefaultPresencePort`）：常驻 presence 监听与配对窗口 41027 分离，避免同机
  p2pc-web 常驻监听挡住传输子进程的 LAN 配对兜底（`lanDialPeer` 需绑 41027）。
- **`tcp_port=0`**：presence 无拨入监听，解析器仅对 `kind=presence` 放行 `tcp_port=0`；`kind=blind` 仍强制
  1..65535（敲码方要拨入亮码方临时 TCP 端口）。
- **节奏/留存**：presence 广播 10s 一发；监听端按 35s TTL 过期清理；关闭开关即停发停听并清空快照。
- **默认不变**：未开启时零监听、零发包，配对 beacon 行为逐字不变。
