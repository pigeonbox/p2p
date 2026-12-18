# Layer B P1 安全设计预研：设备表、持久信任与撤销（2026-12-16 预研稿）

> **状态：预研稿（非最终设计；不改代码、不改 wire）**。对应规划稿 `docs/2026-12-10-pigeonbeam-syncthing-evolution-plan.md`
> §5.1 P1 与 Phase 0「安全设计预研」项（2026-12-16 拍板 R2：P1 验收范围吸收可信设备列表 / QR 设备配对 /
> opt-in 近场 presence，见 issue #93 评论）。
> **硬前置不变**：hub#517 收口（Beam v5 随包切换，12-18 soak）+ **安全评审先行**（规划稿 §5.0 / §3.3 风险③）。
> 本稿只收敛问题、边界与候选方案，供 P1 立项时逐项拍板；**不得据本稿直接写协议/实现代码**。

## 1. P1 目标与验收（来自已批规划）

- **范围**：`p2pc sync` daemon 形态（或 `p2pcd`，kickoff 定）；持久设备表 `~/.fcb-p2p/devices.json`
  （node_id、名称、信任状态、撤销标记）；首次配对升级为**持久信任**（PAKE 会话密钥 → 长期设备密钥交换，
  复用密封邀请的 X25519 推导 `sealed.go`）；常驻重连 + 退避（复用邀请轮询 `invite.go` 的租约心跳形态）。
- **验收（规划稿 §5.1）**：断网 1h 自动重连；撤销设备后 **1 个心跳周期内被拒**；设备表单测覆盖
  **TOCTOU**（p2p#40 教训）；安全评审通过。
- **2026-12-16 R2 补充**：可信设备列表「我的设备」页、QR 设备配对、opt-in 近场 presence（默认关）。

## 2. 可复用的现有积木（源码事实）

| 积木 | 现状 | 出处 |
|---|---|---|
| 节点身份 | Ed25519 私钥 seed hex 存盘 0600；`node_id` = 公钥 hex（64 字符） | `internal/client/keys.go` |
| 密封密钥 | 由 seed 确定性推导 X25519（`BoxKeypair`/`BoxPubHex`）；名录注册扩展字段发布 `box_pub` | `internal/client/sealed.go`、`invite.go` |
| 人工核对 | A4 短 ID（前 8 hex + mod-37 校验位） | `internal/client/shortid.go` |
| 配对入口 | 4 位定时配对码 / 12 位口令；PAKE 产 32B 会话密钥；hello 带 node_id 签名、resolve 交叉核对 | `pairing.go`、`channel.go`、`client.go` |
| 密封邀请 | X25519 `nacl/box`；名录 `box_pub` 为信任锚；信箱取后即删 | `sealed.go`、`invite.go` |
| 租约/心跳形态 | `mailbox --watch` 每轮心跳续租（`mailboxLease=10min`、轮询 5s） | `invite.go:174-234` |
| 版本约束 | v5 严格等值 + `internal/wire/**` 冻结；**v6 才解锁同步消息（D2 选项 1）** | `PRODUCT.md`、`protocol.go` |

## 3. 威胁模型（安全评审清单草案）

**资产**：`node.key`（身份根）、`devices.json`（信任关系与撤销状态）、`audit.log`、
设备间持久连接/同步数据、节点在目录/信箱中的元数据。
**攻击者能力与场景**：
1. **被盗设备密钥**：攻击者拿到某台已信任设备的 `node.key` → 能否永久访问其他设备？如何撤销且防其
   重新自证为可信？（撤销墓碑 + 显式重新配对，不允许自动 trust）
2. **撤销后残余访问**：已撤销设备用旧连接/重连/新连接继续同步 → 心跳周期内必须拒绝（新连接 +
   既有活跃连接）。
3. **TOCTOU**：设备表在「检查信任」与「接受文件/建连」之间被并发修改（本地进程/文件写）→ 需快照/
   二次校验/单写者，单测覆盖（p2p#40 教训）。
4. **仿冒与名字欺骗**：显示名可自选（p2p#48）→ 设备表/确认 UI 必须并排展示 A4 短 ID+校验位，不能
   只凭名称信任；目录/信箱被第三方篡改不导致自动信任。
5. **低熵配对码在线枚举**：4 位码 5min TTL/一次性/接受门/单 IP 配额已有；持久信任升级不得绕过既有门。
6. **恶意/失控对端**：已信任设备发恶意路径/大小/协议帧 → 沿用路径消毒/大小上限/严格协议解析；
   同步面（P2 起）另做评审。
7. **本地存储**：`devices.json`/`audit.log` 被本机其他用户读取/篡改 → 0600 + 原子写 + 不存口令/会话密钥。
8. **降级/重放**：旧协议/旧签名重放、撤销状态回滚（用户手动恢复旧备份）→ 版本化、单调时间戳、
   审计与显式提示；不引入静默自动升级信任。

## 4. 候选设计（v0，待 kickoff 定稿）

### 4.1 设备表（`devices.json`）

- 位置：与 `node.key` 同目录（缺省 `~/.fcb-p2p/devices.json`，0600）；**单一写者**（daemon）串行落盘，
  临时文件 + `fsync` + `rename` 原子替换；读路径做 schema 校验（node_id 64hex、状态枚举、重复拒绝）。
- 记录（示意，字段名 kickoff 定稿）：
  - `node_id`（主键）、`name`/`alias`、`trust` ∈ `pending|trusted|revoked`、
    `added_at`/`trusted_at`/`revoked_at`/`revoke_reason`、`last_seen`、`caps`（如 `sync`）、`notes`。
  - 撤销 = **保留墓碑**（不删除、不自动重新信任）；重新信任必须由用户显式操作并留审计。
- 兼容：`version` 字段；未知大版本拒载并给可读错误；不改现有 `node.key` 格式。

### 4.2 首次配对 → 持久信任升级（绑定长期身份）

- **时机**：仅在既有 PAKE 会话成功且 resolve/信道交叉核对通过之后；不新增「无口令的直接信任」路径。
- **绑定**：双方用 Ed25519 节点密钥对绑定声明签名：
  `TrustBind{node_id_A, node_id_B, session_binding=HKDF(session_key,"p2pc-trust-v1"), nonce, ts}`
  （`session_binding` 证明双方共享同一 PAKE 会话；不暴露会话密钥本身）；经 AEAD 会话交换并互验签名。
- **人工确认**：沿用 A4 短 ID+校验位并排屏显（可选 QR，复用 R1 二维码组件）；**缺省必须确认**，
  不提供静默默认信任。
- **落盘**：确认后写 `trusted` 记录；失败/拒绝不写。
- **wire 时序问题（需拍板）**：v5 冻结区不能加消息；`TrustBind` 的交换宜随 **wire v6 首批**（P2）落地
  或作为 v6 最小信任控制帧。**建议**：P1 先交付设备表/daemon 骨架/本地确认与审计 + 持久连接认证
  （见 4.3），把显式 TrustBind 消息并入 v6 首批，避免在 v5 上打补丁、也避免二次动 wire。

### 4.3 常驻连接的持久认证（不用口令）

- 目标：daemon 重连/长连不再需要人手口令，同时抵抗被动窃听与主动 MITM、具备前向保密。
- **候选 A（推荐）**：QUIC + **TLS 1.3 双向认证**，自签 Ed25519 证书由 `node.key` 内存签发，
  校验 `VerifyPeerCertificate`/SPKI 等于设备表期望 `node_id`；凭据校验 = 证书 SPKI + 设备表 trust 状态
  + 签名绑定（`TrustBind` 或证书内 SAN/扩展）。依赖仅标准库 + 已有 quic-go；TLS1.3 ECDHE 前向保密。
- 候选 B：自定义「Ed25519 签名临时 X25519（Noise 风格）」握手——复用 `sealed.go` 思路，但自研密码
  协议，评审成本高；不优先。
- 候选 C：静态 `BoxKeypair` 直接加密——无前向保密，**拒绝**。
- 持久连接仍走现有 QUIC/中继/反射器/代理选择逻辑；v5 手动直传路径保持不变（口令即身份仍用于临时会话）。

### 4.4 撤销与心跳（1 心跳周期语义）

- 心跳周期建议（kickoff 定，例：30s）：daemon 每个心跳周期重读设备表 mtime/版本（或自身内存快照比对）；
  发现 `revoked` → ① 新连接在认证校验收紧为拒；② 活跃连接由 daemon 主动关闭并写审计；
  ③ 对端收到明确的「revoked」错误（应用层 JSON 错误帧；v6 同步协议或 daemon 控制帧）。
- 撤销传播：**v0 仅本机手动撤销 + 审计**（最保守、无新增攻击面）；可选后续：经邮箱密封把签名撤销声明
  发给其他可信设备合并（需单独评审，避免被控设备伪造撤销他人）。
- 审计：`~/.fcb-p2p/audit.log`（0600，JSONL，轮转）：`trust_added/confirmed/revoked/connect_denied/
  connected/disconnected`，记录时间、node_id 短 ID、原因；**不记录口令/会话密钥/文件内容**。

### 4.5 重连与租约

- 复用 `invite.go` 轮询心跳形态；**注意 F4**：当前一次性会话节点租约 TTL 1h **无续租路径**
  （`KEEPALIVE-AUDIT.md`/`PRODUCT.md` 节点租约语义），daemon 长驻必须补租约续租与断网退避
  （指数退避 + jitter + 上限；网络恢复立即重试；断网 1h 场景验收用 socket 黑洞/进程挂起模拟）。
- 设备列表/QR/presence（R2 扩 scope）：`p2pc devices` 列表/撤销；QR 设备配对复用 R1 `qrcode.js`+
  短 ID+一次性配对码；opt-in LAN presence 扩展 beacon（仅 LAN、默认关，**不广播码材料**，复用盲值
  分层教训）。

## 5. P1 接口与约束

- **不触碰**：`internal/wire/**` v5 冻结区、现有 p2pc/p2pc-web 临时直传路径、PigeonBox 桥；
  新能力收敛在 daemon/设备表/审计，新消息走 v6（或已有认证路径）。
- **依赖**：优先标准库（crypto/tls、crypto/x509、crypto/ed25519）+ 已有 quic-go/x-crypto；
  新增第三方依赖需单独拍板（规划稿：sqlite 等列为候选，先 JSON 文件）。
- **默认不变**：未启用 sync/设备表时，现有 `p2pc send/recv` 行为逐字不变；无自动接受/自动信任。
- **审计与可观测**：`p2pc doctor` 增设备表/权限/审计健康检查（后续 P5 对齐）。

## 6. 待 P1 kickoff 拍板（#517 收口 + 安全评审后）

| # | 问题 | 选项 | 预研倾向 |
|---|---|---|---|
| D-P1-1 | daemon 形态 | `p2pc sync` 子命令 / 独立 `p2pcd` | 倾向 `p2pc sync`（复用单二进制分发与 CLI）；kickoff 定 |
| D-P1-2 | 持久连接认证 | A TLS1.3 mTLS(自签 Ed25519 证书/SPKI pin) / B 自研签名 ECDH / C 静态 box | **A**（标准库、前向保密、评审成本低） |
| D-P1-3 | TrustBind/撤销消息时序 | 并入 v6 首批 / P1 先于 v6 自定义帧 | **并入 v6 首批**（避免动 v5、避免二次解冻） |
| D-P1-4 | 撤销传播 | 本机手动+审计 / 邮箱密封同步 | 先本机手动；同步留后续 |
| D-P1-5 | 存储落点/审计保留 | `~/.fcb-p2p/devices.json` + `audit.log` 轮转策略 | 跟随 `node.key` 目录（含 NAS 家目录不可写兜底，同 `DefaultNodeKeyPath`） |
| D-P1-6 | R2 呈现 | 设备页/QR/presence 并入 P1 验收 | 设备页+QR 设备配对入 P1；presence 默认关、设计稿后置 |

## 7. 安全评审检查表（过审门槛草案）

- [ ] 威胁模型逐条有对应防线或明确不适用（§3）。
- [ ] 首次信任必须显式确认；无静默自动信任/自动 reintroducer。
- [ ] 撤销墓碑不可自动恢复；撤销后 1 心跳周期内新/旧连接均拒；有单测与负对照。
- [ ] TOCTOU：设备表读取→建连/传输接受路径有快照/二次校验；并发改表单测（p2p#40 风格）。
- [ ] 无新 wire v5 改动；v6 消息集与版本协商清晰；严格等值哲学不变。
- [ ] 私钥不落日志；`devices.json`/`audit.log` 0600、原子写、无口令/会话密钥。
- [ ] 断网 1h 重连、租约续租、退避有测试；资源/goroutine 生命周期有界（GoSafe/时间轮惯例）。
- [ ] 失败可读（revoked/未知版本/损坏文件），不静默降级为信任。

## 8. 实现注记（2026-12-17 地基切片先行落地，用户「都弄完」授权）

在 #517 仍未收口、外部安全评审未签核的情况下，按用户指示先落地**不改 v5 wire、默认 opt-in** 的 P1 地基切片；
其余（R2 设备页/QR/近场 presence、P2 同步本体、活跃会话撤销推送）继续按原排期。

**已实现（`internal/client/devices.go` / `daemon.go`、`cmd/p2pc/devices.go`）**：
- `DeviceStore`：`devices.json`（schema version 1，0600，临时文件+fsync+rename 原子写；损坏/高版本 fail-closed）；
  记录 node_id/名称/state(trusted|revoked)/时间戳/撤销原因/link_key；撤销=墓碑并清空 link_key；已撤销记录
  `Trust` 返回 `ErrDeviceRevoked`（需显式 `devices remove` 才可重新配对）；未登记设备也可落撤销墓碑。
- 持久信任：`send/recv --trust` 在会话成功后用 `Client.LastPeer()` 取经身份核对的对端 node_id 与
  **PAKE 会话密钥 HKDF 派生的长期链路密钥**（`DeriveDeviceLinkKey`，标签含排序后的双方 node_id；双方各自
  独立推导同一 32B，不新增 wire 消息）；写入设备表 + `audit.log`（device_trusted）。
  （与预研 §4.2 的 TrustBind wire 消息差异：TrustBind 留 v6 首批；本切片先以 PAKE 会话派生绑定。）
- 撤销门：gateSend/gateRecv 在 PAKE 前 fresh 读设备表，已撤销对端返回可读错误并写 `peer_denied` 审计
  （设备表损坏 fail-closed；默认无设备表时行为逐字不变）。
- `p2pc devices list|show|revoke [--reason]|remove`（`--json` 机读；支持完整 node_id/前缀/A4 短 ID）。
- `p2pc sync` 守护（`NewDaemon/Run`）：注册租约周期续租（补 F4 无续租路径）、心跳重读设备表并更新
  撤销/信任快照（IsRevoked/IsTrusted，1 心跳内生效）、失败指数退避重试与恢复重连、审计
  daemon_started/daemon_reconnected/daemon_stopped；ctx/信号取消时 best-effort 注销。
- 测试：设备表往返/墓碑/损坏 fail-closed/并发 TOCTOU/审计/链路密钥对称性；撤销 gate 单测与端到端拒绝；
  `--trust` 双方链路密钥一致；守护退避重连+续租+审计、撤销心跳反映。

**2026-12-18 R2 呈现面补齐（仍不改 v5 wire、默认 opt-in）**：
- `cmd/p2pcweb/devices.go`：`GET /api/devices`（设备表视图，不含 link_key 原文；附本机短 ID、近场快照、最近
  20 条审计）、`POST /api/devices/revoke` / `remove`（撤销墓碑/移除 + 审计）、`POST /api/presence`（开关持久化
  到 p2pc-web 配置，默认关）；设备表损坏 fail-closed 返回可读 500。
- `cmd/p2pcweb/presence.go`：opt-in 近场 presence 服务——开启后 `beacon.KindPresence` 公告（`value="-"`、
  `tcp_port=0`，零码材料）每 10s 广播并监听同端口，记录 node_id/IP/最近时间（TTL 35s），仅展示不自动连接；
  专用 UDP 端口 41028（避免占用配对窗口 41027 挡住 LAN 配对兜底）；关闭即停并清空；缺省零监听/零发包。
- 设备配对/信任：p2pc-web 传输勾选「信任此设备」→ 子进程 `--trust` → `client.TrustPeerFromSession`
  （与 CLI 共用：LastPeer + 设备表 + audit）；回流 `P2PCWEB-TRUSTED` 标记 → `trusted` 事件。配对二维码 payload
  `p2pc-pair:v1?code=<口令>&trust=1&sid=<短ID>`；接收框粘贴/扫码自动拆出 code 并勾选信任（短 ID 供屏显核对）。
- 页面：「我的设备」tab（设备列表/状态徽标/复制 ID/撤销/移除/附近设备/审计折叠）；「设备直传」信任复选框；
  QR 弹层勾选信任时编码配对 payload 并说明；前端 DOM 全部 textContent 构造防注入。
- 测试：beacon presence `tcp_port=0` 边界、presence 服务发现/忽略自身/非法 ID/TTL/停止幂等、设备 API
  CRUD/审计/损坏 fail-closed/presence 开关持久化、信任 e2e（双方设备表 + 链路密钥一致 + trusted 事件）、
  client LocalNodeID/TrustPeerFromSession、页面接线断言。

**未在本切片（留待后续）**：P2 wire v6 同步协议（见 `docs/WIRE-V6-SYNC-DESIGN-DRAFT.md`）；daemon 活跃同步
会话接入与「活跃连接撤销即断」；安全评审外部签核；nas 随包/列车发版前置（#517）。

*预研稿完。P1 kickoff 后本稿转为正式设计并走安全评审；在此之前不开实现代码。*
