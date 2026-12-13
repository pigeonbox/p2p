# 信鸽直传（PigeonBeam）参照 Syncthing 的演进规划（2026-12-10）

> **状态：已拍板（2026-12-13 用户裁决）——D3=全批 A1–A4（A3 另挂 p2p#51 遥测）、
> D1=全量立项 P1–P5（P1 硬前置 hub#517，12-18）、D2=选项 1（wire v6 加同步消息，
> P2 阶段走破坏性变更流程）；F1/F3 缺省值=都修**。原推荐（D1 批方向、D2 选项 2）未被采纳，
> 以本行裁决为准。参照物：[syncthing/syncthing](https://github.com/syncthing/syncthing)
> 及其协议规范（specs：`bep-v1` / `globaldisco-v3` / `localdisco-v4` / `relay-v1`）。
> 现状基线：p2p 仓 `origin/main` @ `v0.14.0`（2026-12-09，wire **v5**，严格等值协商）；
> 本文所有仓内事实出自 2026-12-10 的源码勘察（file:line 可查）。
> **命名（已定）**：品牌用「**信鸽直传 / PigeonBeam**」（与 `docs/PRODUCT.md` 2026-10-16 拍板一致）。
> **与前稿关系**：11-30 wire v5 设计稿已随 v0.12.0/v0.13.0 落地收口；本文是**新方向**规划，
> 不重复 v5 已交付内容。落地改动仍走 p2p 仓 PR 与发版链；本文只管判断、分期与拍板。

---

## 〇、一页结论

**现状一句话**：信鸽直传已经是一个完整的**会话式**点对点传输产品（口令配对 → 打洞/中继 → 传文件，
v5 协议 + QUIC 多流 + 断点续传），但它是**一次性会话**模型；Syncthing 是**常驻设备 + 持续同步**模型。
两者在「发现、连接管理、中继」三层高度同构可互相借鉴，在「同步本体」（索引/块/版本向量）层
信鸽**完全没有对应物**——那是一整个新产品面。

**双层规划**：

- **Layer A「直传补课」**：把 Syncthing 验证过的 5 项工程经验移植到现有直传面
  （本地发现、中继池、多活连接、身份展示、保活纪律）。**不新增用户可见产品能力**，
  但按 `PRODUCT.md` 维护模式口径仍属新特性 ⇒ 需豁免拍板（D3）。
- **Layer B「持续同步」**：Syncthing 式文件夹同步（常驻设备表 → 索引交换 → 块交换 → 扫描/冲突）。
  这是对维护模式的**方向性解除**（D1），规模 L×5 期，且**前置依赖 #517 随包切 v5 收口**（§5.0）。

**排期总表**（S ≤ 半天，M 1–2 天，L > 2 天；均指代理执行、人工拍板在外）：

| 层 | # | 事项 | 规模 | 前置 |
|---|---|---|---|---|
| A | A1 | 本地发现：同网段免注册中心配对（UDP 公告） | M | 拍板 D3 |
| A | A2 | 中继池与择优（现单中继） | M | 拍板 D3 |
| A | A3 | 多活连接 + 优先级语义（依赖 p2p#51 遥测数据） | M | D3 + 直连率数据 |
| A | A4 | 设备身份展示：短 ID + 校验位（配对确认防换人） | S | D3 |
| A | A5 | 保活/公告纪律核查对齐（Ping 90s、重公告节流语义） | S | D3 |
| B | P1 | 设备表与常驻连接（daemon 形态、双向信任持久化） | L | D1 + #517 收口 |
| B | P2 | 同步子协议 v0 + 索引交换（承载方案见 §6，D2） | L | P1 |
| B | P3 | 块交换与块级增量（复用现有分块/多流/压缩） | L | P2 |
| B | P4 | 扫描/watcher + 版本向量 + 冲突副本 | L | P3 |
| B | P5 | 产品化（p2pc-web UI、随包、文档、安全评审） | M | P4 |

**拍板结果（2026-12-13，详见 §8）**：**D1 = 全量立项 P1–P5**（维护模式修订为同步开第二豁免方向；
P1 仍硬前置 #517 收口）；**D2 = 选项 1（wire v6 加同步消息）**——P2 启动时走破坏性变更流程，
wire 冻结区届时以 v6 形式解冻（v5 严格等值哲学不变，v6 同样干净断）；**D3 = 全批 A1–A4**
（A4→A2→A1 顺序开工，A3 等遥测）。另 **F1/F3 缺省值都修**（中继 idle 2→4min、
janitor unpaired_ttl 5→10min）。品牌已定：信鸽直传，见文首命名注。

---

## 一、参照物解剖：Syncthing 是怎么做的

### 1.1 五层栈

```
┌──────────────────────────────────────────────┐
│ 同步本体   索引交换(INDEX/INDEX_UPDATE) + 块交换(REQUEST/RESPONSE)  │ BEP v1
├──────────────────────────────────────────────┤
│ 会话认证   TLS 1.3+ 双向证书、Device ID = SHA-256(证书DER)         │
├──────────────────────────────────────────────┤
│ 连接管理   多拨号器优先级、多活连接、升级阈值、双侧同时开拨          │ lib/connections
├──────────────────────────────────────────────┤
│ 发现       全局(HTTPS) / 本地(UDP广播) / 中继池(内置)  三层         │ specs/*disco*
├──────────────────────────────────────────────┤
│ 中继       单 TCP 双模式、会话密钥、不透明字节管道                   │ relay-v1
└──────────────────────────────────────────────┘
```

### 1.2 发现：三层各管一段

| 层 | 机制 | 关键参数 | 出处 |
|---|---|---|---|
| 全局发现 | HTTPS POST 公告 `{addresses[]}` / GET `?device=<id>` 查询；**公告方证书认证**（服务端由证书推导 Device ID，防冒名）；服务端可回 `Reannounce-After` / `Retry-After`，超频 `429` 节流 | 空地址 `tcp://:22000` 语义=用公告源 IP；服务端证书用 **id 参数钉扎**（不依赖 CA） | `globaldisco-v3.rst` |
| 本地发现 | UDP 广播/组播公告，**无请求-应答**（只有 Announcement 单向消息） | 端口 **21027**；IPv4 广播 `255.255.255.255`、IPv6 组播 `ff12::8384`；magic `0x2EA7D90B`；30–60s 一发，`instance_id` 变化=对端重启 | `localdisco-v4.rst` |
| 中继发现 | 中继地址随配置下发（`relay://host:port/?id=<中继DeviceID>`），与发现服务器同池 | 中继身份也走 Device ID 钉扎 | `users/relaying.rst` |

### 1.3 连接管理：与信鸽**哲学相反**的一组设计

| 维度 | Syncthing | 信鸽直传（现状） |
|---|---|---|
| 路径顺序 | **直连优先**：拨号器按优先级（LAN TCP < WAN TCP < WAN QUIC < relay，数值小者优），relay 是最差拨号器兜底 | **中继先行**：relay-first + 后台打洞升级直连（先通后优，`client.go:431-453`） |
| 多活 | **允许同时多连接**（`allowsMultiConns: true`），保留次优路径作热备，`ConnectionPriorityUpgradeThreshold` 控制「多好才值得换」 | 单路径，`MsgSwap` 在**文件边界**换源（`transfer.go:357-384`） |
| 开拨时机 | 双侧**同时开拨**（listener 先起、connect 后发，注释明言 "punch through"） | UDP **同时打洞**（AEAD 探针 80ms 周期，`punch.go:321`）——同思想，信鸽更激进（反射器给公网映射） |
| 空闲保活 | BEP `PING` 每 **90s**（防 NAT 超时）；`DOWNLOAD_PROGRESS` 每 5s | 信令/中继各有 ping 与 idle timeout（`signaling`、`relay.go:30-45`），数据面靠 QUIC keep-alive |

**判断**：信鸽的打洞（带反射器的主动开洞）比 Syncthing 的「双侧同时 TCP/QUIC 拨号」更强；
Syncthing 的**多活热备**与**升级阈值语义**是信鸽没有的——中继升级直连成功后立刻弃中继，
直连抖动时没有热备路径，这是 A3 要补的课。

### 1.4 中继：不透明管道（信鸽已同构）

`relay-v1`：单 TCP socket，**首字节 `0x16` 判模式**（TLS 握手首字节=协议模式，否则会话模式）。
协议模式（TLS，按 Device ID 认证）负责 `JoinRelayRequest` 常驻等待 `SessionInvitation{sessionKey}`；
会话模式拿 32B `sessionKey` 换 `ResponseSuccess` 后进入**纯字节互拷**——中继完全不看内容
（信鸽中继 token=PAKE 派生、服务端只见密文，`relay.go:67,255-279`，同构已达成）。
**可借鉴**：Syncthing 中继是**池**（多个 `relay://` 按优先级择优、可自建可公共），信鸽是单中继
（registry `/health` 自发现一个端口，`client.go:213-219`）⇒ A2。

### 1.5 同步本体：BEP 的四件套（信鸽的**空白区**）

| 件 | 机制 | 关键参数 |
|---|---|---|
| 握手 | TLS 后先交换 `Hello{device_name,client_name,client_version}`，认证不过立即断 | magic `0x2EA7D90B` |
| 索引交换 | `CLUSTER_CONFIG`（首帧，声明文件夹/设备/index_id/max_sequence）→ `INDEX`（全量快照）/ `INDEX_UPDATE`（**增量**：只发 sequence 更高的部分） | 64-bit 随机 `index_id`（重置索引时换新）；`sequence` 单调递增驱动 delta |
| 块交换 | 收端算差 → `REQUEST{folder,name,offset,size,hash}` → 发端 `RESPONSE{data\|错误码}` | 块大小 128KiB–16MiB 二次幂，**「<2000 块」规则**选最小够用档；块哈希随 `FileInfo.blocks` 下发 |
| 版本/冲突 | `version` = 版本向量（64-bit 设备前缀 + 计数器），`folder+name+version` 唯一钉住内容；`modified_by` 短 ID；冲突=双方各自递增向量后并存（生成冲突副本） | `sequence` 支撑增量索引；`DOWNLOAD_PROGRESS{APPEND/FORGET}` 公告部分可用块 |

帧格式（供对照）：`u16(headerLen) ‖ protobuf Header{type,compression} ‖ u32(bodyLen) ‖ body`，
可选 LZ4；消息 type 0–7 固定；单消息上限 500MB。**注意**：BEP 是 protobuf + LZ4，
信鸽 wire 是 JSON body + zstd（`klauspost/compress` 已是依赖）+ 1MB 单帧上限——
Layer B **不引入 protobuf**（§3.2 不借清单）。

### 1.6 身份

Device ID = **SHA-256(证书 DER)** → base32 展示；v2.0 起底层是 Ed25519 自签证书
（此前 ECDSA/RSA）。证书即身份 ⇒ 天然支持「服务端证书钉扎」「中继身份校验」「公告方认证」三处复用。
信鸽：`node_id` = **Ed25519 公钥 hex**（`client.go:60-71`），签名租约注册——同构，缺的只是**展示层**
（短 ID/校验位，A4）。

---

## 二、现状对照：信鸽已有什么、缺什么

### 2.1 概念对照表

| Syncthing 概念 | 信鸽直传现状 | 结论 |
|---|---|---|
| Device ID | ✅ `node_id`（Ed25519 公钥），长期身份存盘 `~/.fcb-p2p/node.key` | 同构；缺短格式展示 |
| 设备添加/持久设备表 | ⚠️ 在线名录 `GET /v1/directory`（opt-in）+ 密封邀请信箱（`mailbox.go`）；**无持久设备表**，每次 send/recv 都是一次性进程 | Layer B P1 的地基 |
| 全局发现 | ✅ registry 公告/解析 + DNS SRV + HRW 多注册中心链（`discover.go:55-129`） | 比 Syncthing 的单服务器公告强（多源 failover） |
| 本地发现 | ❌ 无（LAN 候选只在配对后由双方交换，且配对本身依赖 registry） | **A1** |
| 中继池 | ❌ 单中继（`/health` 自发现端口） | **A2** |
| 连接优先级/多活 | ⚠️ 有先通后优 + 后台升级（`client.go:687,738`），无多活热备、无升级阈值语义 | **A3** |
| 保活纪律 | ⚠️ 各层有自己的 ping/idle，未按「NAT 映射不失活」口径系统核对过 | **A5** |
| 文件夹 Folders | ❌ 无 | Layer B |
| 索引交换 Index | ❌ 无（v5 只有**传输前**的 manifest 分片，`transfer.go:261`） | Layer B P2 |
| 块交换/块级增量 | ❌ 无（64KB chunk 流是**顺序推**，无块哈希索引、无按需拉块；「增量」只有 `.part` 偏移续传） | Layer B P3 |
| 版本向量/冲突 | ❌ 无 | Layer B P4 |
| 文件系统 watcher | ❌ 无（唯一常驻循环是邀请信箱轮询 `invite.go:174-187`） | Layer B P4 |
| DHT | ❌ 明确非目标（README.md:104、PRODUCT.md:108） | 不借（§3.2） |

### 2.2 三重约束（Layer B 的真正门槛）

1. **维护模式**：`docs/PRODUCT.md:27-39`（2026-10-16 拍板）——直传面**只修 bug、安全与兼容性，
   不做新特性**；历史豁免仅三条（投递到柜桥、配对码、p2p#51 可观测面）。
   Layer A/Layer B 都是新特性 ⇒ **必须先有 D1/D3 豁免拍板**，否则规划无法开工。
2. **wire 冻结**：`internal/wire/**` 是破坏性冻结区（PRODUCT.md:109），v5 起严格等值协商
   （`protocol.go:77-83`）。给同步加消息类型=动 wire=每次演进都升 major——
   这就是 §6 要独立拍板 D2 的原因。
3. **车队分裂**：NAS 随包 `P2PC_REF` 冻结在 **v0.10.0（wire v4）**，主线已 v5 且删净兼容逻辑；
   `pigeonbox/pigeonbox#517`（Beam v5 随包切换）**12-18 soak 到期后才动**。
   ⇒ **Layer B 任何实现都必须排在 #517 收口之后**，否则做出来一半车队跑不了（严格等值 ⇒ v4 端直接被拒）。
   Layer A 同理：Release 独立下载用户立即受益，NAS 用户要等 #517。

### 2.3 一个产品层判断

PRODUCT.md 拆分拍板（2026-10-16）给直传的定位是「**站长自己的设备，两端安装，双方在线·配对·会话式**」。
Syncthing 式同步的用户**恰好就是这个画像**（NAS ↔ 桌面 ↔ 笔记本互备）——Layer B 不违反拆分定位，
只违反维护模式这条**运营约束**。而「异步投递·口令取件」的快递柜场景（PigeonBox 主产品）
与同步无关，边界依然清晰。

---

## 三、判断：借什么、不借什么

### 3.1 借（Layer A，五项）

| # | 借什么 | Syncthing 依据 | 信鸽改动面 | 为什么值得 |
|---|---|---|---|---|
| A1 | **本地发现**：同网段 UDP 公告，registry 挂了/无外网也能配对 | localdisco-v4：单向公告、30–60s、instance_id 探重启 | 新增 `internal/beacon`（对齐仓内已有 `internal/reflect` 的魔串风格）；公告载荷=**口令哈希的盲化形式**（不能明文广播口令哈希，否则同网段可抢配对——与 registry `resolve` 的 per-hash 限流防线同理，p2p#37/#46 教训在前） | NAS 内网场景（OpenWrt/fnOS）**registry 是可选组件**，断外网时直传今天完全不可用 |
| A2 | **中继池**：多中继按延迟/优先级择优 + failover | relay 可多池、按优先级选；PUBLIC-NODES.md 已把该模式列为行业模板 | registry `/health` 扩为中继列表；客户端拨号器组 | 单中继=单点；p2p#39（反射器静默停摆）证明过基础设施单点的痛 |
| A3 | **多活热备 + 升级阈值**：中继升级直连成功后**不立刻拆中继**，保留为热备 | `allowsMultiConns`、`ConnectionPriorityUpgradeThreshold`（`service.go:348-372`） | `establish()` 状态机扩展（`client.go:525`）；消耗 = 中继侧占用翻倍（relay.go 已有活动信道上限 1024，需评估） | p2p#51 遥测已能量化直连抖动；没有热备=直连一抖就整会话重来 |
| A4 | **身份展示**：短 ID + 校验位，配对屏显可比对 | Device ID base32 短格式（device-ids.rst） | `cmd/p2pc` 输出与 p2pc-web 配对页（S） | 今天防换人靠 resolve 交叉核对（`client.go:904-906`，机器对），**人对不了**；口令 4 位配对码已有人因入口，缺屏显核对 |
| A5 | **保活/公告纪律核查**：按「NAT 映射不失活」口径逐层核对 ping/idle/重公告 | BEP PING 90s；globaldisco Reannounce-After/429 语义 | 核查报告 + 必要的常量修正（不加 CLI 旗标，沿 p2p#51 的 env 注入口径） | 低成本体检；P39/48 类「静默失效」是本仓惯性缺陷 |

### 3.2 不借（防 scope 蔓延）

| 不借 | 为什么 |
|---|---|
| **DHT** | README.md:104 + PRODUCT.md:108 **两次拍板的非目标**；信鸽的信任根是口令/配对，DHT 解决的是「无服务器发现」，而 A1（本地发现）已覆盖真实场景（内网） |
| **protobuf + LZ4 帧** | BEP 的帧格式。信鸽 wire 已是 JSON+zstd（zstd 依赖已在），换 protobuf=新依赖+全量重写+破坏双端——零收益 |
| **离线传输 / 文件中转存储** | 非目标不变；Syncthing 本身也要双端在线才同步（它只是持续重试），Layer B 不违反这条 |
| **Introducer 自动加设备 / 自动接受共享** | Syncthing 的便利特性，但信鸽的安全模型是「口令即身份、显式配对」；自动引入会稀释配对确认（p2p#48 仿冒教训在前） |
| **文件夹级加密（untrusted 设备）** | BEP 的 `encryption_password_token` 是给不可信设备的；信鸽设备=站长自己的设备，暂无此威胁模型，留到真有需求再议 |
| **GUI/REST 全家桶** | 信鸽已有 p2pc-web（SSE 进度、事件流），够用；不镜像 Syncthing 的 GUI 架构 |

### 3.3 Layer B 的产品理由与风险（给 D1）

**理由**：① 用户画像吻合（§2.3）；② 数据面全部现成（打洞/QUIC 多流/中继/AEAD/分块/压缩/校验/
断点续传），Syncthing 花多年建的「连接层」信鸽已有且部分更强；③ 快递柜（异步）与同步（常驻）
是互补的两条腿，且同步只在站长自己的设备间跑，不碰匿名面。

**风险**：① 维护模式拍板被推翻的政治成本（这是拍板本身要回答的）；② 规模是 **5×L**，
且 P2–P4 是协议+状态机+并发的深水区，本仓惯性缺陷（静默失效类，p2p#38/#39）在此类
常驻状态机里代价最高；③ **安全模型升级**——今天信任是**每会话**的（PAKE+一次性口令），
同步要求**持久信任**（设备表+撤销），被盗设备密钥=持续访问权，必须设计撤销与审计（P1 范围内）；
④ 车队分裂窗口（§2.2）。

---

## 四、Layer A 明细（豁免 D3 后可立即开工）

> 共同约束（沿 p2p#51 豁免的成熟口径）：**不加 CLI 旗标**（env 注入）、**不改 wire 字节布局**、
> **不新增第三方依赖**、**缺省行为逐字不变**（新增能力必须是「默认关或纯增益」）。

| # | 范围 | 验收判据 | 规模 |
|---|---|---|---|
| A1 | `internal/beacon`：UDP 公告（端口对齐 21027 风格、magic 魔串沿 `reflect` 惯例）、30–60s 周期、`instance_id` 语义；**载荷盲化**（口令派生盲值，防同网段枚举抢配对）；与 registry 配对流程二选一自动降级 | 断 registry 冒烟：同网段 send/recv 全流程通；跨网段行为与今天逐字节一致；盲值不可反查口令的单测 | M |
| A2 | registry 下发中继列表（`/health` 扩展字段，向后兼容=单元素列表即旧行为）；客户端按 RTT/优先级择优 + 失败顺延 | 单中继宕机演练：会话自动换中继成功；`relay.go` 治理上限（1024 活动信道）压测不破 | M |
| A3 | `establish()` 支持热备路径：直连升级成功后中继连接保留 N 秒/至直连稳定阈值（env 注入，缺省=现状即升级即拆）；升级阈值语义对齐 `ConnectionPriorityUpgradeThreshold` 思想 | 缺省行为单测=逐字等于现状（p2p#51 对账方法复用）；开启热备后 p2p#51 指标 `p2p_direct_upgrade_*` 无回归 | M |
| A4 | `p2pc` 配对输出与 p2pc-web 配对页增加双方短 ID 屏显（base32 短格式+校验位）；不改协议（纯展示层） | 形态锁测试锁输出格式；`--json` 事件流增字段（向后兼容：旧字段不动） | S |
| A5 | 核查清单：wire 层/信令 WS/中继/registry 租约/QUIC keep-alive 的 ping、idle、重连、重公告参数 vs「NAT 映射 30–120s 不失活」口径 | 核查报告落 `docs/`；必要常量修正走单测钉住缺省值 | S |

---

## 五、Layer B 分期路线（D1 通过后执行）

### 5.0 前置（硬门槛）

1. **#517 收口**：Beam v5 随包切换落地（12-18 soak 到期后），车队 wire 统一——否则同步协议
   在 v4 端根本无法承载（严格等值）。
2. **D2 拍板**：同步协议承载方案（§6）。
3. **安全设计评审先行**：持久信任 + 撤销 + 审计（§3.3 风险③）是 P1 的一部分，不是事后补丁。

### 5.1 五期

| 期 | 范围 | 关键设计点 | 判据 | 规模 |
|---|---|---|---|---|
| **P1 设备表与常驻连接** | `p2pc sync` daemon 形态（或 `p2pcd`，D2 细化时定）；持久设备表（`~/.fcb-p2p/devices.json`：node_id、名称、信任状态、撤销标记）；首次配对升级为**持久信任**（PAKE 会话密钥→长期设备密钥交换，复用密封邀请的 X25519 推导 `sealed.go`）；常驻重连+退避（复用邀请轮询 `invite.go:174` 的租约心跳形态） | 断网 1h 恢复自动重连；撤销设备后 1 个心跳周期内被拒；设备表单测覆盖 TOCTOU（p2p#40 教训） | L |
| **P2 索引交换** | 同步子协议 v0（D2 方案）：`hello{proto,folders}` → `index{folder,entries[]}` 全量 / `index_update` 增量；条目=路径/大小/mtime/块哈希表/版本；**分片沿 v5 manifest 的 `splitManifestEntries` 形态**（512KB 目标片）；索引存本地（第一版可 JSON 文件，sqlite 列为候选——**新增依赖需单独拍板**） | 双端索引收敛测试（随机文件集，含删除/改名）；增量只发变化条目（断言消息数 < 全量）；1 万条目索引分片不破 1MB 帧上限 | L |
| **P3 块交换与块级增量** | `request{file,offset,size,hash}`/`response` 拉块模式（替换/并存于今天的顺序推）；块大小走 **<2000 块规则**（128KiB 起，对齐 transfer.go 现有 64KB/256KB 档做映射）；块哈希复用 sha256 校验管线（`transfer.go:850-902`）；多流并行复用（`maxDataStreams=3`）；中继路径=单管道，块交换走单流+应用层流水线（不改 relay 单管道结构） | 部分损坏/半截文件只重传坏块（断言重传字节数 < 全量）；断点跨会话续传；中继路径吞吐不低于现状顺序推的 80% | L |
| **P4 扫描/watcher + 版本向量 + 冲突** | 扫描器（周期全扫起步，watcher 列为增项：macOS FSEvents/inotify **需新依赖，单独拍板**）；版本向量（64-bit 设备前缀+计数，对齐 BEP 语义）；冲突=双方递增后并存，生成冲突副本（`name.sync-conflict-...` 风格）；删除传播 | 冲突矩阵测试（双端同时改、离线窗口交叉改、删除-修改交叉）；冲突副本不丢数据（属性测试）；watcher 缺失时周期扫描的 RPO 可接受性写进文档 | L |
| **P5 产品化** | p2pc-web 同步面板（复用 SSE 事件流形态）；`--json` 事件扩展；随包钉版走列车（禁绕列车手改，PRODUCT.md Phase 2 ② 教训）；安全评审+威胁模型文档；COMPAT-MATRIX 加同步协议格点 | NAS 三仓 CI 冒烟含同步格点；威胁模型文档过评审；六平台 Release 二进制全绿 | M |

**依赖关系**：`#517 → D1/D2 → P1 → P2 → P3 → P4 → P5`。P1 与 A 组可并行（A 组不依赖 D1，
只依赖 D3）。

---

## 六、协议承载决策（D2）——三选项对比

| | 选项 1：wire v6 加同步消息 | 选项 2：**传输复用、帧层新立**（推荐） | 选项 3：现有 11 种消息拼装 |
|---|---|---|---|
| 做法 | 在 `internal/wire` 加 type 12+，协商升 v6 | 复用打洞/QUIC/中继/PAKE **建立链**，其上新开独立帧协议（自己的 magic+版本协商），跑在专用 QUIC 流/独立中继会话上 | 用 `MsgMeta`/`MsgChunk` 的 JSON body 塞同步语义 |
| wire 冻结区 | ❌ 每次同步演进都动冻结区、都升 major | ✅ wire v5 一字不动 | ✅ 不动 type，但语义超载 |
| 版本节奏 | 同步与直传**绑死**（同版协商，v5 教训：一破坏全 fleet） | 同步**独立版本协商**（等值口径可沿用 v5 哲学），直传 v5 不动 | 无版本可言，演进即破坏 |
| 中继路径 | 单管道可复用 | 需设计：同步会话用自己的 relay token 开独立会话（`relay.go` 已支持任意 token 配对，零改动） | 单管道内交织，控制/数据互相阻塞 |
| 工程量 | 中（但长期成本高） | 中偏大（一次立框架） | 小（但技术债立现） |
| 依赖 | 无新依赖 | 无新依赖（帧格式沿 wire 的 JSON+zstd 惯例） | 无新依赖 |

**推荐选项 2**，理由：① 与 v5「破坏=干净断」的哲学一致，但把破坏面**限在同步协议自己的版本**上，
直传 fleet 不再被同步演进绑架；② wire 冻结区、互操作矩阵、形态锁全部原样保留（负对照不破）；
③ 中继会话天然支持第二条管道，`relay.go` 治理参数复用；④ 将来同步协议可以按自己的节奏
走到 vN，而直传 wire 稳在 v5——这正是 Syncthing「BEP 十年一字不改（v1 至今）」的结构红利。

**附带约束**（无论选哪个）：同步协议**不引入 protobuf**；帧格式沿 `u32(len)‖nonce‖ciphertext`
的 AEAD 习惯（密钥=PAKE/HKDF 派生新标签 `sync/vN`，`wire.go:180-190` 的 `DeriveKey` 直接复用）；
单帧上限沿 1MB + 分片（v5 manifest 形态）。

---

## 七、验收判据（汇总）

1. **豁免先行**：D1/D3 未拍板前，Layer A/B 不开一行实现代码（对齐 v5 设计稿「评审通过前不写协议代码」纪律）。
2. **缺省不变**：Layer A 全部项在不配置时行为逐字等于现状（p2p#51 的 21 组对账方法复用）。
3. **wire 零改动**：`internal/wire/**` 与 `TestNoVersionCompatSneaksBack`、形态锁测试在 Layer A 全程
   一字未改且全绿；Layer B 走选项 2 时同样零改动。
4. **车队门槛**：Layer B P1 开工前，#517 已收口且 `release/train.yaml` 的 `p2pc_ref ≥ v0.13.0`。
5. **安全**：P1 的持久信任设计过评审；设备撤销有测试；A1 盲值不可反查口令有负对照。
6. **每期判据**见 §5.1 表（红=停，不进下一期）。

---

## 八、拍板项

| # | 问题 | 选项 | 我的建议 |
|---|---|---|---|
| **D1** | 是否立项 Layer B（持续同步）？= 是否解除/修订 `PRODUCT.md` 维护模式 | A 立项并修订维护模式（同步成为第二豁免方向）／ B 只做 Layer A，Layer B 无限期搁置／ C Layer B 转 PigeonBox 主产品立项 | ~~A（带需求验证闸）~~ **【已拍板 2026-12-13：A 全量——P1–P5 全排期，不设 P2 前需求验证闸】**；P1 仍硬前置 #517（12-18） |
| **D2** | 同步协议承载方案 | 见 §6 三选项 | ~~选项 2~~ **【已拍板 2026-12-13：选项 1——wire v6 加同步消息】**（原推荐选项 2 未被采纳；P2 启动时走破坏性变更流程，冻结区以 v6 形式解冻，v5 严格等值哲学不变） |
| **D3** | Layer A 五项豁免范围 | A 全批（A1–A5）／ B 只批 A1+A2（发现/中继，纯基础设施）／ C 不批 | **【已拍板 2026-12-13：全批 A1–A4】**（A5 已随 p2p#91 完成；A3 多活热备另挂 p2p#51 遥测数据，数据到位再放行）——按 A4→A2→A1 顺序开工 |
| ~~D4~~ | ~~品牌名~~ **已定（2026-12-10）**：沿用「信鸽直传 / PigeonBeam」，`PRODUCT.md` 品牌约定不动，无更名影响面 | — | — |

---

## 附 A：出处

- **Syncthing 规范**（`syncthing/docs` 仓 `specs/`，2026-12-10 拉取）：`bep-v1.rst`（891 行，
  消息类型/块规则/版本向量/帧格式）、`globaldisco-v3.rst`（公告/查询/429/证书钉扎）、
  `localdisco-v4.rst`（21027 端口/组播地址/magic/30–60s）、`relay-v1.rst`（双模式/0x16 判别/sessionKey）、
  `users/relaying.rst`（E2E 加密过中继）、`dev/device-ids.rst`（SHA-256(证书DER)/Ed25519）。
- **Syncthing 源码**：`lib/connections/service.go`（优先级拨号 `:348-372`、多活 `allowsMultiConns`、
  双侧同时开拨注释 `:220`）、`lib/connections/{tcp,quic,relay}_dial.go`（LAN/WAN 优先级）。
- **信鸽直传仓**（`pigeonbox/p2p`，勘察于 v0.14.0 / `refactor/p2pcweb-event-bus@a4dde83`）：
  `docs/PRODUCT.md`（维护模式 `:27-39`、wire 冻结 `:109`、非目标 `:108`、品牌 `:84-86`）、
  `README.md:85,104`（能力面一句话/非目标）、`internal/client/{punch,transport,transfer,protocol,discover}.go`、
  `internal/{relay,registry,signaling,reflect}/`、`internal/wire/wire.go`（11 消息类型、1MB、HKDF）。
- **约束/台账**：`pigeonbox/pigeonbox#517`（Beam v5 随包切换，12-18）、p2p#51（豁免先例与遥测指标）、
  p2p#37/#39/#40/#46/#48（安全与静默失效教训，A1/P1 设计依据）。

*规划稿完。D1–D3 拍板后：D3 批则 Layer A 开 PR；D1 批则 §5.0 前置启动、D2 定稿后 P1 立项。*
