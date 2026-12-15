# 信鸽直传（PigeonBeam）同类项目对照与能力补齐规划（2026-12-16）

> **状态：已拍板（2026-12-16 用户授权「你来吧」：R1–R6 全按建议通过，进入执行）**。
> R1 体验小包按序开工；R2 并入 Layer B P1 scope（仍等 hub#517）；R3 文本/剪贴板并入 wire v6；
> R4 先走 p2pc-web LAN+二维码轻接入；R5 PQ/SAS 只登记 watch；R6 安排对标实测。
> **基线**：p2p 仓 `origin/main` @ `ce1f1ce`（`v0.18.0-2-gce1f1ce`，2026-12-14；v0.18.0 于 12-13 发布，13 资产）。
> Layer A 已交付（A1 本地发现 / A2 中继池 / A4 短 ID / A5 核查闭环，#88–#90 关单）；A3 多活热备挂
> p2p#92（等遥测）；Layer B（P1–P5）已立项（D1 12-13）并拍定 **D2=wire v6 加同步消息**，P1 硬前置
> **hub#517（Beam v5 随包切换，12-18 soak 到期）仍未收口**；p2p 仅余 2 张 OPEN 单（#92 / #93）。
> **数据日期**：2026-12-16。同类项目元数据取自 GitHub API，功能事实取自各项目 README / 协议文档 /
> 源码（见附 A）；未核实的格子标 `—`，不臆造。
> **与前稿关系**：`2026-12-10-pigeonbeam-syncthing-evolution-plan.md` 是「向 Syncthing 借课」的
> Layer A/B 规划（已拍板）；本稿把视野扩到**全部同类产品**（会话直传 / 局域网 / 浏览器 / 持续同步 /
> 自设备网络 / OS 原生），找剩余差距与补齐路线，**不重开已拍板项**。

---

## 〇、一页结论

**一句话定位**：在「**无账号 · 跨网络 · 会话式 · 可全栈自建**」这一格，信鸽直传的数据面/安全面已经是
同类里最完整的一档（PAKE + 主动 UDP 打洞 + 中继池 + 多注册中心 HRW + 盲值 LAN beacon + 断点续传 +
多流 zstd + 可观测/自检 + 六平台二进制）。**剩余差距不在传输，而在产品面**：

| 差距 | 谁做得好 | 我们现状 | 已在规划内？ |
|---|---|---|---|
| **G1 持续同步 / 设备表** | Syncthing、Resilio | 无（一次性会话模型） | ✅ **Layer B P1–P5 已立项**，等 hub#517；不重复立项 |
| **G2 移动端 / 系统级入口** | LocalSend、AirDrop、Quick Share、Taildrop、KDE Connect | 无原生 App、无分享面板/托盘（仅 CLI + 本机浏览器页） | ❌ 新缺口，**最大的结构性差异** |
| **G3 免码发现 / QR / 可信设备列表** | LocalSend、PairDrop、Warpinator、KDE Connect（自动出现）；Croc/qrcp/PairDrop（QR） | A1 仅**配对窗口内盲广播**，无附近列表/无 QR；directory+mailbox 是一次性邀请 | ◐ 地基在 P1；**QR + opt-in presence 建议补** |
| **G4 文本/剪贴板 + CLI 便利 + 代理** | Croc（--text/管道/--exclude/--overwrite/--rename/--socks5）、Wormhole（短文本）、PairDrop/KDE Connect（文本/剪贴板） | 仅文件/目录；无 --text / 管道 / 排除 / 代理支持 | ❌ 小成本、高感知；文本需协议面（并入 v6） |
| **G5 零安装浏览器对端** | PairDrop、FilePizza、Croc（getcroc.com） | **已有半成品**：p2pc-web「浏览器直下」15min 一次性链接（Range/zip）、PigeonBox 投递到柜取件码；但默认回环监听、无 QR、未在 LAN 场景产品化 | ◐ 打磨现有即可，**不造 WebRTC 浏览器 P2P** |
| **G6 可达性/多路径运营** | Croc 2026 已切 Tailscale **Tailcat/MagicSock/DERP**（PAKE 后直连 UDP 提升）；Tailscale DERP | 自有反射器打洞 + S1/S3 对称 NAT 系列 + 中继池；A3 多活热备挂 #92 | ◐ A3 在案；建议补**对标实测**喂数据 |
| **G7 安全演进** | Croc：PQ hybrid PAKE（P-384/ML-KEM-1024 草案）+ `--confirm` SAS 两词 | PAKE（schollz/pake SIEC）+ A4 短 ID+校验位；无 PQ/SAS | ❌ 观察项，**不进 wire v6 首批** |
| **G8 版本车队摩擦** | 多数竞品长期兼容 | v5 严格等值；NAS 仍钉 v4（v0.10.0）等 #517 | ⚠️ 有意拍板，不回头；按流程等 #517、v6 一次性升 |

**建议的三笔投入**（详见 §五）：
1. **体验小包（R1，S–M，wire 零改动）**：p2pc-web 页面 QR（口令/配对码/浏览器直下链接）、p2pc-web LAN
   轻接入（一次性二维码登录 + 默认回环不变）、CLI 便利（排除/覆盖/改名/管道/env 代理）——对标
   LocalSend 高赞 #189（QR 63👍）与 Croc 的 CLI 便利面；**需维护模式新豁免拍板**。
2. **Layer B P1 扩范围吸收「可信设备列表 + QR 设备配对 + opt-in 近场 presence」**（不另立项；P1 本来
   就要做设备表/持久信任/安全评审，#517 后动）。
3. **移动端走「先用 p2pc-web LAN 轻接入，再按需求验证决定是否做原生」**（R3 拍板项）；不先造 iOS/Android。

**明确不借/不做**：DHT、protobuf 帧、云中转/离线暂存（Croc store / Wormhole.app 类；PigeonBox 快递柜
已覆盖，属另一产品面）、WebRTC 浏览器 P2P（PairDrop/FilePizza 赛道）、Introduced/自动接受、文件夹加密、
GUI 全家桶、更名。

---

## 一、同类项目全景（2026-12-16 实取）

> 星数仅作热度参考（跨类型不可直接比）；版本号为 12-16 当日 `releases/latest`（无 Release 对象的标仓库活跃度）。

### 1.1 会话式直传（口令/代码配对，CLI/协议向）——**我们的直接赛道**

| 项目 | 热度/最新 | 模型 | 2026 年关键能力 | 明显短板 / 对我们的启示 |
|---|---|---|---|---|
| **Croc** | 41,175★ / v11.7.3（12-14） | CLI + Web + 第三方 iOS App；PAKE 三词码 | **数据面已大改**：`--transport auto` 在 PAKE 后建 Tailcat 节点身份 → Tailscale 用户态 WireGuard（MagicSock）：**起步走 DERP，NAT 打洞成功即提升为直连 UDP**；对浏览器/旧端/失败回落 croc relay。`--text`、stdin/stdout 管道、QR（`send --qr` → getcroc.com web 接收）、`--exclude`/`--overwrite`/`--rename`、`--socks5`、断点续传、多文件/目录、自定义码。**安全**：`--pake auto` 增 **P-384/ML-KEM-1024 混合后量子 PAKE**（未审计草案）、`--confirm` SAS 两词核对。**扩展面**：`croc store` 加密临时存储、`croc ssh` 共享终端、share links、可自建 relay/web/store。 | **最该盯的直接竞品**：把「打洞」「QR」「Web 接收」「文本」「CLI 便利」「PQ 草案」一次补齐；单人中继有成本教训（PUBLIC-NODES 引过）。我们差分：全栈自建 p2pd（注册+信令+反射器+中继+admin/metrics）、盲值 LAN beacon、中继池、PigeonBox 桥、严格版本。 |
| **Magic Wormhole** | 23,166★ / 无 Release 对象（仓库 12-10 活跃） | 库 + CLI；SPAKE2 词码 | 两服务器模型（mailbox + transit relay）；优先尝试直连、失败走 transit；文件/目录/**短文本**；词码 tab 补全、一次性。 | 配对服务器是必需件；无主动 UDP 打洞；无断点续传（未核实）。生态以 Python 库为主。 |
| **sendme（n0）** | 1,282★ / v0.37.3（12-11）；底座 **iroh** 13,333★ / v1.7.0 | CLI；**ticket**（长串，非人抄） | QUIC；iroh 负责打洞 + 中继兜底；256-bit node id；TLS；**BLAKE3 校验流式 + 可续传**；文件/目录。 | ticket 不适合口述；无 UI/无文本；是「协议栈/库」参照（我们的手写工程栈对应其 iroh 层）。 |
| **qrcp** | 10,545★ | CLI + 手机浏览器 | 终端印 QR → 手机浏览器从本机 LAN HTTP 服务下载/上传；文件/目录/多文件/zip；HTTP 默认（HTTPS 可选）；随机路径。 | 不是跨网方案；但**QR + 手机浏览器**路径是 LAN 场景的体验标杆（我们 p2pc-web「浏览器直下」只差 QR 与 LAN 绑定）。 |
| OnionShare | 7,273★ | Tor 隐藏服务 | 匿名分享文件/站点/聊天 | 高延迟、威胁模型不同；只作相邻类目记录。 |

**判断**：Croc 已从「中继+PAKE 的 CLI」进化为「PAKE + Tailscale 打洞引擎 + Web + 存储 + 隧道」的多面手；
**直接赛道正在商品化**。信鸽直传的护城河不在单点算法，而在：可全栈自建 + 可观测/自检 + 严格版本安全的
工程纪律 + PigeonBox/NAS 生态。体验缺口（QR/文本/移动端/CLI 便利）不补，会在用户第一眼比较时吃亏。

### 1.2 局域网图形化与浏览器方案——**体验标杆，但不同赛道**

| 项目 | 热度/最新 | 模型 | 关键能力 | 短板 / 启示 |
|---|---|---|---|---|
| **LocalSend** | 104,108★ / v1.19.1（12-12） | 全平台原生 App（Win/macOS/Linux/Android/iOS/Fire OS）；REST + HTTPS | 组播 UDP 发现（HTTP 扫描兜底），端口 53317；证书 SHA-256 指纹 + 可选 PIN；文件/目录；**完全不需要外网/第三方服务器**。Top open 需求：#189 **WiFi Direct + QR（63👍）**、#850 蓝牙发现（49👍）、#2523 WiFi Aware（44👍）、#1123 **Tailscale 检测（37👍）**、#2405 自建 Web 版（29👍）。 | **只有 LAN**：用户已在求跨网/Tailscale。**正好是我们最强的格**（可对其讲「LocalSend 的内网体验 + 跨网 + 自建」）。协议 `prepare-upload` 只有 files（无文本字段）。 |
| **PairDrop** | 12,041★（Snapdrop 后继） | 浏览器 WebRTC P2P；Node 信令 | 本地设备自动出现；**持久配对（6 位码/QR）**；临时公共房间（5 字母/QR）；TURN 兜底跨 NAT；文件+**文本**；多文件自动 zip；视频/音频预览；PWA；可自建/自配 TURN。 | 大文件断连/慢（issue #120/#44）；信令加密与设备验证待补（#180）。无原生 App 但「打开浏览器即用」零安装体验强。 |
| **Warpinator** | 1,607★ / master.mint27（12-14） | Linux Mint 桌面 LAN | 组码（缺省 Warpinator，建议改）；mDNS/UDP 发现；TCP 42000/42001；压缩可选；接收需批准；Landlock 沙箱。 | 无断点续传（#169）、无 macOS（#125）、无文件管理器集成（#92）——需求正对应我们已有的续传/跨平台。 |
| **FilePizza** | 10,316★ | 浏览器间 WebRTC | 文件不落服务器；信令服务器撮合；无账号。 | 同 PairDrop 赛道；证明「浏览器零安装」是独立产品面。 |
| **KDE Connect** | 4,266★ | Linux/Android/Windows/iOS 设备套件 | **共享剪贴板**、通知同步、文件/URL 分享、遥控/触控板/SMS；TLS；配对；LAN。 | 不是跨网传输；它定义了「设备套件」预期（通知/剪贴板），但盘子远大于传输，不入我们 scope。 |

### 1.3 持续同步——**Layer B 的对标面（不重复立项）**

- **Syncthing** 91,722★ / **v2.2.0（12-08，含跨设备/跨文件夹块数据越权修复的安全公告）**：BEP v1；
  全局/本地/中继三层发现；TLS 1.3 双向证书 Ed25519 Device ID；多活连接 + 优先级拨号；版本向量/冲突副本；
  不可信设备文件夹加密；版本保留；GUI/多平台。→ 已在 12-10 规划稿逐层解剖，Layer B P1–P5 照单执行。
- Resilio Sync（专有，BitTorrent 系持续同步，选择性同步/加密文件夹/免费档）：商业同类，仅作参照。

### 1.4 身份网络 / 自设备 / OS 原生——**定义「零口令、设备列表、分享面板」的用户预期**

| 项目 | 事实（官方文档） | 对我们的意义 |
|---|---|---|
| **Tailscale Taildrop** | 只能发给**同一 tailnet 自己的设备**（不能发给他人设备；tagged 节点不可用）；设备名寻址；WireGuard 直连/DERP 兜底；中断可续传（约 1 小时内，macOS/iOS 接收端除外）；各平台分享菜单；当前标注 public alpha、需管理员开启。 | 「可信设备表 + 分享面板 + 自动续传」的体验上限；但身份/账号门槛是它的边界——**无账号临时跨组织传，是我们的差异**。 |
| **Apple AirDrop** | Apple 设备、近场 Wi-Fi+BT；联系人/「所有人 10 分钟」；iOS 26.2+ 出现代码提示 +「Other Known List」30 天；系统分享面板。 | OS 级零设置体验标杆；非我们赛道，但「10 分钟可见窗口」与我们 4 位配对码 5 分钟 TTL 语义同构。 |
| **Google Quick Share** | Android 6+ 内建、Windows 10+ 64 位 App（ARM 不支持、三星 PC 除外）；约 5m/16ft 近场；E2E 加密、接收需确认、可见性可控；需 Wi-Fi/蓝牙（排障需定位）。 | 近场分享的默认参照；无远程模式说明。 |
| 微软 Nearby Sharing / 小米·华为·OPPO·vivo 互传 | OS/账号生态内近场分享 | 生态绑定强，不跨平台；只作市场背景。 |
| **Wormhole.app / Send Anywhere** 等 | 云中转/链接/取件码式分享 | 与 **PigeonBox 快递柜**同赛道（异步），不是 Beam 方向。 |

---

## 二、能力对照矩阵

> 图例：● 原生完整 / ◐ 部分或有限 / ○ 无 / — 未核实（不臆断）。依据见附 A。

### 表 A：传输、网络、安全（会话式赛道 + 同步/自设备参照）

| 能力 | 信鸽直传 | Croc | Magic Wormhole | LocalSend | PairDrop | sendme | Syncthing | Taildrop |
|---|---|---|---|---|---|---|---|---|
| 人类可抄配对码 | ● 12 位口令 + 4 位配对码（+短 ID） | ● 三词码/自定义 | ● 词码 | ○ 自动发现无码 | ◐ 6 位设备配对 / 5 字母房间 | ◐ 长 ticket | ○ 设备 ID | ○ 设备名 |
| 跨网络 NAT 打洞 | ● UDP 同时打洞+反射器+IPv6+端口映射+S1/S3 | ● Tailcat/MagicSock：DERP 起步→直连 UDP | ◐ TCP 直连提示+transit | ○ 仅 LAN | ● WebRTC STUN/TURN | ● iroh QUIC 打洞+中继兜底 | ◐ 直拨 TCP/QUIC+relay（无 UDP 打洞） | ● WireGuard 直连，DERP 兜底 |
| 中继兜底（不透明/加密） | ● PAKE 派生 token，服务端只见密文 | ● relay/Tailcat 回退 | ● transit relay | ○ | ● TURN | ● iroh relay | ● relay-v1 | ● DERP |
| 局域网断外网配对 | ● A1 beacon（盲值；断 registry e2e 绿） | ◐ local-only/显式地址 | ○ 需 mailbox | ● 组播发现 | ◐ 需信令服务 | ◐ ticket 先行，可 LAN 直连 | ● 本地发现 | ◐ 数据可 LAN 直连，控制面需在 |
| 全栈自建基础设施 | ● p2pd 单容器（注册/信令/反射器/中继/admin/metrics） | ● relay/web/store | ● mailbox+transit 两仓 | ● 无服务器 | ● 自建+自配 TURN | ◐ iroh relay 可自建（默认公共） | ● discovery/relay 可自建 | ◐ Headscale/DERP 自建，客户端闭源 |
| 断点续传 | ● `.part`+offset 跨会话 | ● | — | — | — | ● BLAKE3 可续 | ● 块级 | ● 中断后 ~1h（macOS/iOS 接收端除外） |
| 块级增量 / 持续同步 | ○ Layer B P2–P4 已批 | ○ | ○ | ○ | ○ | ○（校验流式，非同步） | ● BEP 索引/块/版本向量 | ○ |
| 口令即身份 PAKE | ● schollz/pake SIEC | ● PAKE + PQ hybrid 草案 | ● SPAKE2 | ○ HTTPS 证书指纹/PIN | ○ WebRTC DTLS；信令加密待补 #180 | ● TLS+node id/ticket | ● TLS 1.3 双向证书身份 | ● WireGuard 密钥身份 |
| 身份核对/防换人 | ● A4 短 ID+校验位；口令/配对码 | ◐ `--confirm` SAS 两词 | ◐ 词码即凭据 | ◐ 设备指纹/别名 | ◐ 持久配对设备；verified 待补 | ◐ ticket 承载 | ● Device ID 含校验 | ● tailnet 设备列表 |
| 文本 / 管道 / 剪贴板 | ○ 仅文件/目录 | ● `--text`、stdin/stdout 管道 | ● 短文本 | ○ 协议仅 files | ● 文本（+粘贴） | ○ | ○ | ○ |
| 代理 / 受限网络 | ○ 未发现 SOCKS5/HTTP 代理支持 | ● `--socks5`、`--transport relay` | — | ○ | ● 浏览器代理/TURN | — | — | ● DERP 443/HTTPS |

### 表 B：产品化、发现、生态（含原生/同步参照）

| 能力 | 信鸽直传 | Croc | LocalSend | PairDrop | Syncthing | Taildrop | AirDrop / Quick Share |
|---|---|---|---|---|---|---|---|
| 原生移动端 App / 分享面板 | ○（p2pc-web 是本机浏览器页） | ◐ getcroc.com web；第三方 CrocApp（SwiftUI，App Store） | ● 全平台含 iOS/Android | ● PWA 全平台 | ● Android 等 | ● iOS/Android/桌面 | ● 系统内建 |
| 零安装浏览器对端 / 链接 | ◐「浏览器直下」15min 一次性链接（默认仅回环）+ PigeonBox 投递到柜取件码 | ● getcroc.com 可收可发；可自建 croc-web | ○ | ● 浏览器↔浏览器 | ○ | ◐ 需装 Tailscale | ○ |
| 附近设备自动发现（免码列表） | ◐ A1 仅配对窗口盲广播，无列表 | ◐ local-only/显式 | ● 组播自动发现 | ● 本地自动出现 | ● 本地+全局发现 | ● tailnet 设备列表 | ● 系统分享面板 |
| 持久设备表 / 可信设备 / 撤销 | ○ Layer B P1 已批（等 #517）；现有 directory+mailbox 是一次性邀请 | ○ | ◐ | ● 持久配对（6 位/QR） | ● | ● 账号设备 | ● 账号/设备 |
| 持续同步 / 文件夹 | ○ Layer B P1–P5 已批 | ○ | ○ | ○ | ● | ○ | ○ |
| 文件预览 / 缩略图 | ○（PigeonBox 有预览） | — | ● 协议含 preview | ● 音视频预览 | ○ | — | — |
| QR 码配对 / 链接 | ○ | ● `send --qr` / web / App | ○（高赞需求 #189，63👍） | ● 配对/房间 QR | ○ | ○ | ○（近场面板） |
| 桌面 GUI / 托盘 / 系统集成 | ◐ p2pc-web 本机页，无托盘/原生窗 | ◐ web + 社区 App | ● 原生全平台 + 分享菜单 | ◐ PWA + 分享菜单脚本 | ● GUI+服务+托盘 | ● 各平台分享菜单 | ● OS 原生 |
| 自建 / 私有部署 | ● p2pd 单容器全栈 | ● relay/web/store | ● 无服务器 | ● 自建+自配 TURN | ● | ◐ Headscale 自建 | ○ |
| 生态桥接 / 随包分发 | ● PigeonBox 投递到柜、NAS 三仓内嵌、六平台 Release、Docker | ◐ getcroc.com/CrocApp/store/ssh | ● 商店+包管理器全覆盖 | ● self-host | ● 大量打包 | ● 系统级 | ● 系统级 |
| 异步暂存 / 离线投递 | ◐ 边界外：PigeonBox 快递柜（Beam 本体不做） | ● `croc store` 加密临时存储 | ○ | ○ | ○ | ○ | ○ |

**矩阵读出**：
1. **「跨网打洞 + 无账号 + 自建全栈 + 可观测」四项同时满足的只有我们**（Croc 后两项半满足：打洞靠
   Tailscale 公共 DERP/Tailcat，监控/自检面薄；Wormhole 无主动打洞；sendme 无人抄码）。
2. **体验面上的「标配」已变成：QR、文本、移动端分享面板、附近设备列表、CLI 便利**——其中 QR/文本/CLI
   便利成本最低、感知最强；移动端是最大结构缺口但可以分步。
3. **持续同步是唯一「别人有、我们完全没有」的大面**——已立项（Layer B），不在本稿重复排期。
4. 我们的**独有强项**（要守住、别在追新中弄丢）：PAKE 口令即身份 + 服务端零知识中继、盲值 LAN
   beacon（不泄露 4 位码/12 位口令）、中继池与多注册中心 HRW、严格等值版本与安全负对照文化、doctor/
   metrics/telemetry/`--json` SSE 可观测、PigeonBox 桥与 NAS 随包、A4 短 ID 校验位。

---

## 三、差距判断（按「是否值得补 / 何时补」排序）

### G1 持续同步 / 设备表 —— **已立项，照 Layer B 走，不重复**
- 现状：一次性会话进程；无持久设备表、无索引/块交换、无 watcher/版本向量（12-10 规划稿 §2.1）。
- 计划：Layer B P1（设备表+常驻信任）→ P2（wire v6 索引交换）→ P3（块交换）→ P4（扫描/冲突）→ P5
  （产品化）。硬门槛 hub#517（12-18 soak 到期）；P1 另需安全评审；#93 跟踪。
- 本稿只提一条**范围建议**：P1 的产品面应顺手吸收「可信设备列表 + QR 设备配对 + opt-in 近场 presence」
  （见 R2）——它们与设备表/持久信任同地基，分开做会重复造发现与确认 UI。

### G2 移动端 / 系统级入口 —— **最大结构缺口，需要拍板策略**
- 事实：LocalSend 104k★ 的核心竞争力就是「全平台 App + 分享菜单」；AirDrop/Quick Share/Taildrop/KDE
  Connect 全部系统级；Croc 至少有官方 web 客户端（getcroc.com）与第三方 iOS App；我们只有 CLI 与
  **本机**浏览器页（`p2pc-web` 默认 `127.0.0.1:12348`，监听非回环仅告警，`cmd/p2pcweb/main.go:70,120`）。
- 但定位（PRODUCT.md）：用户是「站长自己的设备（两端安装）」，不是匿名接收方；手机是否算「自己的设备」
  取决于场景（NAS↔桌面↔笔记本是主线，手机→NAS 是强需求但零安装路径已由 PigeonBox 快递柜覆盖）。
- 判断：**先做最低成本「轻接入」**（p2pc-web 绑定 LAN + 一次性二维码登录/直下链接二维码，复用现有
  60 秒一次性配对码与会话 Cookie 机制；见 R1.2），用真实使用数据验证「是否必须原生 App」；原生
  Android（gomobile 包 Go core，foreground service + share intent）作为需求验证后的选项，iOS 更后。

### G3 免码发现 / QR / 可信设备列表 —— **体验标配，部分并入 P1**
- QR：Croc（`--qr`）、PairDrop、qrcp 都有；LocalSend 社区第一高赞需求就是 QR（#189，63👍）。我们
  **零 QR**（源码检索无 qr/二维码实现）。
- 附近设备列表：LocalSend/Warpinator/PairDrop 自动发现并列出设备；KDE Connect 配对后设备列表。我们
  A1 是「仅配对窗口内 3s 一发」的盲广播（`docs/LAN-BEACON-DESIGN.md` §4）——设计正确（隐私优先），
  但用户心智里「打开就看到附近设备」不属于今天的 PigeonBeam。
- 可信设备列表：Layer B P1 本来就要做（#93）；建议把 UI/短 ID/QR 设备配对/「我的设备」页算进 P1 验收，
  而不是只交一个 JSON 设备表。
- 判断：QR 进 R1 小包；presence/设备列表进 P1 扩范围；**默认不自动接受**，保持显式配对（p2p#48 教训）。

### G4 文本/剪贴板 + CLI 便利 + 代理 —— **小成本补齐包**
- 文本/剪贴板：Croc `--text`、Wormhole 短文本、PairDrop 文本、KDE Connect 共享剪贴板；我们只能把文字
  存成文件发。**协议面新增**：v5 冻结区不能动，建议**并入 wire v6（P2）**作为附带的「小消息」消息
  类型（与同步消息同批走破坏性变更流程），而不是在 v5 上打补丁；UI 侧可先做「发送文本 → 自动生成
  .txt 走现有 manifest」的半成品（零协议改动，预期确认后归入文本消息设计，不推荐长期保留）。
- CLI 便利（对标 Croc）：`--exclude` / `--exclude-file`、`--overwrite` / `--rename`、stdin/stdout 管道、
  `--socks5`/env 代理。均不动 wire；代理依赖 `golang.org/x/net` 已在依赖树（indirect），可不新增模块。
- 判断：CLI 便利 + 代理进 R1；文本进 v6 设计清单（拍板项 R3）。

### G5 零安装浏览器对端 —— **已有半成品，别追 WebRTC**
- 事实：p2pc-web「浏览器直下」已实现**一次性令牌链接**：15 分钟 TTL、最多 4 个在席、独立令牌门禁
  （对端浏览器无需主令牌）、单文件支持 Range、目录边压边发 zip、无需注册中心（`cmd/p2pcweb/server.go:129,803`）。
  另 PigeonBox「投递到柜」把收到的文件转存文件柜换 6 位取件码（跨网、异步、真正零安装）。
- 缺口只是产品化：默认回环不可从手机访问（需显式 `--addr` + 安全加固说明）、链接是相对路径展示、
  无 QR。→ 与 R1.2 合并：**p2pc-web LAN 模式 + 二维码直下** = qrcp 级体验，零新协议。
- 明确不做 PairDrop/FilePizza 的 WebRTC 浏览器直连（与 PigeonBox 边界冲突、维护面大、无自建优势）。

### G6 可达性/多路径/性能运营 —— **A3 在案；补一次对标实测喂数据**
- Croc 2026 已把数据面切到 Tailscale 用户态 WireGuard（MagicSock + DERP → 直连 UDP），说明「打洞 +
  中继兜底」在 CLI 工具里已成基线；我们自研的反射器打洞 + S1 并行化/对称 NAT 兜底 + S3 族协商 +
  中继池仍是完整自主可控方案（且不依赖第三方 DERP 公共容量）。
- A3 多活热备（#92）挂 p2p#51 遥测数据：「数据说不是问题就关单」。建议安排一次 S 级**同环境对标实测**
  （croc/LocalSend/sendme/信鸽：直连率、首字节、吞吐、断网恢复），既给 A3 决策数据，也给发布材料。
  纯评测/文档，不动产品面。

### G7 安全演进 —— **观察项，不进 v6 首批**
- Croc 已上「PAKE auto 混合 PQ（P-384/ML-KEM-1024，未审计草案）」与 `--confirm` SAS 核对；Syncthing
  v2.2.0 刚修跨设备/跨文件夹块数据越权——持续同步的攻击面会被安全社区盯得更紧。
- 我们：PAKE（`internal/client/pake.go:22`，schollz/pake SIEC）、wire ChaCha20-Poly1305 + HKDF +
  方向分离 nonce（`internal/wire/wire.go:1-70`）、A4 短 ID+校验位、per-hash 限流、盲值 beacon；P1 的
  持久信任/撤销/审计必须过安全评审（原规划稿硬门槛）。
- 建议：PQ hybrid PAKE 与 SAS 只登记 **watch 项**（先写评估白皮书/威胁模型，不进 wire v6 首批；
  v6 聚焦同步 + 可选文本消息，避免同时动两处深水区）。

### G8 版本车队摩擦 —— **有意取舍，不回头**
- v5 严格等值 + NAS 随包钉 v0.10.0（wire v4）→ 车队分裂到 hub#517（12-18）收口为止；Layer B v6 又会
  是一次破坏性窗口。这是「轻装上阵」的拍板结果（PRODUCT.md Phase 2 ①），**不要为追竞品的长期兼容而
  复活 N-1 兼容**；要做的是把 #517 按时收口、v6 升级流程写清（双端同升、COMPAT-MATRIX 格点）。

### 候补（不排期，记一笔）
- 文件预览/缩略图（PairDrop/LocalSend 有）：p2pc-web 可在 P5 面板顺手做，非优先。
- 分发包管理器覆盖（brew/winget/scoop 等，LocalSend 覆盖极广）：低成本但收益一般，列为 P5 外候补。
- 系统右键/分享菜单（Linux Nautilus/Windows）：「doc + 脚本」级可做，依赖 G2 策略。

---

## 四、我们领先/独有的能力（守住清单）

1. **口令即身份 PAKE + 服务端零知识**：中继 token 由 PAKE 派生，服务端只见密文；中继身份校验走
   长期 Ed25519 节点密钥（`internal/client/pake.go:1-20`、`relay` 治理参数）。
2. **主动 UDP 同时打洞 + 反射器 + IPv6 双栈 + PCP/NAT-PMP/UPnP + S1/S3 族协商**（比 Wormhole 的 TCP
   直指更强；比 LocalSend 跨网）。
3. **盲值 LAN beacon（A1）**：断 registry 同网段全流程（12 位口令流盲值、4 位码流零码材料、按窗口
   发射），隐私与可用性兼顾——Syncthing localdisco 的升级版。
4. **全栈自建 p2pd 单容器**：注册/公告/解析 + WS 信令 + UDP 反射器 + 加密中继 + admin/metrics +
   快照落盘；多注册中心 HRW + DNS SRV；中继池（A2）。
5. **严格等值版本 + 安全负对照文化**：v5 删除兼容逻辑、形态锁/负对照测试、fuzz×6、per-hash 限流、
   XFF 末段、短 ID 校验位向量锁。
6. **可观测/可运维**：`p2pc doctor`、`--json` NDJSON、SSE 事件流、`--log-level`、Prometheus 指标、
   遥测分桶（p2p#51）、TROUBLESHOOTING/KEEPALIVE-AUDIT。
7. **PigeonBox 桥与随包生态**：p2pc-web 投递到柜（6 位取件码）、NAS 三仓内嵌 Beam、六平台静态二进制、
   ghcr 镜像、Release 13 资产。
8. **传输工程**：manifest 分片（解除 1MB 帧上限）、多流（≤3）、zstd（>1MB 自动）、sha256、
   `.part` 跨会话续传、逐文件授权、目录名消毒、文件边界换源（`internal/client/transfer.go`）。

---

## 五、补齐规划（建议分期 / 规模 / 门槛 / 验收）

> 规模沿前稿口径：S ≤ 半天、M 1–2 天、L > 2 天（代理执行，不含人工拍板）。
> **治理约束**：`p2pc`/`p2pc-web` 仍在维护模式（PRODUCT.md:29-43）；Layer B（P1–P5）已批；本稿
> 新增项均需一次新的豁免拍板（或并入已批 Layer B 范围），**拍板前不开实现**；缺省行为逐字不变、
> `internal/wire/**` 零改动、零新依赖（除非单独批）。

### 5.1 总表

| 批次 | 内容 | 规模 | 门槛 / 前置 | 验收判据（摘要） |
|---|---|---|---|---|
| **Phase 0（现在 → 12-18）** | 不写新协议代码：跟踪 hub#517 收口；Layer B P1 安全设计预研（设备表/撤销/审计/信任升级）；A3 遥测数据观察（#92）；可选：对标实测设计 | — | 无（不加功能） | #517 关闭；P1 设计评审材料就绪；#92 数据判据明确 |
| **R1 体验小包**（需新豁免） | R1.1 **QR**：p2pc-web 页面显示口令/配对码/浏览器直下链接二维码（前端内嵌轻量 QR 实现，零 Go 依赖优先）；p2pc 终端 QR 可后补（需最小 QR 库或自实现 ⇒ 单独批）；R1.2 **p2pc-web LAN 轻接入**：文档化 `--addr` 非回环 + 一次性二维码登录（复用 60s 配对码/会话 Cookie）、Host/CSRF/限速复核、默认仍回环；R1.3 **CLI 便利**：`--exclude`/`--exclude-file`、`--overwrite`/`--rename`、stdin/stdout 管道；R1.4 **代理**：SOCKS5/HTTP 代理（env 注入沿旧例；`golang.org/x/net` 已在依赖树，不新增模块） | S（QR 前端）/ S（LAN 文档+加固）/ M（CLI 便利）/ S（代理） | 新豁免拍板；wire 零改动；缺省行为逐字不变 | 形态锁/负对照全绿；重绑定+CSRF 检查；旧输出/JSON 字段向后兼容；go.mod 无新模块 |
| **R2 Layer B P1**（已批，扩 scope） | 持久设备表（node_id/名称/信任/撤销）→ 长期信任升级；**吸收**：可信设备列表/「我的设备」页、QR 设备配对（可选）、opt-in 近场 presence（LAN beacon 扩展设计，默认关）、撤销/审计；常驻重连退避；安全评审 | L | **#517 收口**（硬）+ 安全评审先行（原规划稿 §5.0） | 断网 1h 自动重连；撤销 1 心跳周期内拒；TOCTOU 单测；无自动接受缺省；presence 默认不广播可验证 |
| **R3 Layer B P2** | 同步子协议 v0（**wire v6**）：索引交换 + 增量；**拍板 R3 后附带**「文本/剪贴板小消息」消息类型（同批 v6，可选）；AF 升级；破坏性变更流程 | L | R2 完成；D2 既定（选项 1）；v5 严格等值哲学不变 | 双端索引收敛；增量消息数 < 全量；1 万条目/1MB 帧不破；v5 端可读拒绝；COMPAT-MATRIX 更新 |
| **R4 Layer B P3–P5** | 块交换/块级增量；扫描/watcher/版本向量/冲突副本；产品化（p2pc-web 同步面板、威胁模型、六平台绿） | L×3 | R3 逐期判据（原稿 §5.1） | 按原规划稿逐期判据 |
| **R5 移动端策略**（拍板） | 选项 A 轻接入（R1.2；推荐先做）→ 需求验证 → 选项 B Android 原生（gomobile/foreground service/share intent，L）/ 选项 C 不做（PigeonBox 取件码覆盖手机接收） | 决策 | 需求信号（使用/issue/调研） | 若做 B：分享面板收/发、断点续传、后台限制说明、安全评审 |
| **R6 安全观察（watch）** | PQ hybrid PAKE（P-384/ML-KEM-1024）与 SAS 核对词：白皮书/威胁模型评估；**不阻塞 v6**；若批，再单独立项（协议破坏面需 vN+1 或 v6 内嵌评估） | S（评估） | 拍板 R4 | 评估稿过评审；未批不动代码 |
| **R7 对标实测（可选，纯评测）** | 同 lab 环境跑信鸽 vs croc/LocalSend/sendme：直连率/首字节/吞吐/断网恢复/续传；产出报告喂 A3 #92 与发布材料 | S | 无（不动产品面） | 报告落 docs/lab，脚本可复跑 |

### 5.2 依赖关系

```
hub#517（12-18） ──► R2 Layer B P1 ──► R3 P2(wire v6) ──► R4 P3–P5
                         │
R1 体验小包（豁免拍板后即可并行，wire 零改动）
R5 移动端策略 ── 先做 R1.2 轻接入 ──► 需求验证 ──► 再议原生 B
R6 watch（不进 v6 首批）   R7 对标实测（数据喂 A3 #92 / 发布）
```

### 5.3 执行约束（沿既有先例，不放松）
- **豁免先行**：R1 未批前不写实现；不把 R1 混进 Layer B 的 PR。
- **缺省逐字不变**：R1 的新增（QR/LAN 模式/CLI 便利/代理）全部默认关闭或无配置即旧行为。
- **wire 零改动**：R1/R2 全程 `internal/wire/**` 一字不动；文本消息只在 v6（R3）里做。
- **零新依赖**：QR 优先前端内嵌实现；终端 ASCII QR 若需 Go 库单独拍板；代理用已在树 `x/net`。
- **安全口径**：p2pc-web 非回环监听必须显式 `--addr` + 令牌/会话门禁 + Host/CSRF 复核 + 限速；
  二维码只编码现有口令/配对码/一次性链接，不引入新的长期凭据。
- **车队**：Layer B P1 开工前确认 `release/train.yaml` 的 `p2pc_ref ≥ v0.13.0`（#517 收口证据）。

---

## 六、拍板项（供裁决）

| # | 问题 | 选项 | 建议 |
|---|---|---|---|
| **R1** | 是否批「体验小包」（QR / p2pc-web LAN 轻接入 / CLI 便利 / 代理）作为维护模式新豁免？ | A 全批（推荐顺序：QR→LAN 轻接入→CLI 便利→代理）；B 只批 QR+LAN；C 不批 | **A**：全部零 wire 改动、默认不变、可直接对标 Croc/LocalSend 的高感知缺口；注意终端 ASCII QR 若需新库单独再批 |
| **R2** | Layer B P1 是否**吸收**「可信设备列表 + QR 设备配对 + opt-in 近场 presence」进 P1 范围？ | A 吸收（推荐）；B 只交设备表/信任升级，UI/发现后置 | **A**：与设备表/持久信任同地基，分开做会重复造确认与发现 UI；presence 默认关 |
| **R3** | 「文本/剪贴板小消息」怎么做？ | A 并入 wire v6（P2）作为附带消息类型；B 永不做；C 先做「生成 .txt 走现有 manifest」的半成品（零协议改动） | **A**（进 v6 设计清单）；C 只作临时演示不进主线；不做 B 会被 Croc/Wormhole/PairDrop 持续对比 |
| **R4** | 移动端策略？ | A 先做 p2pc-web LAN + 二维码轻接入 → 需求验证 → 再议原生；B 立即 Android 原生（gomobile）；C 不做（PigeonBox 覆盖手机接收） | **A**；B 需求验证后再立项；C 过保守（PigeonBox 是异步取件，不是设备间直连） |
| **R5** | PQ hybrid PAKE / SAS 核对词？ | A 只登记 watch，先评估白皮书；B 进 wire v6 首批；C 不做 | **A**；B 会让 v6 同时改同步+密码学两处深水区，风险高 |
| **R6** | 是否安排一次对标实测（R7，纯评测/文档）？ | A 做（S）；B 不做 | **A**：为 A3 #92 提供数据、给发布材料与定位背书 |

**拍板记录（2026-12-16）**：用户回复「你来吧」——**R1–R6 全按「建议」列通过**。落点：
- **R1 = A 全批**（体验小包，维护模式**豁免四**）：p2pc-web QR、p2pc-web LAN 轻接入、CLI 便利、代理；
  顺序 QR → LAN 轻接入 → CLI 便利 → 代理；wire 零改动、默认逐字不变。终端 ASCII QR 若需 Go 库单独再批。
- **R2 = A**：Layer B P1 吸收「可信设备列表 + QR 设备配对 + opt-in 近场 presence」进 P1 验收范围。
- **R3 = A**：文本/剪贴板小消息并入 wire v6（P2）设计清单。
- **R4 = A**：移动端先走 p2pc-web LAN + 二维码轻接入，需求验证后再议原生 Android；不先造就原生。
- **R5 = A**：PQ hybrid PAKE / SAS 只登记 watch，先评估白皮书；不进 v6 首批。
- **R6 = A**：安排 S 级对标实测（纯评测/文档，不动产品面）。

---

## 附 A：出处与核验口径

**本仓基线（2026-12-16 核对）**
- `origin/main` @ `ce1f1ce52afe46e5c217f6982ae4facbf52d3d3a`（`v0.18.0-2-gce1f1ce`，2026-12-14 #121）；
  `v0.18.0` Release 13 资产（六平台 p2pc/p2pc-web + checksums；tag `1faeebb` 12-13）。
- `docs/PRODUCT.md:29-43`（维护模式；豁免三 Layer A；Layer B 立项与 D2=wire v6；P1 前置 hub#517）。
- `docs/2026-12-10-pigeonbeam-syncthing-evolution-plan.md`（Layer A/B 已拍板真相源）。
- `docs/LAN-BEACON-DESIGN.md`（A1：仅配对窗口 3s 一发、盲值/零码材料、registry 优先 beacon 兜底）。
- `cmd/p2pc/main.go:75-118`（CLI 全量旗标/子命令：无 QR/文本/代理/排除）；`cmd/p2pcweb/main.go:69-82,120`
  （`--addr` 默认回环、非回环仅告警、一次性配对码/令牌）；`cmd/p2pcweb/server.go:129,803,912`
  （浏览器直下：15min 一次性令牌、4 在席、Range/zip、独立门禁）。
- `internal/client/pake.go:1-60`（schollz/pake v3 SIEC）；`internal/wire/wire.go:1-70`（11 类型/1MB/
  nonce 方向分离/ChaCha20-Poly1305/HKDF）；`internal/client/transfer.go:47-61,773-790`（续传/多流/zstd）。
- `internal/client/invite.go:1-60`（directory + 密封邀请 mailbox 语义）；`docs/PUBLIC-NODES.md`（公共节点运营）。
- p2p open issues：#92（A3 多活热备，挂遥测）、#93（Layer B P1，挂 D1+#517+安全评审）；hub#517 OPEN
  （「Beam v5 随包切换（2026-12-18 soak 到期后）」，updated 12-12）。

**同类项目（GitHub API / README / 协议文档 / 源码，2026-12-16 实取）**
- 元数据：localsend/localsend（104,108★，v1.19.1）；syncthing/syncthing（91,722★，v2.2.0）；
  schollz/croc（41,175★，v11.7.3，12-14）；magic-wormhole/magic-wormhole（23,166★，仓库 12-10 活跃）；
  tailscale/tailscale（40,840★，v1.106.6）；n0-computer/iroh（13,333★，v1.7.0）；
  n0-computer/sendme（1,282★，v0.37.3）；schlagmichdoch/PairDrop（12,041★）；kern/filepizza（10,316★）；
  claudiodangelis/qrcp（10,545★）；KDE/kdeconnect-kde（4,266★）；linuxmint/warpinator（1,607★，
  master.mint27）；onionshare/onionshare（7,273★）。
- Croc README（v11.7.3）：`--transport auto` 的 Tailcat/MagicSock/DERP→直连 UDP 路径、`--pake auto`
  PQ hybrid、`--confirm` SAS、`--text`、`--qr`/web 客户端、`--exclude`/`--overwrite`/`--rename`、
  管道、`--socks5`、`croc store`、`croc ssh`；`src/comm/comm.go`（relay/直连拨号）。
- LocalSend：README（平台/局域网/HTTPS/端口 53317/组播发现）+ `localsend/protocol` README（v2
  prepare-upload 仅 files、preview 字段、HTTPS 指纹/PIN）+ 社区 issue（#189 QR 63👍、#850 49👍、
  #2523 44👍、#1123 37👍、#2405 29👍）。
- PairDrop README（持久配对 6 位/QR、公共房间 5 字母/QR、TURN、文本、zip、预览、PWA）+ issues #120/#44/#180。
- Warpinator README（组码/mDNS/端口/压缩/Landlock）+ issues #92/#125/#169。
- KDE Connect README（剪贴板/通知/文件 URL/遥控/SMS、TLS、平台）。
- Tailscale Taildrop KB（同 tailnet 自己设备、设备名、WireGuard 直连/DERP、续传 1h 例外、public alpha）。
- Apple AirDrop 支持页（近场 Wi-Fi+BT、Contacts/Everyone 10min、iOS 26.2 代码与 Other Known List 30 天）。
- Google Quick Share 页面（Android 6+/Windows 10+ 64 位、5m、E2E 加密、接收确认、可见性控制）。
- Syncthing v2.2.0 Release Notes（安全修复与特性）；Resilio Sync/Wormhole.app/Send Anywhere 等为
  公开产品知识，仅作相邻类目背景，不进矩阵硬结论。

*研判稿完。拍板 R1–R6 后：R1 直接开 PR（wire 零改动）；R2/R3 并入 Layer B 原排期（等 hub#517）。*
