# PigeonBeam（信鸽直传）

[![CI](https://github.com/pigeonbox/p2p/actions/workflows/ci.yml/badge.svg)](https://github.com/pigeonbox/p2p/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/tag/pigeonbox/p2p?label=release)](https://github.com/pigeonbox/p2p/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](https://go.dev)

**PigeonBox 生态的设备直传独立应用**：任意两台设备之间端到端直传文件——口令即身份（PAKE）、无需账号、无需同网段，UDP 打洞优先、失败自动回落加密中继，QUIC 多流 + 断点续传 + sha256 校验。可完全独立使用；也可作为 [PigeonBox](https://github.com/pigeonbox/pigeonbox)（文件快递柜）的可选直传组件——装了就多一份设备直传能力，不装自动降级，主产品零依赖。

**Standalone device-to-device transfer**: passphrase-derived identity (PAKE), no accounts, no same-LAN requirement — UDP hole-punching first, encrypted-relay fallback, QUIC multi-stream resumable transfers. Works entirely on its own; optionally serves as the direct-transfer engine of PigeonBox.

产品定位、与 PigeonBox 的边界与拆分路线见 [docs/PRODUCT.md](./docs/PRODUCT.md)；连不上/直传异常按症状查 [docs/TROUBLESHOOTING.md](./docs/TROUBLESHOOTING.md)（含 `p2pc doctor` 环境自检）；**AI agent / 自动化调用**见 [docs/AI-USAGE.md](./docs/AI-USAGE.md)（机器可读契约、NDJSON 事件、错误码与配方）。

## 三个组件

| 组件 | 是什么 | 分发 |
|---|---|---|
| `p2pc` | 直传客户端（命令行） | 六平台静态二进制随 [Release](https://github.com/pigeonbox/p2p/releases) 发布（资产名 = 目标平台 triple） |
| `p2pc-web` | 直传客户端（网页模式） | 同上；单个纯静态二进制，本机起回环 HTTP 服务，浏览器即界面 |
| `p2pd` | 注册中心 + 加密中继（可选自建） | 官方公共节点已运营；Docker 镜像 `ghcr.io/pigeonbox/p2p`；运营手册见 [docs/PUBLIC-NODES.md](./docs/PUBLIC-NODES.md) |

## 快速开始

从 [Releases](https://github.com/pigeonbox/p2p/releases) 下载对应平台的 `p2pc-*` / `p2pc-web-*`，两端各跑一份，口令即配对。`--registry` 指向任一 p2pd：自建的用内网地址，跨网直传可用官方公共节点。

```bash
# 发送方(自动生成口令 XXXX-XXXX-XXXX 并等待对方取走)
p2pc send 报告.pdf --registry http://home.enjoye.top:56788

# 接收方(输入同一口令,文件直连下载到当前目录)
p2pc recv XXXX-XXXX-XXXX --registry http://home.enjoye.top:56788

# 接收方亦可经 env 传码(v0.6.2 起):`recv -` 从 PB_P2P_CODE 读口令,
# argv 不留码——同机 `ps` 看不到口令,适合共享主机/CI 环境
PB_P2P_CODE=XXXX-XXXX-XXXX p2pc recv -

# 程序调用方(v0.6.3 起):--json 输出 NDJSON 事件流(send/recv 均支持;
# recv 下强制非交互;缺省纯文本不变)
p2pc send 报告.pdf --json
# {"event":"code","code":"XXXX-XXXX-XXXX"}
# {"event":"done","kind":"send"}

# 配对码模式(2026-10-18):4 位定时码,5 分钟失效,免抄 12 位口令
p2pc send 报告.pdf --pair
# 配对码: 4823（5m0s 内有效）
# 设备 NAS-客厅（c0a45335…）请求连接，接受? [Y/n]
p2pc recv 4823 --registry http://home.enjoye.top:56788

# 反向:接收方亮码(对方输码推送过来)
p2pc recv --pair --registry http://home.enjoye.top:56788
# 对方: p2pc send 报告.pdf --code 5566

# 环境自检(密钥/注册中心/反射器/中继逐项探测;--json 机读,退出码 1=有阻断)
p2pc doctor --registry http://home.enjoye.top:56788

# 排障(缺省 info;开 debug 看协商/注册链/打洞/中继全过程,stderr 落)
p2pc send 报告.pdf --log-level debug

# 持久设备表/信任（P1 地基，双方都加 --trust 才共享同一条 PAKE 派生链路密钥）
p2pc send 报告.pdf --trust
p2pc recv XXXX-XXXX-XXXX --trust
p2pc devices list                      # 查看可信/已撤销设备（--json 机读）
p2pc devices revoke <短ID|node_id前缀> --reason 丢失   # 落撤销墓碑；之后配对门直接拒
p2pc devices remove <短ID|node_id前缀>                  # 显式移除墓碑后才可重新 --trust
p2pc sync --registry http://home.enjoye.top:56788 --heartbeat 30s  # 守护：租约续租+设备表心跳+断网退避重连
p2pc sync-folder --peer <短ID> --folder-id <32hex> --root DIR    # 已信任设备间一次性目录同步（双方同时运行）
p2pc sync-folder ... --interval 30s                              # 周期同步（扫描→同步循环，SIGINT/SIGTERM 优雅停止）
p2pc sync-plan add --peer <短ID> --folder-id <32hex> --root DIR --interval 30s --watch  # 持久计划（多目录）
p2pc sync-plan run --registry http://r:12346                     # 运行全部持久计划（同对端串行/异对端并行）
p2pc sync-plan list --json                                       # 查看计划（sync/plans.json）
# ⚠ 持续同步必须持久化节点身份：显式 --devices（或 env PB_P2P_DEVICES_FILE）时
#   node.key 缺省随其同目录（身份随状态走）；全部命令统一同一 --devices/--key；
#   任一端身份轮换即 rendezvous 静默失联（doctor identity 项可检，两端须重新配对）

# 文本/剪贴板小消息（wire v6；≤64KiB UTF-8；对端须 v6 同版）
p2pc send --text "会议改到 15:00" --name "备注" --registry http://home.enjoye.top:56788
p2pc recv XXXX-XXXX-XXXX --registry http://home.enjoye.top:56788 --yes  # 缺省人工确认；--json 发 text 事件；不自动写剪贴板

# 设备表审计（与 p2pc-web「我的设备」页同源 audit.log）
p2pc devices audit --limit 20          # --json 机读 {"path","events":[...]}
p2pc devices audit --verify --json     # 校验 audit.log 哈希链完整性（破损退出 1）

# 能力发现 / 版本 / 机器可读契约（AI agent 与脚本首选入口）
p2pc capabilities --json               # 命令/协议版本/事件/错误码/退出码/env 清单
p2pc version --json                    # version/commit/built/wire_version/sync_subprotocol_version
p2pc doctor --json                     # 环境自检 {"ok":bool,"checks":[...]}（退出码 1=有阻断）
```

**人类与 AI 使用流程（2026-12-19 易用性优化）**：
- 人类：缺省全人读文案 + 交互接受门；错误在 stderr 追加 `提示:` 可操作建议；PAKE 后立即显示「对端身份已核对（短 ID）」，非 TTY 交互门有明确提示；`p2pc doctor` 自检、`devices list` 带本机短 ID、`devices audit` 看审计、`send --text` 发文本、`recv` 控制字符转义展示且绝不自动写剪贴板。
- AI/脚本：`p2pc capabilities --json` / `version --json` / `doctor --json` 三步发现；`send/recv --json` 输出 NDJSON 事件（`code`/`pair_code`/`pair_request`/`peer`/`progress`/`trust`/`text`/`done`/`error`），`sync --json` 输出 `daemon_*` 生命周期事件，`sync-folder --json` 输出 `sync_scan`/`peer`/`done`（周期模式另有 `sync_error`/`sync_stopped`），`sync-plan run --json` 复用同套事件并带 `folder_id`/`cycle`；`error` 事件带稳定 `code` + `hint`（未知错误 `command_failed`）；退出码统一 `0/1/2`；口令走 `PB_P2P_CODE` env（`p2pc recv -`）不进 argv。完整契约、错误码表与配方见 [docs/AI-USAGE.md](./docs/AI-USAGE.md)。

CLI 缺省 registry 是 `http://127.0.0.1:12346`（本机自建场景）；`--registry` 传裸域名自动走 DNS SRV（`_p2pc._tcp.<域>`）发现，多源 failover 用 `--registries`（或 `PB_P2P_REGISTRIES`）。

网页模式（p2pc-web）——不想敲命令行时，浏览器就是界面：

```bash
./p2pc-web-x86_64-unknown-linux-gnu                       # 默认 127.0.0.1:12348,自动开浏览器
./p2pc-web-x86_64-unknown-linux-gnu --out ~/下载 --no-open # 另有 --addr --max-upload --relay --no-punch --log-level
```

自建注册中心（可选，不自建则用公共节点）：

```bash
docker run -d --name pigeonbeam-registry -p 12346:12346/udp -p 12346:12346 -p 12347:12347 \
  -e PB_P2P_ADMIN_PASSWORD=$(openssl rand -hex 16) \
  ghcr.io/pigeonbox/p2p:latest

make build && ./bin/p2pd            # 源码构建: 服务端:12346(HTTP/WS/反射器)+12347(中继,默认开)
make smoke                          # 冒烟:注册/公告/解析/信令/直传回环全流程
```

## 直传能力面（p2pc）

支持多文件/目录、断点续传、可选 zstd 压缩(>1MB 自动)、逐文件授权、
大文件多流并行、先通后优(中继先行+后台打洞升级直连)与 IPv6 双栈。

流程：节点注册+口令公告 → WS 信令配对（接收方与 resolve 源身份交叉核对）→ PAKE（口令派生会话密钥）→ 候选地址交换（PAKE 派生密钥加密）→ **UDP 同时开洞**（反射器提供公网映射；成功走 QUIC 指纹钉定 mTLS 直连）→ 失败回落**加密中继**（12347，令牌配对+限速）→ AEAD 消息传输（meta/ready/chunk/final，断点续传）→ sha256 全量校验。服务端全程只见密文。

## 它解决什么

| 能力 | 说明 | 状态 |
|---|---|---|
| 节点注册与心跳 | Ed25519 签名租约（node_id 即公钥），TTL 到期自动清扫 | ✅ v0.1 |
| 口令联邦路由 | `SHA-256(口令) → 源节点`，取件方直连源节点、源节点本地校验口令，零跨节点信任 | ✅ v0.1 |
| 信令信道 | WS 同口令双方配对 + 不透明握手帧转发（节点签名准入，服务端零知识） | ✅ v0.2 |
| **设备直传** | PAKE → 加密候选交换 → UDP 同时开洞 → 失败走加密中继；AEAD 传输+断点续传+sha256 校验 | ✅ v0.3（`p2pc` 参考客户端，六平台二进制随 Release 发布） |
| 安全加固 | wire AEAD 跨方向 nonce 重用修复（方向标签分离 nonce 空间）、注册 token 恒时比较、注册中心容量治理（全局节点/公告上限）、中继每 IP 限流、信令会话存活检查、HKDF 密钥派生 | ✅ v0.4 |
| **传输协议 v2（破坏性）** | v0.4 起 wire 帧 nonce 空间与密钥派生（HKDF）整体轮换，**与 v0.3.x 及更早版本互不兼容**——双端（p2pc/desktop）须同版升级，旧版互传首帧直接失败 | ✅ v0.4 |
| 安全运营加固 + 传输协议 v3 | XFF 末段取 IP（可信反代网段）、resolve per-hash 限流（单口令枚举闸）、TLS 信令、公告快照持久化（重启消除失联窗口）、原生 fuzz×6；协议 v3=配对后显式版本协商（不一致给可读错误而非密码学报错）+ QUIC 大文件多流并行（每流独立派生密钥） | ✅ v0.5 |
| **传输协议 v4（破坏性）** | 多文件 manifest 流（逐文件授权/部分接受/目录白名单消毒/zstd 压缩/单遍哈希）、IPv6 双栈、PCP·NAT-PMP·UPnP 端口映射、先通后优（中继先行+后台打洞升级直连）、DNS SRV 多注册中心+rendezvous 分片、中继默认开；**双端（p2pc/desktop）须同版** | ✅ v0.6 |
| p2pc `--json` 事件流 | NDJSON 单行事件（code/done/error），供程序调用方解析；形态锁单测；缺省纯文本输出不变 | ✅ v0.6.3 |
| ~~区间版本协商（N-1 兼容窗口）~~ | 2026-11-30 随协议 v5 废止（见 docs/PRODUCT.md）；协议协商已回归严格等值，异版对端直接返回可读版本错误 | 已废止（v5 起） |
| **传输协议 v5（破坏性）** | 多文件 manifest 分片发送（解除单帧 1MB 与文件数耦合）；删除全部历史版本兼容逻辑，协商回归严格等值——**双端须同为 v5**（独立发布的 v0.13.0+ 为 v5，v4 存量随包不互通） | ✅ v0.13.0 |
| **传输协议 v6（破坏性）** | 文本/剪贴板小消息 `MsgText`/`MsgTextAck`（≤64KiB UTF-8、接受门缺省拒绝、展示控制字符转义、不自动写剪贴板）+ 同步子协议消息类型预留；帧格式/密码学/文件传输 1–11 不变，严格等值——**双端须同为 v6**（v5 端在协商层可读拒绝；v0.24.0 起） | ✅ v0.24.0 |
| **同步索引交换 v0（P2 引擎）** | `FolderIndex` JSON 索引（0600 原子写、损坏 fail-closed、name/size/mtime/deleted/seq、tombstone/rename）+ `RunSyncSession`（Hello sv=1/预期 node_id 校验、全量/增量分片 512KiB ≤1MB、10 万条/64MiB 限额、异 index_id 可读拒绝、CheckPeer 撤销复查）；CLI/daemon/网页与块交换后续 | ✅ v0.25.0（引擎） |
| **同步块交换 v0（P3 引擎）** | `SyncBlock` 块表（128KiB–16MiB、<2000 块规则、流式 sha256）+ `RunSyncFileSession`（索引交换后双向拉块、只重传缺失/损坏块、`.sync-part` 跨会话续传、原子改名、空文件、符号链接拒绝、直连 QUIC 多流块级并行（v0.49，协商取小、中继自动单流顺序、按文件分区）兼容中继、数据帧 ≤256KiB、`CheckPeer` 复查）；CLI/daemon/扫描后续 | ✅ v0.28.0（引擎） |
| **同步扫描/版本向量/冲突 v0（P4 引擎）** | `ScanFolder`（周期全扫、跳过符号链接/.sync-part、块表）+ `FolderIndex.UpdateFromScan`（幂等、版本计数/seq/墓碑/复活、原子写）+ `SyncVersion{device_prefix,count}` + `MergeSyncEntries`（支配/并发/删除-修改规则、确定性冲突副本 `<name>.sync-conflict-...`、对称合并不丢数据）；文件层物化/CLI/daemon/P5 后续 | ✅ v0.29.0（引擎） |
| **可信设备同步会话（P4-B 引擎）** | `DeriveSyncRendezvousCode`（链路密钥 + 排序 node_id HKDF 域分隔 64hex）+ `Client.SyncWithPeer`（设备表 trusted/link_key/撤销硬校验 → registry 公告/解析身份钉定 → PAKE → 传输承载 → `RunSyncFileSession` 索引+块交换；node_id 排序定角色，CheckPeer 全程撤销复查）；CLI/daemon/网页同步入口后续 | ✅ v0.31.0（引擎） |
| **可信目录同步 CLI（`p2pc sync-folder`）** | 一次性 CLI 入口：本地 `ScanFolder`/`UpdateFromScan` → `SyncWithPeer`（P2 索引 + P3 块交换）；`--json` 输出 `sync_scan`→`peer`→`done`；`--peer` 支持短 ID/前缀解析；未信任/已撤销直接拒绝；`peer_not_trusted` 稳定错误码 | ✅ v0.32.0 |

| **旧版本兼容代码清理（破坏性）** | 删除剩余旧版本兼容路径：注册中心只接受扩展负载签名（目录/名录字段恒参与签名，旧八字段签名拒绝）；打洞后自述/回执/族协商为 v6 必选（删旧 verdict 帧与能力位降级分支，`VerdictCap/FamCap` 恒发 true）；中继发现只认 `/health` 的 `relay_pool`（删旧服务器单端口回退）；p2pc-web 删除 exit 事件旧 `path` 字段（前端改用 `paths`）；文档清理旧兼容表述 | ✅ v0.32.0（破坏性） |

| **上游生态深采用（oekit/pkg v0.85）** | p2pc-web SSE 接 `oekit/pkg/sse`（事件 ID / Last-Event-ID 游标回放 / 慢消费者断流自愈 / 前端断线补漏）；`audit.log` 接 `oekit/pkg/auditchain` 哈希链（`devices audit --verify`、p2pc-web `audit_verify` + 页面状态）；子进程环境改 `oekit/pkg/procx.ChildEnv` 白名单最小化；保留 `oagentkit/runtime/progress` 总线 | ✅ v0.33.0 |

| **目录同步周期调度（`sync-folder --interval`）** | `--interval >0` 每周期扫描→索引交换→块交换循环；单周期失败输出 `sync_error`（稳定 code/hint）不终止循环；SIGINT/SIGTERM 优雅停止输出 `sync_stopped`（退出码 0）；每周期 `sync_scan`/`done` 带 `cycle` 字段 | ✅ v0.34.0 |

| **持久同步计划/多目录编排 + fsnotify watcher** | `sync/plans.json`（0600 原子写、损坏 fail-closed、folder_id 唯一）+ `p2pc sync-plan add|list|remove|run`；`run` 每计划独立周期循环、同对端多目录串行/不同对端并行、运行前逐条校验设备信任+根+索引；`--watch` 用 `fsnotify`（既有依赖提升为直接依赖）递归监听+300ms 防抖+自动补新子目录+忽略 `.sync-part`，周期全扫兜底；`sync_error` 带 `folder_id` | ✅ v0.35.0 |

| **版本向量合并协议 sv2 + 文件层冲突副本/墓碑物化** | 同步子协议 sv=2：每文件夹交换完整索引快照后双方独立确定性合并（`mergeSyncFolder`：版本向量支配/并发冲突副本/合成 legacy 版本/规范化 index_id+seq/异 index_id 合并）；loser 侧应用索引前把原文件物化为 `<name>.sync-conflict-<prefix>-<count>`，墓碑删除本地旧文件，随后 P3 块交换补齐双端内容；冲突计数 `conflicts` 透出 CLI `done`；同版本不同内容显式失败 | ✅ v0.36.0 |

| **P5 网页同步面板（p2pc-web「目录同步」）** | `/api/sync` 列表（计划/对端信任态/索引条目·墓碑·冲突·seq/运行态/版本）、`/api/sync/plan/add|remove` 计划管理、`/api/sync/run` 后台单飞立即同步（单计划/全部，sv2 合并+冲突物化）；SSE 推送 `sync_scan`/`sync_done`/`sync_error`；前端新「目录同步」页管理计划、查看索引摘要与实时同步日志 | ✅ v0.37.0 |

| **安全评审底稿 + COMPAT-MATRIX + v6 随包编排** | `docs/SECURITY-REVIEW-2026-12-20.md`（§6/§7 逐项证据 + F1–F8；F1 物化 TOCTOU 指纹复核 / F2 合并条目上限 / F3 同步审计事件已修）、`docs/COMPAT-MATRIX.md`（wire v6/sync sv2/注册中心/状态文件/发布资产格点）、`docs/V6-FLEET-ROLLOUT.md`（soak、列车 `SET="p2pc_ref=…"`、验收与回滚边界；外部签核/发车仍待 owner） | ✅ v0.38.0 |
| **评审残留加固（F4/F5/F6）** | 本地跨进程文件锁（`syncPeer` 同对端会话互斥 + `audit.log` 追加锁，O_EXCL/心跳/陈旧回收）；SSE 回放窗口 256 帧 + 1MiB 字节上限；`docs/SECURITY-REVIEW-2026-12-20.md` F4/F5/F6 状态更新 | ✅ v0.39.0 |
| **同步无变化快速路径（digest fast-path）** | `FolderIndex.Digest()`（folder/index/seq/entries SHA-256）+ `SyncHello.folder_digests` 可选字段（sv2 内兼容旧端回退完整交换）；摘要一致跳过索引快照/合并（noop/0 帧），P3 块修复照常执行；无变化周期不再重传全量索引 | ✅ v0.40.0 |
| **同步自检深化（doctor 本地状态）** | `p2pc doctor` 新增 `devices`（设备表损坏/高版本 fail、可信/已撤销计数）、`audit`（`audit.log` 哈希链校验，篡改/断链 fail，缺省/空 OK）、`sync`（`plans.json` 与各 folder 索引损坏 fail、条目/冲突副本计数）只读检查；缺省未初始化状态 OK 不误报阻断 | ✅ v0.41.0 |
| **p2pc-web 后台同步守护** | 配置 `sync_daemon: true` 或页面勾选「后台自动同步」/`POST /api/sync/daemon {"enabled":bool}` 持久化开关：p2pc-web 进程按 `plans.json` 每计划独立周期循环（同对端串行）、支持 `watch` 提前触发、SSE 推 `sync_scan`/`sync_done`/`sync_error`/`sync_stopped`；计划增删热重载；关闭/信号优雅停止 | ✅ v0.41.0 |
| **同步模糊/性质测试** | 新增 5 组 fuzz 种子与性质测试：`FuzzValidateSyncEntryName`、`FuzzParseSyncConfig`、`FuzzMergeSyncFolderSymmetric`（两两合并对称性/冲突计数/本地副本计划不丢）、`FuzzAuditVerifyArbitrary`、`FuzzFolderDigestStable`；普通 `go test` 跑种子，CI/本地可 `-fuzz` 扩展 | ✅ v0.41.0 |
| **同步块 zstd 压缩（协商可选）** | `SyncHello.block_compress` 双方声明后，提供方对压缩收益为正的块发送 zstd 帧（`SyncBlockResponse.Compressed/WireSize`，`Size/SHA256` 仍描述原始块）；旧端不声明则自动原始帧回退；拉取端 16MiB 解压上限 + 长度/sha256 复验；CLI/web `done`/`sync_done` 增 `wire_bytes_received`/`wire_bytes_served` | ✅ v0.41.0 |
| **`.p2pignore` 本地排除** | 同步根目录 `.p2pignore`（gitignore-lite：每行 glob，无 `/` 按 basename 任意深度、含 `/` 或前导 `/` 按根相对路径、尾随 `/` 仅目录并整棵剪枝、`#` 注释；`.p2pignore` 自身不同步；符号链接/超大/非法 glob fail-closed）；被新忽略的既有共享文件下次扫描转墓碑 | ✅ v0.41.0 |
| **watcher 可靠性加固** | `Create\|Rename` 目标为目录时（新建/从外部移入）均补递归 watch（移入子目录内改动可即时触发）；监听错误（如 inotify 溢出/事件丢失）在无待触发定时器时安排一次尽快全扫，防错误风暴饿死，周期全扫仍兜底；新增移入目录触发测试 | ✅ v0.42.0 |
| **同步状态可观测（CLI/网页）** | 共用只读 `SummarizeSyncFolderIndex`（索引缺失返回零值不生成随机 index_id；损坏返回 Error）：`p2pc sync-plan list --json/human` 增 `peer_name/peer_state` 与 `index`（条目/墓碑/冲突/seq/更新时间），列表逐行显示对端信任态与索引摘要；p2pc-web 同步面板显示后台守护运行态、索引更新时间，`sync_done` 日志显示块压缩节省；`sync-folder`/`sync-plan` 人读统计行显示冲突副本与压缩节省字节 | ✅ v0.42.0 |
| **扫描并发与缓冲复用** | `ScanFolder` 文件块哈希按 `Workers` 并发（默认 min(NumCPU,4)，上限 32，破坏性输入拒绝；输出按路径排序确定性一致）；`ComputeSyncBlocks`/`inspectMissingBlocks` 单次分配复用缓冲，降低大文件扫描 GC/分配开销 | ✅ v0.42.0 |
| **Windows 文件名校验（Aellus 学习）** | 发送/接收/同步共用 `sanitizeRel`：目标为 Windows 时拒绝 `:`（NTFS 备用数据流）、`<>"\|?*`、结尾点/空格、保留设备名（`CON/PRN/AUX/NUL/COM1-9/LPT1-9/CONIN$/CONOUT$`，含带扩展名形式）；POSIX 保持原口径；p2pc-web `sanitizeName` 同步处理保留名 | ✅ v0.44.0 |
| **p2pc-web 安全与媒体预览（Aellus 学习）** | 全局 CSP（`default-src 'self'` / `frame-ancestors 'none'` / `object-src 'none'` 等）+ nosniff/Referrer-Policy/X-Frame-Options；浏览器直下默认强制附件 `octet-stream`，`?inline=1` 仅白名单媒体（HTML/SVG/XML/JS 永不内联，支持 Range）；`?thumb=1&w=` 标准库 box 缩略图（只缩小、像素预算/压缩炸弹收紧、并发 2 路 5s 排队）；分享列表缩略图/预览灯箱/移动端拍照录像入口 | ✅ v0.44.0 |
| **p2pc-web 上传暂存硬化（Aellus 学习）** | 上传/分享暂存改到接收目录隐藏子目录 `.p2pcweb-tmp`（同盘、不占 `/tmp`、拒符号链接、启动清理 24h 陈旧暂存）；同名多文件自动 `_N` 序号不再静默覆盖；单次上传文件数上限 1000；`packaging/` 增 systemd/OpenWrt 服务模板与部署说明 | ✅ v0.44.0 |
| **p2pc-web 浏览器收件链接（Aellus 学习）** | 主机在「浏览器直下」页生成一次性收件链接（`/u/<id>?t=…`，15 分钟有效、投递成功即失效、失败归还可重试）；手机/其他设备浏览器打开即可多选/拖拽/拍照录像上传，文件经隐藏暂存校验后落本机接收目录（`sanitizeName` + 同名 `_N` 去重，只写不读、不开放本机浏览/删除）；API `/api/inbox` create/list/cancel + SSE `inbox_saved`；POST 需 `X-P2PC-Inbox` 头并拒 `Sec-Fetch-Site: cross-site` | ✅ v0.45.0 |
| **p2pc-web 上传资源保护** | 上传/分享/收件写盘前按 `Content-Length` 检查接收目录所在卷剩余空间（预留 64MiB，不足返回 507 且收件链接不消耗；未知 Content-Length/Windows 不阻断）；取消分享立即删除暂存目录（不等 TTL 时间轮兜底）；Windows 文件名段补充 255 字符上限 | ✅ v0.46.0 |
| **依赖全量升级 + httpjson 有界读体（吃进红利）** | `go get -u ./...` 升级全部可更新依赖：`oekit/pkg v0.88.0→v0.89.1`、`oekit/network v0.19.0→v0.19.1`、`pandatix/go-abnf v0.5.5→v0.6.0`、`prometheus/common v0.74.0→v0.75.0`（零新增模块）；吃进 `oekit/pkg v0.89` 新 `httpjson.DecodeJSON`：投递到柜与 `/health` 探测改为有界读体（1MiB、超限 `ErrBodyTooLarge` 不半截解码、排空复用连接） | ✅ v0.47.0 |
| **节点身份与同步状态生命周期对齐（#167）** | 显式 `--devices`/`PB_P2P_DEVICES_FILE` 而 `--key` 未给时，node.key 缺省随设备表同目录（身份随持久状态走，容器只挂载 devices 目录不再身份轮换）；`doctor` 新增 `identity` 检查（已有可信设备/同步计划而 key 在易失 cache 位 → warn + 修法指引）；同步「解析 miss/公告等待超时」错误文案点名「对端身份已轮换、须重新配对」；p2pc-web 启动即按同规则解析生效身份（presence/展示/同步/传输子进程同一身份） | ✅ v0.48.0 |
| **投递到柜（PigeonBox 桥）** | p2pc-web 接收完成后经 Box 公开 API（`/share/file/` + X-API-Key）转存为快递柜分享换取 6 位取件码；配置文件柜地址+API Key 即用，Box 侧零改动（Wave A1，见 docs/PRODUCT.md） | ✅ v0.8.0 |

**豁免四 R1 体验小包（2026-12-16 拍板）**：p2pc-web 二维码（口令/配对码/浏览器直下链接，前端本地生成）；p2pc-web LAN 轻接入（`--addr` 非回环 + 手机扫码一次性登录）；p2pc CLI `--exclude`/`--exclude-file`、`--stdin`/`--name`、`--rename`/`--overwrite`、`--stdout`（仅单文件）；详见 [docs/PRODUCT.md](./docs/PRODUCT.md)。以上均不改 wire。

**Layer B P1 呈现面 R2（2026-12-18）**：p2pc-web「我的设备」页（设备表可信/已撤销状态、撤销/移除、最近审计）；发送/接收勾选「传输成功后信任此设备」完成双方持久信任（PAKE 会话密钥 HKDF 派生链路密钥）；勾选后二维码携带设备配对 payload（口令 + 本机短 ID，对方粘贴/扫码进「我要接收」自动识别并勾选信任）；opt-in 近场发现（默认关，局域网 presence 广播/监听独立 UDP 41028，零口令/码材料、不自动连接）。详见 docs/LAYERB-P1-TRUST-PRESTUDY.md 实现注记；不改 wire。

**Layer B P5 网页同步面板（2026-12-20）**：p2pc-web 新增「目录同步」页——展示/新增/移除持久同步计划（`sync/plans.json`，对端须已 trust、根目录须已存在普通目录）、计划索引摘要（条目/墓碑/冲突副本/seq）、一键「立即同步」（单计划或全部）与同步事件日志；同步结果经既有 SSE 事件流推送 `sync_scan`/`sync_done`/`sync_error`（含 folder_id/peer_short_id/字节/冲突计数，复用 sv2 版本向量合并与冲突副本物化）；长期周期同步可由网页勾选「后台自动同步」（配置 `sync_daemon: true` / `POST /api/sync/daemon`）在 p2pc-web 进程内运行，或由 `p2pc sync-plan run` 承载（同一计划请二选一；跨进程同对端文件锁会串行并可能报错重试）。

**Aellus 学习落地（2026-12-24，v0.44.0）**：Windows 文件名安全校验（ADS/非法字符/结尾点空格/保留设备名）；p2pc-web CSP/安全头与直下文件输出白名单（HTML/SVG 强制附件、白名单媒体 inline+Range、缩略图/预览灯箱/移动端拍照录像）；上传暂存迁到接收目录隐藏 `.p2pcweb-tmp`（同盘、拒符号链接、陈旧清理、同名去重、文件数上限）；`packaging/` systemd/OpenWrt 服务模板；嵌入资源一致性测试；不引入新依赖、不改 wire。

**watcher/可观测/扫描性能（2026-12-21，v0.42.0）**：watcher 支持从外部移入目录自动补递归 watch、监听错误触发尽快全扫；`p2pc sync-plan list` 增对端状态与索引摘要（与网页共用只读摘要，缺失索引不生成随机 index_id）；p2pc-web 显示守护运行态与压缩节省；人读统计行显示冲突副本/压缩节省；`ScanFolder` 并发块哈希（默认 ≤4 并发）+ 块读写缓冲复用。

**自检/同步加固与体验（2026-12-21，v0.41.0）**：`p2pc doctor` 增本地 `devices`/`audit`/`sync` 只读校验；p2pc-web 后台同步守护（开关持久化 + 计划增删热重载 + SSE `sync_stopped`）；同步块 zstd 压缩（双方 hello 协商，旧端自动回退原始帧，线上字节透出 CLI/网页事件）；`.p2pignore` 本地排除规则（gitignore-lite，`.p2pignore` 自身不共享）；5 组同步/审计 fuzz 种子与性质测试。

非目标：内容 DHT 去中心化、离线传输、文件中转存储。

## 网页模式（p2pc-web）

面向无 webkit2gtk-4.1 的老底座桌面（统信 UOS V20 全系 / 银河麒麟 V10 SP1 等）的浏览器版客户端：单个纯静态二进制，本机起回环 HTTP 服务，浏览器即界面——设备直传收发（拖放上传/大字口令一键复制/传输进度与速度实时可视化/经中继·直连标识）、**口令/配对码/浏览器直下链接二维码（前端本地生成，不访问外网）**、浏览器直下链接分享、文件柜快捷入口（内置 p2p，与 p2pc 同协议，破坏性变更双端须同版——当前为协议 v6）。

安全：启动生成随机令牌，但**日志/URL 不打印长期令牌**——启动输出只有不含凭据的界面地址 + 60 秒有效、用后即焚的一次性配对码；浏览器用配对码换 HttpOnly/SameSite=Strict 会话 Cookie（长期令牌也可经 `--token-file` 在页面的登录表单中输入）。回环部署校验 Host 头防 DNS rebinding；上传流式落临时目录（保留原始文件名给对端），传输完即清理。六平台二进制随 Release 发布（资产名 `p2pc-web-<triple>`）。

**LAN 轻接入（R1.2，豁免四）**：默认仍只监听 `127.0.0.1`。要让同局域网手机/平板用浏览器接入，显式以 `p2pc-web --addr 0.0.0.0:12348 --token-file ~/.p2pcweb-token`（或 `--addr <本机局域网IP>:12348`）启动；桌面页面右上角「手机接入」会铸造一枚 60 秒有效、用后即焚的一次性登录码并显示二维码，手机扫码即打开本页（换 12 小时 HttpOnly 会话 Cookie）。配合「浏览器直下」二维码，手机可直接下载分享文件。**非回环监听仅限可信局域网使用**：令牌/一次性登录码/会话仍是唯一门禁（服务端不校验 Host 的部署形态不变），页面响应带 `Referrer-Policy: no-referrer`；启动日志会列出可用的局域网基址（不含凭据）。

**上传资源保护（v0.46.0）**：浏览器上传（设备直传暂存/浏览器直下/收件链接）在写盘前按 `Content-Length` 检查接收目录所在卷剩余空间（预留 64MiB；不足返回 HTTP 507 可读错误，收件链接失败自动归还；拿不到 Content-Length 或 Windows 不阻断）；`POST /api/share/cancel` 立即清理对应暂存目录，不等 TTL 时间轮；Windows 路径段校验补充 255 字符上限。

**收件链接（v0.45.0）**：在「浏览器直下」页点「生成收件链接」得到 15 分钟一次性上传链接/二维码；其他设备浏览器打开 `/u/<id>?t=…` 即可选择文件（或移动端拍照/录像）投递到本机接收目录。链接一次投递成功即失效、失败自动归还重试；上传文件先落 `.p2pcweb-tmp` 校验（大小/空文件/文件数上限）再唯一命名移入 `--out`，文件名走 `sanitizeName`（防穿越/Windows 非法字符）；收件端只写不读，不暴露主机文件列表。服务端仍保留默认回环+令牌门禁，收件链接只是受限写入凭据。

**浏览器直下增强（v0.44.0）**：分享列表图片显示缩略图、点开灯箱预览（图片/视频/音频/PDF）；`?inline=1` 仅对白名单媒体内联（HTML/SVG/XML/JS 永不内联）且支持 Range 断点；`?thumb=1&w=` 服务端标准库缩略图（jpeg/png/gif，只缩小、像素预算+并发 2 路排队）；单文件下载默认 `application/octet-stream` + `attachment`。移动端页面显示「拍照/录像」入口（`capture` 调起系统相机），上传暂存落在接收目录 `.p2pcweb-tmp` 并启动清理陈旧项；同名多文件自动加序号不覆盖。部署模板见 [packaging/README.md](./packaging/README.md)（systemd / OpenWrt procd；正式 NAS/OpenWrt 包仍归 hub 发布列车）。

**我的设备 / 设备配对 / 近场发现（R2，Layer B P1 呈现面）**：
- **可信设备列表**：页面「我的设备」页读取设备表 `~/.fcb-p2p/devices.json`（与 `p2pc devices` 同一份；`PB_P2P_DEVICES_FILE` 可覆盖）：显示已信任/已撤销、短 ID+校验位、完整 node_id（可复制）、链接密钥标记、时间与撤销原因；支持撤销（落墓碑并清空链路密钥、写审计）与移除（撤销墓碑重新配对前置）；损坏设备表 fail-closed 并给可读错误。下方可展开最近 20 条 `audit.log` 审计事件。
- **信任此设备（双方持久信任）**：发送/接收时勾选「传输成功后信任此设备」，子进程成功后把经 PAKE 身份核对的对端 node_id + 会话密钥 HKDF 派生的长期链路密钥写入设备表（双方都勾选并完成一次传输才共享同一链路密钥）；网页弹出 `trusted` 事件提示。撤销后该设备新会话在配对门直接拒。
- **设备配对二维码**：勾选信任后点「二维码」，编码 `p2pc-pair:v1?code=<口令>&trust=1&sid=<本机短ID>`；对端用「我要接收」粘贴/扫码内容即自动识别口令并勾选信任（短 ID 用于双方屏显核对），完成传输后双方互为可信设备。
- **近场发现（opt-in，默认关）**：在「我的设备」页显式开启后才在局域网广播 `fcb-beacon-v1 kind=presence`（`value="-"`、`tcp_port=0`，**零口令/码材料**；独立 UDP 端口 41028，不占用配对窗口 41027），并监听同端口公告展示「附近设备」（可信/已撤销/未登记徽标、来源 IP、最近时间）。只展示，不自动连接/信任/接受；关闭即停发停听清空；开关随本机配置持久化（缺省 `presence:false`，配置键不写即旧行为逐字不变）。

### 分发面（p2pc 随包渠道）

除本仓 Release 的独立二进制外，p2pc 还经以下渠道随包分发（版本经发布列车手动钉版管理，server 镜像与 desktop 客户端自 3.0.0 起不再随包 p2pc）：

- **fnos / qnap / openwrt 安装包**：各自随包 p2pc 二进制（应用内嵌 Beam 入口），开箱可用。

## 配置

优先级：`PB_P2P_*` 环境变量 > 配置文件（`--config` / `CONFIG_PATH`）> 内置默认。完整样例见 [configs/config.yaml](./configs/config.yaml)。

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `PB_P2P_SERVER_PORT` | `12346` | HTTP/信令端口 |
| `PB_P2P_SERVER_BEHIND_PROXY` | `false` | 反代部署置 true（从 X-Forwarded-For **末段**解析客户端 IP，首段客户端可伪造不可信） |
| `PB_P2P_SERVER_TRUSTED_PROXIES` | — | 可信反代网段 CIDR（逗号分隔）；设置后仅直连对端落在网段内才采信 XFF，从右向左跳过可信跳 |
| `PB_P2P_TLS_CERT` / `PB_P2P_TLS_KEY` | — | 成对配置时 HTTP/WS 信令以 TLS 提供（推荐反代终结，裸机公网直连才用） |
| `PB_P2P_REGISTRATION_MODE` | `open` | `open` 开放注册 / `token` 邀请制 |
| `PB_P2P_REGISTRATION_TOKEN` | — | token 模式的共享注册密钥 |
| `PB_P2P_ADMIN_PASSWORD` | — | 留空 = 管理 API 整体禁用；生产必须注入 |
| `PB_P2P_ANNOUNCE_MAX_PER_NODE` | `1000` | 单节点公告配额 |
| `PB_P2P_ANNOUNCE_MAX_TTL` | `168h` | 公告最大存活 |
| `PB_P2P_REGISTRATION_MAX_NODES` | `5000` | 全局节点租约上限（内存耗尽防护；0=默认值） |
| `PB_P2P_ANNOUNCE_MAX_TOTAL` | `50000` | 全局公告上限（0=默认值） |
| `PB_P2P_SIGNALING_ENABLED` | `true` | 信令信道开关（关闭仅影响直传配对） |
| `PB_P2P_SIGNALING_SESSION_TTL` | `10m` | 信令会话最长生命周期 |
| `PB_P2P_SIGNALING_IDLE_TIMEOUT` | `2m` | 连接空闲上限 |
| `PB_P2P_SIGNALING_MAX_PER_NODE` | `8` | 单节点并发信令会话上限 |
| `PB_P2P_REFLECTOR_ENABLED` | `true` | UDP 地址反射器（打洞前提） |
| `PB_P2P_RELAY_ENABLED` | `true` | 加密中继开关(打洞失败兜底;令牌配对非开放代理) |
| `PB_P2P_RELAY_PORT` | `12347` | 中继 TCP 端口 |
| `PB_P2P_RELAY_MBPS_PER_CHANNEL` | `10` | 单信道带宽上限（Mbps，0=不限） |
| `PB_P2P_RELAY_MAX_WAITING` | `1024` | 中继等待配对连接数上限 |
| `PB_P2P_RELAY_MAX_CONNS_PER_IP` | `16` | 中继单 IP 并发连接上限（防随机 token 占满等待槽） |
| `PB_P2P_RELAY_WAITING_TIMEOUT` | `60s` | 中继等待配对超时 |
| `PB_P2P_STORE_SNAPSHOT_PATH` | — | 快照文件路径（空=纯内存；设置后周期+停机落盘、重启恢复） |
| `PB_P2P_METRICS_STRICT` | `false` | true=未配置管理口令时 `/metrics` 直接 404（公共部署加固） |
| `PB_P2P_LOG_LEVEL` | `info` | 日志级别 debug / info / warn / error（三端共用：p2pd `log.level`、p2pc/p2pc-web `--log-level` 缺省；非法值启动即拒） |
| `PB_P2P_CODE` | — | p2pc 客户端(v0.6.2 起):`p2pc recv -` 从 env 读取口令,argv 不留码,防同机 ps 可见 |
| `PB_P2P_DEVICES_FILE` | — | p2pc / p2pc-web 客户端(P1/R2):持久设备表路径（缺省随 `--key` 目录 `devices.json`；显式给出时 node.key 亦缺省同目录——#167 身份随状态走；0600 原子写） |
| `PB_P2P_DIRECT_FAST_PUNCH_BUDGET` | `1.5s` | p2pc 直传:快打洞预算(直连尝试多久后回退中继) |
| `PB_P2P_DIRECT_PUNCH_BUDGET` | `4s` | p2pc 直传:长打洞兜底预算(回退路径里「无中继可用」时的直连尝试时长) |
| `PB_P2P_DIRECT_RELAY_PROBE_TIMEOUT` | `2s` | p2pc 直传:中继可达性探测超时(探测窗口多长算中继不可用) |
| `PB_P2P_DIRECT_RELAY_FALLBACK_ENABLED` | `true` | p2pc 直传:是否允许回退中继(false=只长打洞兜底) |
| `PB_P2P_PROXY` | — | 受限网络代理（R1.4）：`socks5://[user:pass@]host:port`（裸 `host:port`/`socks5h://` 同义）或 `http://[user:pass@]host:port`；覆盖注册中心 HTTP/WS 信令 + 中继/探测 TCP；UDP 打洞与本地 beacon 仍直连（失败照常回落经代理的中继）；非法值启动即拒 |

## API（v1）

| 方法 路径 | 说明 |
|---|---|
| `POST /v1/nodes/register` | 注册/续租（`/v1/nodes/heartbeat` 同语义别名） |
| `DELETE /v1/nodes/{id}` | 注销并级联撤公告 |
| `GET /v1/nodes/{id}` | 节点公开信息 |
| `POST /v1/announces` | 宣告 `code_hash → 本节点`（先到先得，冲突 409） |
| `DELETE /v1/announces/{hash}` | 撤销（仅宣告节点） |
| `GET /v1/resolve/{hash}` | 解析 → `{node_id, url, ...}`；未接入 404 |
| `GET /v1/directory` | **在线名录（2026-10-14）**：opt-in 可发现节点列表 `{nodes: [{node_id, name, url, box_pub, online_since}]}`，零敏感（无口令/房间信息） |
| `POST /v1/mailbox/{to_node}` | **邀请信箱（2026-10-14）**：密封邀请投递 `{from, nonce, boxed}`——纯密文，p2pd 不验内容；TTL 15min / 每箱 ≤10 条 / 单条 ≤4KB |
| `GET /v1/mailbox/{to_node}` | 弹出全部密封条目（**取后即删**；窃取=拒绝服务非泄密，收端开箱验真） |
| `POST /v1/pair` | **配对码（2026-10-18）**：亮码方建会话 `{node_id, secret, ts, sig}` → `{code(4位), ttl(秒)}`；secret 为高熵会话口令（≥12 字节），服务端持有（信任模型见安全模型） |
| `POST /v1/pair/claim` | 敲门方凭码换会话 `{node_id, code, claim_id, ts, sig}` → pending（带 `expires_in`）/ granted（一次性发放 `{secret, creator}`）；per-IP 限流 ≈30/min |
| `POST /v1/pair/approve` | 亮码方裁决 `{node_id, code, decision(accept/deny), claimer, ts, sig}`；deny 即烧码 |
| `POST /v1/pair/requests` | 亮码方拉取活跃会话与待确认请求 `{sessions: [{code, expires_in, requests: [{node_id, name}]}]}` |
| `WS /v1/channel/{hash}` | **信令信道**：同 hash 双方配对，转发不透明握手帧（见下节契约） |
| `POST /v1/telemetry/session` | **会话建立遥测（p2p#51）**：客户端上报 `{node_id, kind, path, reason, net, dur_ms, ts, sig}` → p2pd 落 `p2p_session_established_total{path}`/`p2p_session_failed_total{reason}`/`p2p_relay_fallback_total{reason}`；**v2 追加** `p2p_session_established_by_net_total{path,net}`/`p2p_session_failed_by_net_total{reason,net}`/`p2p_relay_fallback_by_net_total{reason,net}`/`p2p_relay_fallback_duration_seconds`/`p2p_direct_upgrade_total{reason}`/`p2p_direct_upgrade_duration_seconds`；kind/path/reason 为**枚举白名单**（集合外 400，脱敏：不收自由文本/地址），`net∈{public,nat,unknown}` 集合外**折叠为 unknown**（不拒绝，label 基数恒三选一）；签名负载 `node_id\|kind\|path\|reason\|net\|dur_ms\|ts`（v2），旧客户端 v1 `node_id\|kind\|path\|reason\|ts` 仍收 |
| `GET /health` · `GET /metrics` | 健康检查（显式 GET）/ Prometheus 指标 |
| `GET/DELETE /v1/admin/*` | 统计/列表/强制下线（Bearer 管理口令） |

### 签名约定

所有写操作带 Ed25519 签名（base64 std），负载为字段按序 `"\n"` 连接，签名公钥即 `node_id`：

```
注册/心跳:   node_id | url | name | version | caps(逗号连接) | ttl_seconds | nonce | ts
注册/心跳    同上 | discoverable(1/0) | public_url | box_pub        ← 名录扩展段（2026-10-14）
公告:        node_id | code_hash | expires_at | size_hint | ts
注销节点:    node_id | ts
撤销公告:    node_id | code_hash | ts
配对-建会话: pair-create | node_id | secret | ts                        ← 配对码（2026-10-18）
配对-敲门:   pair-claim | node_id | code | claim_id | ts
配对-裁决:   pair-approve | node_id | code | decision | claimer | ts
配对-轮询:   pair-requests | node_id | ts
遥测上报:    node_id | kind | path | reason | net | dur_ms | ts   ← v2（2026-11-17，p2p#51）
遥测上报:    node_id | kind | path | reason | ts                 ← v1（旧客户端，服务端兼容收）
```

名录扩展段（`discoverable`/`public_url`/`box_pub` 任一出现时）必须使用扩展负载签名；请求携带扩展字段但签旧负载一律 401。未携带扩展字段的注册（旧客户端）**不触碰**既有名录状态（sticky：federation 心跳与 p2pc 直传注册共写同一 node_id，不会互踩名录可见性）。`discoverable=1` 必须携带合法 `box_pub`（32 字节 X25519 公钥 hex，自 Ed25519 节点私钥 seed 推导）。

`ts` 为 unix 秒，允许 ±300s 偏移。参考实现见 [scripts/smokegen](./scripts/smokegen)（生态侧已由 core `federation` 域服务封装）。

## 信令信道协议

口令即房间号：发送方设备与接收方以**同一口令的 SHA-256** 接入 `WS /v1/channel/{code_hash}`，服务端按到达顺序配对（首个收 `waiting`，第二个配对成功双方各收 `paired`），之后在两 peer 间转发不透明帧。服务端职责止步于配对+转发+治理；PAKE/打洞/传输全部在对等端完成。

**准入（hello 帧，接入后 10s 内必须发出）：**

```json
{"type":"hello","node_id":"<hex>","ts":1700000000,"sig":"<base64 std>"}
```

签名负载逐字节为 `"channel-join\n<node_id>\n<code_hash>\n<ts>"`（Ed25519，私钥即节点身份密钥；node_id 必须处于有效租约内）。匿名者与未注册节点进不了门。

**服务端帧：**

| 帧 | 说明 |
|---|---|
| `{"type":"waiting"}` | 首个接入者：等待对方 |
| `{"type":"paired","peer_id":"<对方 node_id>"}` | 配对成功（双方各收一份；**接收方必须与 resolve 返回的源 node_id 交叉核对，防换人**） |
| `{"type":"data","from":"<发送方 node_id>","payload":"<base64>"}` | 转发的握手帧 |
| `{"type":"peer_left"}` | 对方断开 |
| `{"type":"error","message":"…"}` | 协议违规/会话超时 |

关闭码：`4001` hello 缺失或非法 · `4002` 信道占用或超配额 · `4003` 未授权（签名/身份/租约）。

**客户端义务（安全契约，p2pc 已全部实现）：**

1. 配对后先跑 **PAKE**（p2pc 用 [schollz/pake](https://github.com/schollz/pake) SIEC 曲线 2 消息流），data 帧里传不透明 PAKE 消息——服务端可见但无法推导密钥；
2. PAKE 完成后再传**候选地址**等敏感信息，且必须用 PAKE 派生密钥加密——明文候选=可被注入劫持；
   候选里的 `verdict_cap`/`fam_cap`（可选字段，旧对端忽略）表示本端支持
   **打洞判定互告**与**族协商**：打洞结束后双方互告 punch 结论
   （`{"t":"post","failed":<bool>,"fam":"<族>"}`，与候选**同一密钥**密封）与
   「可以拨了」回执（`{"t":"ack"}`）⇒ 发送侧据此**定向监听**对端要拨的那一族
   （消除双族错位下的拨入扑空）。**只有对端广告了能力才发带族/回执的帧**
   ⇒ 旧对端收到的一直是它认识的形状 ⇒ 互操作不劣化；
   候选里的 `verdict_cap`（可选字段，旧对端忽略）表示本端支持**打洞判定互告**：双方广告了该能力时，
   打洞结束后互告 punch 结论（`{"t":"verdict","failed":bool}`，与候选**同一密钥**密封）——
   发送侧据此判断「对端会不会拨入」，避免兜底监听空转一个预算（见 docs/S1-PARALLEL-FALLBACK.md）；
3. 打洞：反射器取公网映射 + LAN 候选，UDP 同时开洞（探针须可解密=身份确认）；成功走 QUIC（会话级证书指纹钉定 mTLS）直连；
4. 失败走中继：令牌=PAKE 派生凭据，传输首帧 AEAD 认证（令牌被窃仅构成 DoS）；
5. 响应服务端 ping（主流 WS 库默认自动回 pong；pong 与数据帧均续空闲期）。

**服务端治理**（均可配置）：data 帧负载 ≤16KB · 会话 TTL 10 分钟 · 连接空闲 2 分钟 · 单节点并发会话 8 · 全局 1024；已满信道拒绝第三人（4002）。

## 配对码协议（2026-10-18）

4 位数字定时码替代 12 位口令的人手转抄：**配对码是「门牌号+门铃」，不是钥匙**。
亮码方在注册中心登记高熵 secret（复用 12 位口令生成器，≈60bit），服务端签发 4 位
码（TTL 5 分钟）；对方凭码 claim（节点签名准入），经亮码方**人工接受门**批准后
一次性兑换 secret——此后双方走完全既有的信令信道 → PAKE → 打洞 → 传输链路，
**wire 协议零改动**。

```
发送方(亮码)                    注册中心                         接收方(敲码)
  │ POST /v1/pair {secret,sig}    │                                │
  │◄────── {code:"4823",ttl:300} ─│                                │
  │ 轮询 /v1/pair/requests …      │      输入 4823 → POST /claim   │
  │                               │◄───── {status:"pending"} ──────│
  │◄─ requests:{from,name} ───────│                                │
  │ 「设备 X 请求连接 [接受]」      │  （claim 同 claim_id 轮询兑换）  │
  │──── approve {accept} ────────►│───── {secret, creator} ───────►│
  │  joinChannel(secret) ◄────────┼─────────► joinChannel(secret)  │
  │        此后与既有链路逐字节相同：版本协商 → PAKE(secret) → 候选 → 打洞/中继
```

- **端点语义**：claim 首调以 `claim_id` 占 pending 位（他人抢入 409）；approve
  accept 挂起发放、deny 即烧码；secret 一次性发放即出表，无重放窗口。
- **客户端形态识别**：4-8 位纯数字自动按配对码认领（口令为 12 位分组建制，无形状冲突）；查无此码回退口令解析，`--pair` 强制只走配对。CLI `p2pc send
  --pair`（亮码发送）/ `p2pc recv --pair`（反向亮码）/ `p2pc send <码4-8位>`（敲码
  推送）；p2pcweb 发送页「改用 4 位配对码」开关 + 接受门卡片，接收框自动识别。
- **降级**：`pairing.enabled=false` 或旧注册中心（无端点 404）→ 客户端明确报错
  「不支持配对码，请使用口令直传」；旧客户端 + 新服务端完全无感（端点纯增量）。

## 安全模型

- **注册中心不接触明文口令**：公告只存 `SHA-256(口令)`；解析方须持有口令才能计算哈希查询。
- **离线枚举防线在宣布侧**：生态客户端（core）只对熵 ≥40bit 的口令发联邦公告，短数字取件码不出站；解析接口按 IP 严格限流。
- **身份不可冒名**：node_id 即 Ed25519 公钥，全部写操作验签；管理端可强制下线作恶节点。
- **限流分层**：读/写/管理路径独立令牌桶，超限 429；resolve 叠加 per-hash 维度封顶（IP 池绕不过的单口令枚举闸），反代部署采信 XFF 仅限可信网段且取末段（首段可伪造）。
- **传输协议版本协商（v3）**：配对后 PAKE 前双方显式交换协议版本，不一致给出可读错误而非密码学报错；QUIC 直传大文件多流并行（每流独立派生密钥防跨流 nonce 重用），中继/续传恒单流。
- **信令信道准入**：WS 接入须持节点 Ed25519 签名（channel-join 负载）+ 有效租约；帧限 16KB、会话 TTL/空闲上限、单节点与全局配额——不存在匿名可占的房间。
- **配对码信任模型（如实声明）**：4 位码只作「门牌号+门铃」——房间号与 PAKE 密码均为亮码方登记的 60bit secret，码猜中（枚举防线=claim per-IP 限流+拒绝即烧码+一次性发放+接受门）也拿不到数据面。但**注册中心持有 secret**，理论上可冒充任一端——这是服务端签发短码的固有代价（与文件柜取件码同构）；今天的 12 位口令模型里注册中心零知识、不可 MITM，对端到端信任要求最高的场景请继续使用口令直传。二期扩展点：SAS 校验（PAKE 会话密钥派生 4 位指纹，双方屏显口头比对）。
- **中继默认开启**但非开放代理:配对须 PAKE 派生令牌,无令牌连接 60s 超时即断,另有等待槽/单 IP/带宽三重上限(先通后优:中继上起传,后台打洞成功后文件边界自动升级直连)。
- **传输协议版本校验（v6）**：配对后 PAKE 前双方严格等值比对协议版本，不一致给出可读错误而非密码学报错；支持多文件分片 manifest 流（逐文件授权/部分接受/目录白名单消毒/zstd 压缩/单遍哈希）+ 文本/剪贴板小消息（R3）；多注册中心按 rendezvous hashing 零协调分片，失败顺延。

## 生态导航

| 仓库 | 角色 |
|---|---|
| [pigeonbox](https://github.com/pigeonbox/pigeonbox) | 装配 hub：go.work + 文档 + 部署清单 |
| [contracts](https://github.com/pigeonbox/contracts) · [core](https://github.com/pigeonbox/core) | 契约层 · 业务核心库（`federation` 域服务对接本服务） |
| [server](https://github.com/pigeonbox/server) · [frontend](https://github.com/pigeonbox/frontend) | 独立部署壳 · Web 前端 |
| [fnos](https://github.com/pigeonbox/fnos) · [desktop](https://github.com/pigeonbox/desktop) | 飞牛 fnOS 适配 · 桌面客户端（直传对等端） |
| [charts](https://github.com/pigeonbox/charts) | Kubernetes Helm Chart |

依赖方向：`server / fnos / frontend → core → contracts`；p2p 为叶子仓，业务链零生态依赖（stdlib net/http，无 Hertz，CI 守卫强制），不在依赖链上。唯一允许的地基层依赖是 [oekit](https://github.com/oekit)（pkg/concurrency 等微库矩阵，接替已归档的 kit；依赖方向恒为 p2p → oekit 单向无环）。

## License

[Apache-2.0](./LICENSE) — `Copyright 2026 PigeonBox`。本项目为独立实现，未移植 vastsa/PigeonBox（LGPL-3.0）或 schollz/croc（MIT，仅以依赖方式参考其 PAKE 思路）的源码。
