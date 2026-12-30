# PigeonBeam 安全评审底稿（2026-12-20，Layer B P1–P5 + wire v6 / sync sv2）

> **状态说明（如实声明）**：本文件是 **p2p 仓内部安全评审** 的完整底稿与逐项证据，
> 覆盖 `docs/WIRE-V6-SYNC-DESIGN-DRAFT.md` §6 与 `docs/LAYERB-P1-TRUST-PRESTUDY.md` §7 检查表，
> 并记录本轮评审发现与已落地的加固修复。
> **外部独立安全评审/签核尚未完成**——`docs/PRODUCT.md` 与 hub#517/#559 中的外部签核门槛仍保持 OPEN，
> 本文件不冒充外部审计报告。对外发布/随包切换前须由台账 owner 决定是否补外部评审。

## 1. 范围与版本

| 组件 | 版本/标识 | 说明 |
|---|---|---|
| `p2pc` / `p2pc-web` / `p2pd` | 本评审随 v0.38.0 发布 | 单仓三二进制；本评审覆盖 `internal/client`、`internal/registry`、`internal/server`、`internal/wire`、`cmd/p2pc`、`cmd/p2pcweb` |
| wire 传输协议 | **v6**（严格等值） | v5/v4 端协商层可读拒绝；文本 `MsgText`/`MsgTextAck`；同步消息 20–29 |
| 同步子协议 | **sv2**（版本向量合并） | v0.36.0 起；完整快照交换 + 确定性合并 + 冲突副本/墓碑物化 |
| 信任地基 | P1（devices.json / audit.log / link key） | P1 地基 + R2 呈现面 + 审计哈希链（v0.33.0） |
| 同步产品面 | CLI `sync-folder` / `sync-plan` / p2pc-web「目录同步」 | v0.32–v0.37 |

不在范围：PigeonBox 业务侧（server/core/hub）权限、P2P 以外 Web 安全（由各自仓评审）、
上游 `oekit`/`oagentkit` 供应链审计（仅使用其 lockdown 规则与既有模块）及独立第三方渗透测试。

## 2. 资产、角色与信任边界

**资产**
- 节点身份根 `node.key`（Ed25519 seed）；设备表 `devices.json`（含 32B `link_key`）；
  `audit.log` 审计链；同步数据与元数据（`sync/<folder_id>.json`、`sync/plans.json`、本地共享目录内容）；
  长期会话密钥/PAKE 会话密钥；目录/信箱中的联邦元数据。

**信任边界**
- `p2pd` 注册中心/信令/中继：**不可信中继**——只看到口令哈希、公告、密文控制帧/数据帧、`/health` 等；
  不接触明文口令、link key、文件内容。同步 rendezvous code 由双方 `link_key` + 排序 node_id 经 HKDF 派生，
  注册中心仅见其 SHA-256 公告。
- 设备对端：**已信任设备仍按恶意对端建模**（协议解析/路径/资源上限/版本向量合并全部做不可信输入处理）。
- 本机其他用户：`p2pcweb` 默认回环监听 + 随机令牌/Cookie + Host 校验；`p2pc` 仅本机 CLI。
- `p2pcweb` 本机管理员：可配置同步计划根目录（要求已存在普通目录、拒 symlink），属本地受信管理员能力。

**主要攻击面**
1. 恶意/失控可信设备：构造非法索引条目、超限快照、非法块表、路径穿越、符号链接、冲突副本名注入、重复 name/seq 乱序、版本向量伪造。
2. 被动/主动网络攻击者与不可信中继：窃听、篡改、重放、拒绝服务；PAKE + AEAD + 严格版本协商 + 撤销门。
3. 本机低权用户/同机进程：读取 argv/env 中的 bearer 口令（已消除：`PB_P2P_CODE` env；p2pc-web 子进程 env 白名单）；读取密钥/设备表/审计（0600）；篡改审计日志（哈希链可检出）。
4. 本地用户误操作/TOCTOU：扫描后继续改写文件与同步落盘/墓碑删除竞态；SSE 慢消费者/断线事件丢失。

## 3. §6 检查表逐项结论（内部评审）

| # | 检查项（§6/§7） | 结论 | 证据（代码/测试） |
|---|---|---|---|
| 1 | **信任**：只在 P1 可信设备间同步；撤销/TOCTOU 每请求复查；审计记 sync 事件；ad-hoc 口令不启用同步 | ✅ 通过（本轮补齐 sync 审计） | `internal/client/sync_session.go`：`SyncWithPeer` 强制设备表 trusted + 32B link_key、无口令同步入口；`DeriveSyncRendezvousCode`（HKDF 域分隔）；`CheckPeer` 在握手/快照每帧/合并应用前/块服务/块拉取每块复查；`recordSyncAudit` 写 `sync_completed`/`sync_failed`（哈希链）；`TestSyncWithPeerRejectsUntrustedAndRevoked`、`TestSyncWithPeerTrustedEndToEnd`（审计链校验）、`TestSyncCheckPeerGate` |
| 2 | **路径/文件**：`sanitizeRel` 同口径；拒绝符号链接；落盘限定 folder 根不越界；冲突副本/墓碑物化安全 | ✅ 通过（本轮加固 TOCTOU） | `syncTargetPath`（逐段拒 symlink、Rel 越界检查）；`ScanFolder` 跳过 symlink；`ChooseSyncBlockSize`/`ComputeSyncBlocks`/`pullOneFileBlocks`/`serveOneBlock` 拒 symlink/非普通文件/越界块；`validateSyncEntryName`；`materializeSyncConflictPlan` 本轮新增 `verifyLocalFileMatches`（大小+块哈希复验，扫描后本地改动则 fail-closed 拒绝复制/删除）；p2pc-web plan add 要求已存在普通目录并拒 symlink；`TestMaterializeSyncConflictPlanRefusesChangedLocalFiles`、`TestSyncMergeConflictMaterializesConflictCopy`、`TestSyncMergeUnionAndTombstoneDeletion`、`TestScanFolder` |
| 3 | **资源上限**：单帧 1MB；索引/条目/块数/响应字节上限；zstd 上限；内存按字节限额 | ✅ 通过（本轮补合并后条目上限） | `wire.MaxMessageSize`=1MB；`syncFragmentTarget`=512KiB；`maxSyncEntries`=100k、`maxSyncTotalBytes`=64MiB；本轮 `mergeSyncFolder` 增合并结果条目上限检查（`TestMergeSyncFolderRejectsTooManyEntries`）；`maxSyncBlocksPerEntry`=2000、`maxSyncBlockBytes`=16MiB、`syncBlockChunkSize`=256KiB；`maxZstdDecodeBytes`=2MiB；`SyncPlanStore`≤128；HTTP body 8–16KiB 限制；SSE 回放窗口 256 帧（残留风险见 §4-F6） |
| 4 | **重放/乱序**：wire epoch/seq 重放窗；应用层版本向量/合并确认；不信任 mtime 排序 | ✅ 通过 | wire AEAD nonce 方向标签 + epoch/seq；sv2 完整快照交换 + `mergeSyncFolder` 对称确定性合并 + Config 双向 index_id/seq 核对；条目版本向量 `DevicePrefix+Count`（非 mtime），缺失版本按内容指纹合成确定性版本；同版本不同内容显式失败；冲突副本名确定性；`TestSyncIndexConvergence`、`TestSyncIndex10kFragmentation`、`TestSyncMerge*`、`TestMergeSyncFolderLegacySyntheticVersions` |
| 5 | **状态机边界**：已认证且 folder 已共享才处理；非法 JSON/未知帧/超限显式错误+关闭；文本转义不自动执行 | ✅ 通过 | `handshake` 校验 sv=2 + 预期 peer node_id；`readExpected` 拒绝未知类型/`SyncError`/`NeedFull`；快照校验 folder/index/seq/重复 name/非法条目、中途错误 drain 剩余分片防半双工互锁；文本 `NormalizeTextMessage`（≤64KiB UTF-8、kind、名称消毒）与 `EscapeTextForDisplay`，拒绝不自动执行/写剪贴板；`TestNormalizeTextMessage`、`TestEscapeTextForDisplay`、`TestSyncIndexRejections` |
| 6 | **不可信中继**：服务器只见密文；中继 token 仍由 PAKE 派生 | ✅ 通过 | wire 全帧 AEAD（ChaCha20-Poly1305，HKDF 派生方向密钥）；中继 token=`relayToken(session)`；信令信道仅明文版本帧/加密候选与控制帧；同步数据/控制全走 `wire.Conn`；注册中心仅存 code hash；`TestTextConnAcceptReject`、`TestSyncWithPeerTrustedEndToEnd` |
| 7 | **私钥与本地存储**：私钥不落日志；devices/audit/plans/index 0600 + 原子写；无口令/会话密钥 | ✅ 通过（审计链残留见 F5） | `node.key` 0600 且不进日志；`DeviceStore`/`SyncPlanStore`/`FolderIndex` 临时文件+fsync+rename 0600；`audit.log` 0600 O_APPEND + `oekit/pkg/auditchain` sha256 链；目录 0700；p2pc-web 子进程 env 改 `oekit/pkg/procx.ChildEnv` 白名单（`TestChildArgvHasNoSecret`）；`devices audit --verify` 检出篡改/删行/断链/未入链行（`TestVerifyAudit*`） |
| 8 | **失败可读**：revoked/异版本/损坏/超限/合并冲突不静默降级为信任 | ✅ 通过 | `checkVersion` 严格等值 + 可读升级提示；设备撤销/不可信/损坏设备表/同步错误全部可读 `code`/`hint`（`cmd/p2pc/errors.go`）；`sync_error` 不终止周期；失败不自动信任/不降级（`TestNoVersionCompatSneaksBack`、`TestNegotiateIncompatiblePeers`、`TestSyncWithPeerRejectsUntrustedAndRevoked`） |
| 9 | **SSE/网页面**：鉴权、重放/断线恢复、慢消费者、无敏感信息泄漏 | ✅ 通过（残留见 F6） | `/api/sync*` 全在 `guard` 后（恒时令牌/Cookie + Host 校验）；SSE `oekit/pkg/sse` 游标回放 + Last-Event-ID + 陈旧游标回落状态快照（`TestSSE*`）；审计 API 不返回 `link_key` 原文（`TestDevicesAPICRUDAndAudit`）；`/api/sync` 只返回短 ID/名称/路径/索引计数 |
| 10 | **依赖/供应链** | ✅ 通过（CI） | 无新增第三方模块（`fsnotify` 由既有 indirect 提升 direct；`oekit/pkg` v0.85）；CI `go test -race ./...`、`go vet`、`govulncheck`、`golangci-lint v2.14`、gitleaks、Dep guard 全绿（v0.37.0 main CI） |

## 4. 本轮评审发现与处置

| ID | 级别 | 问题 | 处置 | 状态 |
|---|---|---|---|---|
| **F1** | 高（数据完整性） | 冲突副本物化/墓碑删除在「扫描后本地文件被修改」时会丢新内容或物化错配内容（TOCTOU） | `materializeSyncConflictPlan` 依计划携带的扫描时期望 `Size/Blocks` 先 `verifyLocalFileMatches`（大小 + 块哈希）；不一致 fail-closed 拒绝复制/删除并提示重新扫描；新增 `TestMaterializeSyncConflictPlanRefusesChangedLocalFiles` | ✅ 已修（v0.38.0） |
| **F2** | 中（资源上限） | sv2 合并结果最多可为两端条目之和（并发冲突副本可再膨胀），超过单快照 10 万条上限 | `mergeSyncFolder` 增加合并后 `len(merged) > maxSyncEntries` 拒绝；新增 `TestMergeSyncFolderRejectsTooManyEntries` | ✅ 已修（v0.38.0） |
| **F3** | 中（可审计性） | §6 要求 `audit.log` 记录 sync 事件，但同步成功/失败此前未写审计 | `SyncWithPeer` 经 `recordSyncAudit` 写 `sync_completed`（folder/文件数/字节/冲突数）与 `sync_failed`（错误摘要≤200 rune，不含口令/密钥）；随审计哈希链可验；e2e 断言 | ✅ 已修（v0.38.0） |
| **F4** | 中（可用性/串扰） | 同步 rendezvous code 仅由 link_key + 排序 node_id 派生，不含 folder_id：同对端多目录若被**并发**发起会共用同一注册中心信道；进程内调度已按 peer mutex 串行，但 CLI 与 p2pc-web 两进程同时同步同一对端仍可能碰撞 | **已缓解（v0.39.0）**：新增 `internal/client/lockfile.go` 本地跨进程锁（O_CREATE\|O_EXCL + 持有者心跳刷新 mtime + 陈旧锁原子 rename 回收）；`SyncWithPeer` 以 `SyncPeerLockPath(devPath, peer)` 互斥同一设备同对端会话（不同对端互不影响）；`TestLocalFileLock*`、`TestSyncWithPeerHonorsPeerLock`。后续可再把 folder_id 纳入 rendezvous 派生（需协议版本配合） | ✅ 已缓解（v0.39.0） |
| **F5** | 低（审计并发） | `audit.log` 追加仅进程内 mutex + O_APPEND，无跨进程文件锁；多进程（CLI/daemon/p2pc-web）并发写可能分叉哈希链（`VerifyAuditFile` 可检出，不会静默通过） | **已修（v0.39.0）**：`AppendAudit` 以 `audit.log.lock` 本地文件锁串行「读尾哈希 → 算新哈希 → O_APPEND 写入」（读写仍无共享锁；校验可检出并发截断） | ✅ 已修（v0.39.0） |
| **F6** | 低（内存上限） | SSE 回放窗口固定 256 帧（不按字节封顶）；单条日志行上限 1MB，极端本地日志可占用较大回放内存 | **已修（v0.39.0）**：`Manager` 回放窗口同时受 256 帧与 `sseReplayMaxBytes=1MiB` 字节上限约束（至少保留最新一帧）；`TestSSEReplayWindowBoundedByBytes` | ✅ 已修（v0.39.0） |
| **F7** | 流程 | 外部独立安全评审/签核未完成；NAS 三端 `P2PC_REF` 仍 v0.11.0（wire v4）一线，最新发布 v0.38.0/v0.39.0（wire v6 + sv2）需走列车显式抬版 | 发布/随包编排见 `docs/V6-FLEET-ROLLOUT.md` 与 hub#559/#517；**未经外部签核/owner 拍板不绕列车手改** | ⚠️ 流程待办 |
| **F8** | 低（可用性） | 撤销状态仅本机设备表生效，不向对端广播撤销声明；被撤销设备被本机拒绝，但对方可能仍信任本机（双方需各自 revoke） | 设计边界（D-P1-4：v0 本机手动+审计）；文档/UI 明确提示双方各自撤销；后续可做签名撤销声明同步 | ⚠️ 设计边界 |

> 首轮（v0.38.0）已修复 F1/F2/F3；后续 v0.39.0 已修复/缓解 F4/F5/F6（本地跨进程同步对端锁、审计追加跨进程锁、SSE 回放字节上限）。F7（外部签核/随包发车）与 F8（撤销状态仅本机生效的设计边界）仍为流程/边界待办，不阻塞内部评审结论。

## 5. 验证记录

- 全量测试：`GOWORK=off go test ./... -count=1`（`internal/client` 全量、`cmd/p2pc`、`cmd/p2pcweb`、`internal/interop`、`internal/registry`、`internal/server`、`internal/signaling` 等全绿）。
- 竞争检测：`GOWORK=off go test -race ./...` 由 CI 执行且绿；本轮新增/变更面另跑 `-race`。
- 静态/供应链：`go vet ./...`、`gofmt -l .`、`go mod tidy -diff`、`golangci-lint run ./...`（0 issues）、
  CI `govulncheck`、gitleaks、Dep guard 全绿。
- 负对照重点：`TestNoVersionCompatSneaksBack`、`TestNegotiateIncompatiblePeers`、`TestSyncIndexRejections`、
  `TestSyncCheckPeerGate`、`TestVerifyAuditDetectsTamperDeleteAndCorruptTail`、`TestMaterializeSyncConflictPlanRefusesChangedLocalFiles`、
  `TestMergeSyncFolderRejectsTooManyEntries`、`TestChildArgvHasNoSecret`。

## 6. 结论（内部）

- Layer B P1–P5 + wire v6 + sync sv2 的 §6 检查项在内部评审范围内 **全部有对应防线与测试证据**；
  本轮发现 3 项可修问题已修复并测试（F1/F2/F3），其余残留项已明确边界与后续动作。
- **外部安全评审签核仍为待办**；在 owner 完成外部签核/拍板前，任何对外随包切换不得把本文件当作外部审计通过证明。

## 7. v0.39.0 残留加固验证补充

- F4/F5/F6 修复后新增单测：`TestLocalFileLockExclusiveReleaseAndStale`、`TestSyncWithPeerHonorsPeerLock`、
  `TestSSEReplayWindowBoundedByBytes`；`AppendAudit` 既有 2000 条链测试仍通过。
- 全量 `go test ./...`、`go vet`、`gofmt`、`go mod tidy -diff`、`golangci-lint` 与 main CI 全绿。
- 外部独立签核（F7）与撤销仅本机生效（F8）仍为流程/边界待办，未改变。

## 8. v0.40.0–v0.46.0 增量安全评审（2026-12-25 补充）

> 内部评审底稿随 v0.38.0 发布；车队随包候选已推进到 **v0.46.0**（2026-12-24 发布，wire v6 / sync sv2
> 不变）。本节按版本对 v0.39.0 之后的安全相关增量逐项复核，口径与 §6/§7 相同：
> **不冒充外部审计**；外部签核（F7）仍 OPEN。

| 版本 | 增量 | 安全评估 |
|---|---|---|
| v0.40.0 (#155) | digest 无变化快路径：`SyncHello.folder_digests`（sv2 内向后兼容可选字段），双端摘要一致跳过索引交换 | 在既有可信会话内运行，不新增认证/信任面；摘要为确定性 SHA-256，比较先于索引交换（减少无谓数据面）；无新增解析放宽 |
| v0.41.0 (#156) | doctor 本地自检（devices/audit/sync，只读、损坏 fail-closed）；p2pc-web 同步守护（进程内调度、计划热重载）；fuzz 套件 5 组；块 zstd 压缩（`block_compress` 双方声明协商，专用 16MiB 解压上限 + 长度/sha256 复验）；`.p2pignore`（gitignore-lite，非法 glob fail-closed，被忽略既有文件转墓碑） | 解压炸弹防线（专用 zstd 上限 + 复验）是关键新增控制 ✓；doctor/守护为本地只读/本地编排，无新网络面；fuzz 属加固；ignore 规则 fail-closed ✓ |
| v0.42.0 (#157) | watcher 可靠性（移入目录补递归 watch、错误限频全扫）；`SummarizeSyncFolderIndex` 只读摘要；扫描并发（Workers 缺省 min(NumCPU,4)、上限 32、负值拒；输出排序确定性不变） | 扫描并发有界且输出确定 ✓；watcher 无新攻击面；摘要只读不落盘 |
| v0.43.0 (#158) | 依赖全量升级（oekit 矩阵 v0.88、quic-go v0.67 等）；p2pcweb `sse.NewResponderCtx`→`sse.NewResponder` 等值迁移 | 红利吸收 quic 逐帧重传/ACK O(n²) 修复与 httpjson 有界读体（#163，未发布随下一版）；各模块 BREAKING 逐项核对不触及本仓用法 |
| v0.44.0 (#160) | Windows 文件名校验（ADS 冒号/保留设备名/结尾点空格）；p2pc-web 全局 CSP + nosniff/Referrer-Policy/X-Frame-Options；直下 `?inline=1` 媒体白名单（HTML/SVG/XML/JS 永不内联）；上传暂存（同卷 `.p2pcweb-tmp` 0700、拒软链、启动清 24h 陈旧、单次 1000 文件上限） | 浏览器面纵深加强 ✓：CSP 全局化 + 内联白名单杜绝 stored XSS/内容嗅探路径；暂存目录消除软链/跨卷竞态 |
| v0.45.0 (#161) | 浏览器收件链接：一次性 `/u/<id>?t=<token>`（15min、≤4 在席、成功即消费、常量时间 token 比较）；只写不读（暂存校验后 `sanitizeName`+`os.Link` 原子占名）；`X-P2PC-Inbox` 头必带 + 拒 `Sec-Fetch-Site: cross-site` | 无登录态下最小心暴露面：一次性 token + 只写 + 跨站防护三重防线 ✓；无目录遍历（commit 前消毒）与覆盖竞态（Link 原子占名）✓ |
| v0.46.0 (#162) | 写盘前磁盘空间保护（Content-Length 预检、预留 64MiB、507；收件失败不消耗一次性链接）；取消分享立即清暂存；Windows 255 字符段上限 | 资源耗尽缓解（DoS 面收紧）✓；清理提前不改时间轮兜底语义 |
| main @ #163 | 依赖升级（未发布，随下一版本） | 同 v0.43.0 口径，发布时复核 |

**结论**：v0.39.0 之后未新增跨信任边界的原语；新增面（压缩/收件链接/内联白名单/ignore 规则）均带
显式限额或 fail-closed 防线并有测试覆盖。内部评审覆盖延展至 **v0.46.0**。

**外部签核包**（owner 交外部评审人时提供）：本文件 + `docs/WIRE-V6-SYNC-DESIGN-DRAFT.md`（wire v6/sv2
设计）+ `docs/COMPAT-MATRIX.md`（断代矩阵）+ `docs/V6-FLEET-ROLLOUT.md`（随包编排/闸门）+
`docs/lab/soak/`（实验室长跑脚手架与判读口径）。

**soak（F7 关联）**：2026-12-25 起在实验室 rpi-k3s 以 v0.46.0 双端长驻同步取证（`docs/lab/soak/`）；
首小时发现 p2p#164（发起方周期性误报 `sync_error`「Application error 0x0 (remote)」，数据仍收敛，
audit 链双端 verify 绿）——P2 可靠性/可观测项，不构成数据面风险；是否随包前修复（发新版本重启
soak 窗口）由 owner 结合随包时间表拍板（见 `docs/V6-FLEET-ROLLOUT.md` §4）。

## 9. v0.47.0/v0.47.1 与 soak 实证补充（2026-12-25）

- **v0.47.0**（#163，2026-12-24）：依赖全量升级，无新攻击面；§8 口径不变。
- **v0.47.1**（#166，2026-12-24T17:19Z）：修复 #164——同步会话终止时 `xport.finish` 等待方向与 final 帧
  方向相反（响应方写完末个 PullDone 即 `CloseWithError(0)`），发起方周期性误报
  「同步服务帧接收: Application error 0x0 (remote)」。修法 `sw.finish(self > peer)`（写 final 方等对端
  先拆）。回归 `TestSyncWithPeerRepeatedRoundsNoTerminationRace`（真 QUIC 直连 12 轮）修复前第 1 轮即红、
  修复后全绿；**实验室 soak 换血后同环境对照验证通过**（v0.46.0 发起方 ~87% 周期假失败 → v0.47.1 双端
  20/20 done、0 错误）。属可靠性修复，不改变信任边界/密码学/wire。
- **soak 新发现 #167**（P2，产品侧待拍板）：node.key 缺省 cache 目录（易失）与同步状态（持久）生命周期
  错配 ⇒ 任一侧身份轮换后 rendezvous code 分叉，连续同步**静默失联**（resolve 持续 404/双侧挂等待）。
  soak 侧已缓解（`--key` 上 PVC + 全命令统一，见 `docs/lab/soak/README.md` 红线注释）；产品侧修法
  （状态同址缺省/doctor 自检/可读失败文案）见 #167，未改变已发布版本的信任边界。
- 内部评审覆盖延展至 **v0.47.1**；soak 窗口自 v0.47.1 发布重算（**2027-01-07 后**，`docs/lab/soak/` 判读）。

## 10. v0.48.0（#167 身份生命周期对齐）安全复核（2026-12-25）

- **改动**：`ResolveNodeKeyPath` 缺省联动——显式 `--key` 仍最高优先；key 未给而设备表显式
  （`--devices`/env `PB_P2P_DEVICES_FILE`）时 node.key 缺省落设备表同目录（身份随持久状态走，
  修 §9 #167 的静默失联根因）；两者都未给 = cache 缺省，直传场景行为不变。
- **安全面复核**：不改 wire/密码学/信任边界——rendezvous code 派生、PAKE、链路密钥、设备表
  fail-closed、审计哈希链全部不变；key 文件权限仍 0600（`loadOrCreateNodeKey` 同路径落盘）；
  身份随设备表同目录不扩大暴露面（同目录本就存放更敏感的链路密钥材料）。多进程/容器场景身份
  一致性**增强**（配对与长驻 runner 同一身份），降低「重配对」社会工程面。
- **行为提示**：v0.47− 的「显式 `--devices` 持久 + key 在 cache」形态升级后首次运行身份会轮换
  （一次性迁移成本），受影响的是持续同步（须重新 `--trust` 配对一次）；直传（口令制）无感。
  已在 COMPAT-MATRIX/TROUBLESHOOTING/README 标注。
- **新增面**：doctor `identity` 检查为只读 warn（不阻断、不落盘、无网络）；同步解析 miss/公告
  等待超时错误文案新增身份轮换指引（不含密钥/口令材料）。回归测试
  `internal/client/identity_lifecycle_test.go`（解析联动/落盘/守护/doctor/端到端轮换 miss 文案）。
- 内部评审覆盖延展至 **v0.48.0**。

## 11. v0.48.0/v0.48.1 增量补充（2026-12-26）

- **v0.48.0**（#169，2026-12-24T19:26Z）：#167 身份生命周期修复——显式 `--devices` 时 node.key 缺省
  同目录（身份随状态）、doctor `identity` 自检、同步失联文案点名「身份已轮换须重配对」。收紧面：
  消除「身份易失 × 状态持久」错配导致的静默失联；不改信任边界/密码学。
- **v0.48.1**（#172，2026-12-25T00:52Z）：#170 审计尾部撕裂自愈——AppendAudit 续链前把未提交残段
  移存 `audit.log.torn-*` 后截断续链；`VerifyAuditFile.Status` 分级 ok/torn_tail/broken_chain
  （完整行间破坏仍 fail-closed 绝不自愈，防掩盖篡改）；doctor/CLI 分级呈现。**安全口径**：自愈仅限
  「未提交残段」（无结尾换行即未成链），哈希链判定与篡改检测强度不变；torn-* 留证保留取证链。
  实验室 soak 实证：假失败/审计冻结消除，verify 全绿。
- 内部评审覆盖延展至 **v0.48.1**；soak 窗口自 v0.48.0 发布重算（**2027-01-08 前后**），
  换血 0.48.1 后继续取证（`docs/lab/soak/`）。
