# PigeonBeam（信鸽直传）产品定位与拆分路线

> 2026-10-16 拍板：**设备直传拆独立应用，联邦与注册中心留守 PigeonBox。**
> 本档是该决定的真相源：定位、边界、三阶段路线与品牌约定。

## 定位

**PigeonBeam（信鸽直传）** 是设备直传独立应用：`p2pc`（CLI）+ `p2pc-web`（网页模式）。任意两台设备端到端直传——口令即身份（PAKE）、无需账号、无需同网段、打洞优先中继兜底。

**p2pd** 是注册中心/加密中继基础设施，一份底座服务两个产品面：

- PigeonBeam 的公共 rendezvous（官方公共节点已运营）；
- PigeonBox 联邦（跨站口令路由/在线名录/邀请信箱）——联邦是「快递柜」模型的自然延伸，接收方仍是浏览器用户，**留守 PigeonBox 产品内禀能力**。

拆分依据：直传的用户是站长自己的设备（两端都要装），交互模型是「双方在线·配对·会话式」，与快递柜的「异步投递·口令取件」相反——接收方永远不会装 p2pc。两个产品面共享 p2pd 与 wire 协议栈，但业务上互不依赖。

**节点租约语义（2026-12-12 核查澄清，p2p#91）**：客户端每次会话注册一次节点租约（TTL 1h，**无周期续租**），到期由 Sweep 自动摘除——节点是**短租约对象**，「注册了就长期在目录里」是误读；这与 NAT 保活是两回事（后者由信令 WS ping 20s 与 QUIC keepalive 15s 承担）。长驻 `mailbox` 模式自带心跳续租。将来做信令长驻/断线重连前必须先补续租。全量口径与守卫见 `docs/KEEPALIVE-AUDIT.md`。

## 与 PigeonBox 的关系

| | PigeonBeam（本仓直传面） | PigeonBox（文件快递柜） |
|---|---|---|
| 用户 | 站长自己的设备（两端安装） | 匿名接收方（只有浏览器） |
| 模型 | 双方在线·配对·会话式 | 异步投递·口令取件 |
| 集成 | 可选：装了才有，缺省优雅降级 | 主产品 |

现状集成点（Phase 3 已随 3.0.0 落地）：fnos/qnap/openwrt `P2PC_REF` 随包（应用内嵌 Beam 入口）与 `pb` CLI 的联邦四子命令（`peers` / `invites` / `accept` / `push`）；server 镜像随包 `.p2pc-version`、desktop sidecar、core `p2px` supervisor、admin 直传端点及 MCP 直传工具均已退役。

## 直传维护模式（冻结新特性）

自本档起，`p2pc` / `p2pc-web` 功能面进入维护模式：**只修 bug、安全与兼容性，不做新特性**。新投入只允许流向：

1. 协议兼容窗口（Phase 2 ①）；
2. 平台打包健康度与发版链路；
3. 文档与产品包装。

**豁免 = 「投递到柜」桥**（Wave A1，hub `docs/specs/2026-10-16-two-app-split-design.md`）：p2pcweb 经 Box 公开 API（`/share/file/` + X-API-Key）把收到的文件转存为文件柜分享换取取件码。它服务的是拆分终态（两应用集成的唯一通道），不属于独立直传特性面——Box 侧零改动是验收硬条件。

**豁免二 = 「配对码」易用性收口**（2026-10-18 拍板，hub `docs/specs/2026-10-18-p2p-pairing-code-design.md`）：四位定时配对码替代 12 位口令的人手转抄，属既有口令配对流程的易用性替换面（协议零 wire 改动，新面收敛在注册中心 HTTP 端点），不是新特性方向。

**豁免三 = 「直传补课」Layer A**（2026-12-13 拍板 D3，规划稿 `docs/2026-12-10-pigeonbeam-syncthing-evolution-plan.md` §8）：豁免范围 **A1–A4**，按 **A4（配对短 ID 屏显，纯展示层）→ A2（中继池与择优）→ A1（本地发现）** 顺序交付；**A3（多活热备）不在本批**——另挂 p2p#51 遥测数据到位后再放行；A5（保活纪律核查）已随 p2p#91 以报告+守卫形态先行闭环。同批拍板的缺省值修正 **F1（中继 idle 2→4min）/ F3（未配对 janitor 5→10min）已随 p2p#114 落地**。执行约束沿既有先例：不加 CLI 旗标、`internal/wire/**` 零改动。

**豁免四 = 「体验小包」R1**（2026-12-16 拍板，规划稿 `docs/2026-12-16-pigeonbeam-landscape-and-gap-plan.md` §六）：维护模式新豁免，范围四项：① **p2pc-web 二维码**（口令/配对码/浏览器直下链接；编码器以 MIT 许可 vendored 纯前端 JS，零 Go 依赖）；② **p2pc-web LAN 轻接入**（`--addr` 非回环文档化/加固 + 一次性二维码登录，默认仍回环）；③ **p2pc CLI 便利**（`--exclude`/`--exclude-file`、`--overwrite`/`--rename`、stdin/stdout 管道）；④ **SOCKS5/HTTP 代理**（env 注入）。执行约束：`internal/wire/**` 零改动、缺省行为逐字不变、零 Go 新依赖（终端 ASCII QR 若需 Go 库单独再批）。**不在本批**：文本/剪贴板（并入 Layer B P2 wire v6，见下）。

**Layer B = 持续同步立项**（2026-12-13 拍板 D1，对本节冻结的方向性修订）：同步（设备表/索引交换/块交换/扫描冲突/产品化，P1–P5）**全量立项**，成为维护模式的第二豁免方向；**P1 启动硬前置 hub#517（Beam v5 随包切换，12-18 soak）收口**。协议承载已随 D2 拍定**选项 1（wire v6 加同步消息）**——P2 启动时按破坏性变更流程走，wire 冻结区届时以 v6 形式解冻（v5 严格等值哲学不变）。分期、判据与排期以规划稿为真相源。**2026-12-16 拍板补充（R2/R3/R5）**：P1 验收范围吸收「可信设备列表 + QR 设备配对 + opt-in 近场 presence」（R2）；P2 wire v6 设计清单加入「文本/剪贴板小消息」（R3）；PQ hybrid PAKE / SAS 核对词仅登记 watch、不进 v6 首批（R5）。细节见 `docs/2026-12-16-pigeonbeam-landscape-and-gap-plan.md` §六。

**2026-12-17 P1 地基切片先行落地（用户「都弄完」授权；设计见 `docs/LAYERB-P1-TRUST-PRESTUDY.md` 实现注记）**：在 hub#517 仍未收口、安全评审尚未外部签核的情况下，先交付**不改 v5 wire、默认 opt-in** 的 P1 地基：持久设备表 `devices.json`（0600/原子写/撤销墓碑）、`audit.log`、`p2pc devices list|show|revoke|remove`、`send/recv --trust`（PAKE 会话密钥 HKDF 派生长期链路密钥双方各自落盘）、`p2pc sync` 守护（注册租约续租/心跳重读设备表/断网指数退避重连）、配对门对已撤销设备 fresh 读盘拒绝。**尚未交付**：R2 呈现面（设备页/QR 设备配对/opt-in presence）、P2 wire v6 同步本体、活跃会话撤销推送（daemon 快照层已有，会话层随 P2 接入）；#517 收口与安全评审仍为发布/后续前置。

**2026-12-18 P1 呈现面 R2 落地（用户「继续演进」授权；仍不改 v5 wire、默认 opt-in）**：p2pc-web 新增「我的设备」页（设备表列表/撤销/移除/最近审计，设备表损坏 fail-closed）；发送/接收支持「传输成功后信任此设备」（子进程 `--trust` → 双方设备表写入 PAKE 派生链路密钥 + `trusted` 事件）；勾选信任后的二维码携带 `p2pc-pair:v1?code=…&trust=1&sid=…`（口令+本机短 ID，对端粘贴/扫码进「我要接收」自动识别并勾选信任）；「我的设备」页 opt-in 近场发现（默认关，独立 UDP 41028 广播/监听 `kind=presence`、`value="-"`、`tcp_port=0` 零码材料，仅展示附近设备，不自动连接/信任/接受；开关持久化 `presence:false`）。**仍待**：P2 wire v6 同步本体、活跃会话撤销推送、安全评审外部签核、#517 收口后随包/发车编排。

**2026-12-19 P2-A wire v6 + 文本/剪贴板小消息（用户「你来继续弄」授权；破坏性协议升级）**：`protoVersion` 5→6（严格等值延续，v5/v4 端在协商层可读拒绝）；新增 `wire.MsgText`(12)/`MsgTextAck`(13) 与同步子协议消息类型（20–25）；`p2pc send --text` / `p2pc recv` 文本会话（≤64KiB UTF-8、kind text/clipboard、展示名消毒；接收门缺省人工确认，--yes/--json/--stdout 自动接受；终端展示 `EscapeTextForDisplay` 控制字符转义；**绝不自动写系统剪贴板**）；`--json` 增 `text` 事件；连接建立后首个控制帧分流 manifest/text（文件传输状态机不变）。**仍待**：活跃会话撤销推送、安全评审外部签核、车队 v6 切换追踪/随包编排（hub#559）。

**2026-12-19 P2-B 同步索引交换引擎（用户「继续你来搞吧」授权）**：`internal/client/sync_index.go` + `sync_protocol.go` 落地同步子协议 v0（`MsgSync*` 20–25）：`FolderIndex` JSON 索引（`sync/<folder_id>.json`，version 1，0600 原子写，损坏 fail-closed，条目 name/size/mtime_ms/deleted/seq，本地 Upsert/Delete/Rename/PutBatch、`applyFull`/`applyUpdate` 严格校验）；`RunSyncSession` 双向索引交换（Hello sv=1 + 预期 peer node_id 校验、Config 双向、发起者全量/增量/空操作推送 → 对端应用确认 → 反向推送 → 确认；512KiB 分片不破 1MB 帧；10 万条/64MiB 限额；非空异 index_id 可读拒绝；中途错误 drain 防半双工互阻塞；每步 `CheckPeer` 信任/撤销复查）；测试覆盖随机条目全量→增量→反向收敛、1 万条目多分片、超限/异 index_id/非法条目负对照与 TOCTOU 门。**仍待**：CLI/daemon 同步接线与扫描器、P3 块交换、P4 版本向量/冲突、P5 网页同步面板、安全评审与 hub#559 随包。

**2026-12-19 P3 块交换引擎（用户「你来继续弄吧」授权）**：`internal/client/sync_blocks.go` + `sync_index.go` 块表扩展落地同步块交换引擎：`SyncBlock{offset,size,sha256}` 写入索引条目（可选，P2 兼容）、`ChooseSyncBlockSize`（128KiB–16MiB、<2000 条规则）、`ComputeSyncBlocks`（流式块哈希、拒符号链接）、`RunSyncFileSession`（索引交换后每共同 folder 双向拉块：缺失/损坏块逐块比对只重传坏块；`.sync-part` 跨会话续传；原子改名；空文件处理；块表校验；提供方只服务索引内匹配块并验 sha256；`CheckPeer` 复查；单 wire.Conn 顺序请求-应答兼容中继单管道；数据帧 ≤256KiB）。测试覆盖全量/反向增量收敛、坏块单块重传、续传、多帧大块、块表校验与缺失文件负对照。**仍待**：CLI/daemon 接线与扫描器、可信会话建立、直连多流块并行与吞吐压测、P4 版本向量/冲突、P5 网页面板、安全评审与 hub#559 随包。

**2026-12-19 P4-A 扫描/版本向量/冲突解决引擎（用户「继续」授权）**：`internal/client/sync_scan.go` + `sync_conflict.go`：`DevicePrefixFromNodeID`（16hex 设备前缀）；`ScanFolder`（周期全扫、只收普通文件、跳过 symlink/.sync-part、块表按 <2000 规则）；`FolderIndex.UpdateFromScan`（幂等扫描、内容变化/新增/删除递增本地版本计数与 seq、墓碑/复活、单次原子写）；`SyncEntry.Version`（可选 `{device_prefix,count}`，validate 16hex/严格升序/≤256）；`CompareSyncVersions`（支配/相等/并发）；`MergeSyncEntries` 对称合并（一致/支配新者胜、同版本不同内容报错、并发删除择一墓碑、删除 vs 修改修改胜、并发修改确定性 winner + loser 冲突副本 `<name>.sync-conflict-<prefix>-<count>` 重名追加序号）；测试覆盖扫描/版本/冲突矩阵/200 轮属性（对称、不丢数据）。**仍待**：文件层冲突副本物化、watcher、版本向量接入 P2/P3 交换流程、CLI/daemon 接线与可信会话、P5 面板、安全评审与随包。

**2026-12-19 易用性深优化（人类 + AI 使用流程）**：p2pc CLI 新增 `capabilities --json`（`p2pc.capabilities/v1`：命令/协议版本/事件/错误码/退出码/env/安全纪律）与 `version --json`；新增 `devices audit`（人读/`--json`，与 p2pc-web 共用 `client.ReadAuditTail`）；`--json` error 事件增稳定 `code`/`hint`（`version_mismatch`/`device_revoked`/`pair_code_invalid`/`peer_not_found`/`proxy_invalid`/`text_message_invalid`/`device_store_error`/`no_files`/`timeout`/`command_failed`），人读模式 stderr `✗` 后附 `提示:`；`devices remove --json`、`devices list` 表头、usage 示例/退出码说明补齐；新增 `docs/AI-USAGE.md`（契约、事件表、错误码、配方与安全纪律）并在 README/TROUBLESHOOTING 互链。**同日续优化**：PAKE 后 `peer` 事件/人读「对端身份已核对」提前展示身份；`sync --json` 输出 `daemon_*` 生命周期事件（`DaemonOptions.OnEvent`）；`devices list` 增本机短 ID；非 TTY 交互门 stderr 提示 `--yes`/`--pair-stdin`/`--json`；`-v/--version --json` 可用。

**2026-12-20 可信设备同步会话接线（用户「继续拉远端 然后迭代 合并main 再跌迭代测试」授权）**：`internal/client/sync_session.go` 新增 `DeriveSyncRendezvousCode`（link key + 排序 node_id HKDF 域分隔 64hex）与 `Client.SyncWithPeer`（设备表 trusted/link_key/撤销墓碑硬校验 → registry 公告/解析身份钉定 → 版本协商/PAKE → 候选交换/打洞/中继 → `RunSyncFileSession` 索引交换+块交换；node_id 小者公告发起、大者解析响应；`CheckPeer` 全程 fresh 撤销复查）；同步引擎首次接入真实可信会话建立。**仍待**：CLI/daemon 同步配置/调度、文件层冲突副本物化、版本向量接入 P2/P3 交换流程、watcher、P5 面板、安全评审与随包。

**2026-12-20 `p2pc sync-folder` CLI + 剩余旧版本兼容清理（用户「你来弄吧 然后删除所有兼容旧代码」授权）**：新增一次性可信目录同步命令 `p2pc sync-folder --peer --folder-id --root`（本地 `ScanFolder`/`UpdateFromScan` → `Client.SyncWithPeer` 索引+块交换；`--json` 输出 `sync_scan`/`peer`/`done`；短 ID/前缀解析；未信任/已撤销拒绝；新增稳定错误码 `peer_not_trusted`）。同批删除剩余旧版本兼容路径：注册中心只接受扩展负载签名（旧八字段签名拒绝，客户端/冒烟脚本/测试同步改签；缺省名录字段=仅续租保留既有名录状态）；打洞自述/回执/族协商改为 v6 必选（删旧 `verdict` 帧与能力位降级分支，`VerdictCap/FamCap` 恒发 true）；中继发现只认 `/health` 的 `relay_pool`（删旧服务器单端口回退，diagnose/测试/帮助同步）；p2pc-web 删除 exit 事件旧 `path` 字段（前端改用 `paths`）；清理遥测 v1 等陈旧兼容表述。**仍待**：daemon 周期同步调度、文件层冲突副本物化、版本向量接入 P2/P3、watcher、P5 面板、安全评审与随包。

**2026-12-20 上游生态深采用（用户「使用这些深度迭代改进」授权，PR #148 / v0.33.0）**：依据 oekit / oagentkit / goagent-kernel / goagent-runtime 文档迭代：
- 升级 `github.com/oekit/pkg` v0.84.0→v0.85.0（吸收 kv 中立面等，保持零新模块）；
- **p2pc-web SSE** 改用 `oekit/pkg/sse`：事件 ID 从 1 单调递增 + `Hub` 实时面 + 256 帧游标回放窗口 + `Responder`（SSE 四件套头/心跳注释帧/Last-Event-ID 补漏/慢消费者断流自愈）；前端 fetch 流解析 `id:`/`data:` 帧并在重连携带 `Last-Event-ID`；服务重启后陈旧游标回退状态快照；对照 goagent-runtime 崩溃恢复语义实现「不丢事件、断线补漏」；
- **审计日志哈希链**：`audit.log` 接入 `oekit/pkg/auditchain`（canonical 固定字段序 + sha256 前后链接 + 创世锚 + UTC 微秒归一），`AppendAudit` 尾部自洽校验后 fail-closed 续链，`VerifyAuditFile` 检出篡改/删行/断链/未入链行；CLI `p2pc devices audit --verify`（破损退出 1）与 p2pc-web `/api/devices` 的 `audit_verify` + 「我的设备」页状态展示；
- **子进程环境最小化**：p2pc-web 启动传输子进程改用 `oekit/pkg/procx.ChildEnv` 白名单（+ 显式放行 XDG_CACHE_HOME/PB_P2P_*，口令字面注入 PB_P2P_CODE），防止宿主敏感环境变量泄漏进子进程；
- 既有 `oagentkit/runtime/progress` 事件总线保留（业务订阅/慢消费者 Dropped 观测），SSE 传输面独立经 oekit/sse Hub 驱动。

**2026-12-20 目录同步周期调度（用户「你来继续弄吧」授权，PR #149 / v0.34.0）**：`p2pc sync-folder` 新增 `--interval`（0=一次性；>0 周期循环直至 SIGINT/SIGTERM）：每周期「ScanFolder+UpdateFromScan（`sync_scan` 带 `cycle`）→ SyncWithPeer 索引+块交换（`done` 带 `cycle`）」；单周期失败（扫描/索引/对端未在线/撤销等）输出可恢复 `sync_error`（稳定 `code`/`hint`，复用 classifyError）并等待下一周期不终止；信号优雅停止输出 `sync_stopped`（`folder_id`/`cycles`，退出码 0）；新增 `runSyncFolderLoop` 调度循环单测；capabilities/usage/AI-USAGE/README/设计稿更新。**仍待**：持久同步计划与多目录编排、文件层冲突副本物化、版本向量接入 P2/P3、watcher、P5 面板、安全评审与随包。

**2026-12-20 持久同步计划/多目录编排 + watcher（用户「你来弄吧 深度来弄」授权，PR #150 / v0.35.0）**：
- `internal/client/sync_plan.go`：`sync/plans.json`（version 1，0600 原子写，损坏/高版本/重复/非法条目 fail-closed）`SyncPlanStore`（List/Add/Remove 唯一前缀/IntervalDuration，folder_id 唯一、root 绝对化、interval>0 缺省 30s）；
- `p2pc sync-plan add|list|remove|run`：add 校验对端 trusted+link_key、根目录创建/符号链接拒绝；run 逐条预检（设备/根/索引/interval/watcher）后并发运行多计划——同对端多目录按 peer mutex 串行（避免共用 rendezvous code 冲突）、不同对端并行；单周期失败输出 `sync_error`（含 folder_id）并继续；信号停止每计划输出 `sync_stopped`（exit 0）；`--json` add/list/remove 单 JSON、run NDJSON；
- `internal/client/watch.go`：`WatchFolder` 基于 `fsnotify`（依赖图中既有模块提升为直接依赖，零新模块）：递归目录监听、新建子目录自动补 watch、300ms 防抖合并通知、忽略 `.sync-part`、符号链接根拒绝；`--watch` 计划变更触发提前同步，interval 周期全扫兜底；
- 测试：plan store CRUD/持久化/权限 0600/fail-closed/interval；WatchFolder 根/子目录触发、`.sync-part` 忽略、幂等 Close；runSyncPlans 多计划独立循环与错误续跑、watch 触发；CLI add/list/remove；capabilities/AI-USAGE/README/设计稿同步。**仍待**：文件层冲突副本物化、版本向量接入 P2/P3 交换流程、P5 网页同步面板、安全评审与 v6 随包。

**2026-12-20 版本向量接入 P2/P3 + 文件层冲突副本/墓碑物化（用户「你来弄吧」授权，PR #151 / v0.36.0）**：
- 同步子协议 **sv=2**：`sync_protocol.go` 改为「交换完整索引快照 → 双方独立 `mergeSyncFolder` 确定性合并 → Config(merged index_id/seq) 提案/确认/收尾」严格半双工交替（含空快照哨兵帧、中途错误 drain 防 net.Pipe 互阻塞、双向合并结果一致性确认）；不再依赖线性 index_id/seq 增量谱系，异 index_id 非空也可合并（合并 id 取排序 sha256 前 8 字节/空侧采纳）；
- `sync_merge.go`：`mergeSyncFolder` 对条目缺省版本按内容生成确定性合成版本，调用 P4 `mergeSyncEntries`（允许无块表元数据条目）完成支配/并发/删除-修改/冲突副本合并，规范化 Seq=1..N；计算每端物化计划：本地 loser 原文件复制为 `<name>.sync-conflict-<loser_prefix>-<count>`，合并墓碑且本地旧条目存在 → 删除本地旧文件；`SyncFolderConflictPlan` 存入结果；
- `RunSyncFileSession` 经 `OnMergePlan` 在应用索引前物化（原子 copy `.sync-part`→rename、拒 symlink/越界、删除普通文件拒目录/软链），随后 P3 块交换补齐 winner 与冲突副本内容；冲突数透传 `SyncFolderTransferStats.Conflicts` 与 CLI `done.conflicts`；
- 测试：并发修改冲突物化双端收敛、不同文件并集+墓碑删除本地文件、legacy 无版本合成版本/对称性；既有一致性/1 万条分片/超限/非法条目负对照适配 sv2；全量 `go test ./...` 绿；vet/gofmt/tidy/lint 0；PR CI 与 main CI 绿；**v0.36.0 已发**。**仍待**：P5 网页同步面板、安全评审与 v6 随包（冲突物化/版本向量已完成）。

**2026-12-20 P5 网页同步面板（用户「继续你来搞吧」授权，PR #152 / v0.37.0）**：p2pc-web 新增「目录同步」页与后端 API：`GET /api/sync`（同步计划/对端信任态/设备列表/索引摘要：条目·墓碑·冲突副本·seq·mtime/运行态/sv2）、`POST /api/sync/plan/add|remove`（计划管理，根目录须已存在普通目录、拒 symlink）、`POST /api/sync/run`（后台单飞立即同步单计划或全部，逐条预检设备信任/根目录/注册中心，复用 `client.SyncFolderCycle` sv2 合并+冲突副本物化）；同步事件经既有 SSE 事件流推送 `sync_scan`/`sync_done`/`sync_error`（Event 增 folder_id/peer_short_id/新增·更新·删除·未变/文件数/冲突数/收发字节）；前端「目录同步」页展示/增删计划、索引摘要、立即同步按钮与实时同步日志；`SyncFolderCycle` 抽为客户端共用周期函数（CLI/网页同语义）。测试：面板 API CRUD/负对照 + p2pc-web→真实 PAKE/中继→B 落盘端到端 + SSE 事件断言 + JS 语法检查；全量测试/vet/lint 绿；PR/main CI 绿；v0.37.0 发布。**仍待**：安全评审与 v6 随包编排。

**2026-12-20 安全评审底稿 + 兼容矩阵 + v6 随包编排 + 评审加固（用户「继续」授权，PR #153 / v0.38.0）**：
- 新增 `docs/SECURITY-REVIEW-2026-12-20.md`：资产/攻击面/§6 检查表逐项证据；内部评审发现 F1–F8；
  新增 `docs/COMPAT-MATRIX.md`（wire v6 / sync sv2 / 注册中心 / 状态文件 / 发布资产与回滚边界）与
  `docs/V6-FLEET-ROLLOUT.md`（soak、列车 `SET="p2pc_ref=…"` 步骤、验收清单、回滚边界；明确外部签核与发车需 owner 拍板）；
- 评审加固：F1 `materializeSyncConflictPlan` 应用前按扫描时大小+块哈希复核本地文件（`verifyLocalFileMatches`），
  扫描后改动则 fail-closed 拒绝冲突复制/墓碑删除（`TestMaterializeSyncConflictPlanRefusesChangedLocalFiles`）；
  F2 `mergeSyncFolder` 合并后条目数上限（`TestMergeSyncFolderRejectsTooManyEntries`）；
  F3 `SyncWithPeer` 成功/失败写哈希链审计 `sync_completed`/`sync_failed`（e2e 断言 + 审计链校验）；
- 残留风险登记：F4 rendezvous code 未含 folder_id（跨进程并发需后续协议版本或锁）、F5 审计跨进程锁、F6 SSE 回放字节上限、
  F7 外部独立安全评审未签核、F8 撤销状态仅本机生效；README/SECURITY/WIRE-V6/AI-USAGE 同步更新。
- 全量测试 + `-race`/vet/lint 绿；PR/main CI 绿；**v0.38.0 已发**。

**2026-12-20 评审残留加固 F4/F5/F6（用户「继续你来弄吧」授权，PR #154 / v0.39.0）**：
- 新增 `internal/client/lockfile.go` 本地跨进程文件锁（O_CREATE|O_EXCL + 持有者心跳刷新 mtime + 陈旧锁原子 rename 回收；不引入新依赖）；
- **F4**：`SyncWithPeer` 以 `SyncPeerLockPath(devPath,peer)`（`sync/locks/<peer>.lock`）互斥同设备同对端同步会话，防 CLI/p2pc-web 跨进程并发共用 rendezvous code 碰撞；不同对端互不影响；
- **F5**：`AppendAudit` 用 `audit.log.lock` 串行「尾哈希读取→算新哈希→O_APPEND 写入」，防多进程并发分叉哈希链；
- **F6**：p2pc-web SSE 回放窗口在 256 帧基础上加 `sseReplayMaxBytes=1MiB` 总字节上限（至少保留最新帧）；
- 测试：`TestLocalFileLockExclusiveReleaseAndStale`、`TestSyncWithPeerHonorsPeerLock`、`TestSSEReplayWindowBoundedByBytes`；SECURITY-REVIEW 更新 F4/F5/F6 状态；全量测试/vet/lint/CI 绿；**v0.39.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-20 同步无变化快速路径（用户「你来弄吧 深度去弄」授权，PR #155 / v0.40.0）**：
- `FolderIndex.Digest()`：folder_id/index_id/seq + 排序 entries（含 blocks/version）SHA-256 确定性摘要；
- `SyncHello` 可选 `folder_digests`（sv2 内向后兼容增量，旧端忽略/不发送则自动回退完整合并交换）；双方同 folder 摘要相同 → 跳过该 folder 的完整索引快照/合并交换（Mode=noop、0 索引帧），周期同步在无变化时不再重传全量索引；
- P3 块修复仍独立执行：摘要相同也照常走块拉取/服务，坏块/缺失文件/.sync-part 续传修复不受影响（sync_blocks 测试全绿验证）；
- 测试 `TestSyncDigestFastPathSkipsIndexExchange`（收敛后 noop/0 帧；一端版本变化摘要失配恢复 merge 并传播；合并后摘要再收敛）；全量测试/vet/lint/CI 绿；**v0.40.0 已发**。

**2026-12-21 五向自改进轮次（用户「持续改进 5-10 轮 每次走不同方向」授权，PR #156 / v0.41.0）**：
- 轮 1 **自检深化**：`p2pc doctor` 追加本地只读 `devices`（设备表损坏/高版本 fail、可信/已撤销计数）、`audit`（`audit.log` 哈希链校验，篡改/断链 fail）、`sync`（`plans.json`/索引损坏 fail、条目/冲突副本计数）；未初始化状态 OK 不误报；
- 轮 2 **p2pc-web 后台同步守护**：`Config.SyncDaemon`（`sync_daemon`）持久化 + 页面开关 + `POST /api/sync/daemon`；进程内按 `plans.json` 每计划独立周期（同对端串行、`watch` 提前触发），`GET /api/sync` 返回 `daemon_enabled/daemon_running`，计划增删热重载，关闭/信号优雅停止并推 `sync_stopped`；端到端测试覆盖启停与落盘；
- 轮 3 **同步模糊/性质测试**：新增 `fuzz_test.go` 五组 fuzz（条目名校验、SyncConfig 解析、merge 对称性/冲突计数/本地副本守衡、审计链任意输入校验、FolderIndex 摘要稳定）；
- 轮 4 **同步块 zstd 压缩**：`SyncHello.block_compress` 协商（旧端自动原始帧回退）；`SyncBlockResponse.Compressed/WireSize`、专用 16MiB 上限 zstd 解码器；`SyncFolderTransferStats` 增 `WireBytesReceived/WireBytesServed` 并透出 CLI `done` 与 p2pc-web `sync_done`；
- 轮 5 **`.p2pignore` 本地排除**：ScanFolder gitignore-lite 规则（basename 任意深度 / 根相对路径 / 目录剪枝 / `#` 注释；`.p2pignore` 自身不同步；符号链接/超大/非法 glob fail-closed），被新忽略的既有文件下次扫描转墓碑；
- 全量测试/vet/lint/CI 绿；README/AI-USAGE/TROUBLESHOOTING/COMPAT-MATRIX 同步更新；**v0.41.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-21 续自改进轮次 6–8（用户「继续 你来弄吧」授权，PR #157 / v0.42.0）**：
- 轮 6 **watcher 可靠性**：`Create|Rename` 后目标为目录（新建/从外部移入）均补递归 watch；监听错误（如 inotify 溢出）在无待触发防抖定时器时安排一次尽快全扫（防错误风暴饿死；周期全扫兜底）；新增移入目录递归触发测试；
- 轮 7 **同步状态可观测**：新增 `client.SummarizeSyncFolderIndex` 只读摘要（索引缺失返回零值不生成随机 index_id，损坏在 Error 返回原因；p2pc-web 与 CLI 共用）；`sync-plan list --json/human` 增 peer_name/peer_state 与索引摘要（条目/墓碑/冲突/seq/更新时间），列表逐行展示；p2pc-web 同步面板展示守护运行态与索引更新时间、`sync_done` 日志展示块压缩节省；CLI 人读完成行显示冲突副本与压缩节省字节；
- 轮 8 **扫描并发与缓冲复用**：`ScanFolder` 文件块哈希按 Workers 并发（默认 min(NumCPU,4)、上限 32、负值拒绝；输出排序确定性一致）；`ComputeSyncBlocks`/`inspectMissingBlocks` 复用单缓冲减少分配；新增并发确定性测试；
- 全量测试/vet/lint/CI 绿；README/AI-USAGE/COMPAT-MATRIX/WIRE-V6 更新；**v0.42.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-24 学习 Aellus 落地（用户「你来搞吧 全都弄」授权，PR #160 / v0.44.0）**：
- 对比 `YGQ8988/Aellus`（LAN HTTP 收件箱）吸收安全/体验/分发经验，不照搬无登录开放读写与 cgo 托盘：
- 安全/跨平台：`internal/client/winname.go` + `sanitizeRelForGOOS` 按目标平台校验，Windows 拒绝 ADS 冒号/`<>"|?*`/结尾点空格/保留设备名（含带扩展名、CONIN$/CONOUT$）；`sanitizeNameForGOOS` 同步处理保留名；POSIX 口径不变；
- p2pc-web 安全头/文件输出：`security.go` 全局 CSP（default-src 'self'、frame-ancestors 'none'、object-src 'none' 等）+ nosniff/Referrer-Policy/X-Frame-Options；`fileout.go` 强制附件 octet-stream，`?inline=1` 仅白名单媒体（HTML/SVG/XML/JS 永不内联，Range 支持）；`thumb.go` 标准库 box 缩略图（只缩小、像素预算+文件大小收紧、并发 2 路、超时回退原图）；分享列表缩略图/灯箱预览（图片/视频/音频/PDF）与移动端拍照/录像入口；
- 上传暂存/可靠性：`uploadtmp.go` 暂存迁至 `outDir/.p2pcweb-tmp`（0700、拒符号链接、启动清理 24h 陈旧项），同名多文件自动 `_N` 序号，单次上传文件数上限 1000；
- 分发/体检：`packaging/` 增 systemd unit、OpenWrt procd init/config 与服务部署说明（正式 fNOS/OpenWrt/FnDepot 包仍归 hub 列车）；`TestEmbeddedWebAssetsMatchSource` 校准内嵌资源与源树一致；
- 全量测试/vet/lint/CI 绿；README/COMPAT-MATRIX/TROUBLESHOOTING 更新；**v0.44.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-24 收件链接（用户「继续弄吧」授权，PR #161 / v0.45.0）**：
- 学 Aellus「手机浏览器上传到主机」核心场景的安全版：`cmd/p2pcweb/inbox.go` 一次性收件链接（`/u/<id>?t=…`，15 分钟、成功即消费、失败归还、上限 4 在席、常量时间 token 校验）；`/api/inbox` 生成/列表/取消（登录门禁）；独立上传页 `web/inbox.html`（移动优先、多选/拖拽/拍照录像、进度与错误提示，CSP 继承全局安全头）；
- 投递上传只写不读：先落 `outDir/.p2pcweb-tmp` 暂存校验（单文件 `maxUpload`、非空、文件数上限 1000、body 上限），再 `sanitizeName` + 同名 `_N` 去重移入 `outDir`；POST 要求 `X-P2PC-Inbox` 自定义头且拒绝 `Sec-Fetch-Site: cross-site`；成功广播 SSE `inbox_saved`（主机页面 toast + 刷新链接列表）；不开放主机浏览/删除；
- 主界面「浏览器直下」页增收件链接生成/列表/复制/二维码/取消接线；测试覆盖链接生命周期/越界名/同名去重/一次性/失败归还/超限/UI 接线；
- 全量测试/vet/lint/CI 绿；README/COMPAT-MATRIX/TROUBLESHOOTING 更新；**v0.45.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-24 上传资源保护（用户「继续你来弄吧」授权，PR #162 / v0.46.0）**：
- `diskfree.go`（Unix Statfs / Windows 桩）：`stageUpload`、`handleShare`、`handleInboxUpload` 在写盘前按 `Content-Length` 检查接收目录所在卷剩余空间（预留 64MiB；不足 507 且收件链接不消耗；未知长度/Windows 不阻断）；
- 分享取消立即清理：`shareTable.dropWithCleanup` 锁外执行 cleanup，`POST /api/share/cancel` 不再等 TTL+1min 时间轮才删暂存目录；
- Windows 路径段校验补 255 字符上限；
- 测试 `diskfree_test.go` 覆盖阈值/低空间 507/取消即清/收件失败归还；全量测试/vet/lint/CI 绿；README/COMPAT-MATRIX/TROUBLESHOOTING 更新；**v0.46.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-25 依赖全量升级 + 吃进 httpjson 红利（用户「升级全部依赖 吃进改进红利」授权，PR #163 / v0.47.0）**：
- `GOWORK=off go get -u ./...` + `go mod tidy`：全部可更新依赖升级至最新可解析版本——`oekit/pkg v0.88.0→v0.89.1`（v0.89.0 新 envx.Float/httpjson.ReadBounded+DecodeJSON/sse.WithMaxLineBytes/pii.SurfaceAudit，v0.89.1 procx 内部收编）、`oekit/network v0.19.0→v0.19.1`（sshx Close 错误归并）、`pandatix/go-abnf v0.5.5→v0.6.0`、`prometheus/common v0.74.0→v0.75.0`；零新增第三方模块、Go 1.27.5 不变；
- 吃进改进红利：`cmd/p2pcweb/boxclient.go` 投递到柜与 `internal/client/client.go` `/health` 探测改用 `httpjson.DecodeJSON` 有界读体（1MiB、超限 `ErrBodyTooLarge` 不半截解码、自动排空剩余 body 复用连接）；
- 测试：`TestDeliverToBoxBoundedResponse`、`TestFetchHealthRejectsOversizedBody`；全量测试/vet/lint/CI 绿；README/COMPAT-MATRIX 更新；**v0.47.0 已发**。**仍待流程项**：外部安全评审签核、soak 到期后经列车抬 NAS `P2PC_REF`。

**2026-12-25 节点身份与同步状态生命周期对齐（用户「拉最新代码 你来修复所有 issue」授权，修 #167 / v0.48.0）**：
- soak 实锤的静默失联产品侧修复：显式 `--devices`/`PB_P2P_DEVICES_FILE` 而 `--key` 未给时，node.key 缺省随设备表同目录（`client.ResolveNodeKeyPath`，`client.New`/`NewDaemon`/doctor/invite 四入口同式；显式 `--key` 仍最高优先；两者都未给 = cache 缺省不变，直传无感）——容器只持久化 devices 目录即身份持久；
- `p2pc doctor` 新增 `identity` 只读检查：已有可信设备/同步计划而生效 key 在易失 cache 位 → warn 并给修法（不阻断）；
- 同步「解析 miss/公告等待超时」错误文案点名「对端身份已轮换、须重新配对」（`identityRotationHint`），替代只指「核对口令」的泛化指引；
- p2pc-web 启动即按同规则解析生效身份：presence/「我的设备」展示/同步 in-process client/传输子进程共用同一 node_id；
- 测试 `identity_lifecycle_test.go`（联动解析/New 与守护落盘/doctor/超时包装/端到端轮换 miss 文案）；全量测试/vet/lint/CI 绿；README/TROUBLESHOOTING/COMPAT-MATRIX/AI-USAGE/SECURITY-REVIEW §10/V6-FLEET-ROLLOUT 更新；**v0.48.0 已发**。**仍待流程项**：外部安全评审签核、soak 换血 v0.48.0 后经列车抬 NAS `P2PC_REF`。

联邦（名录/信箱/口令联邦路由）**不在冻结范围内**，继续随 PigeonBox 产品迭代。

## 三阶段拆分路线

**Phase 1（本档，零破坏，已完成 2026-10-16）**
独立品牌 PigeonBeam + README 重构定位 + 本档。二进制名（p2pc / p2pc-web / p2pd）、wire 协议、Releases 出口、随包钉版全部不变——主产品一行代码未动。

**Phase 2（① 已废止，见下；② 随下一列车实施，禁止绕列车手改钉版）**

① ~~wire N-1 兼容窗口~~ —— **已于 v5 废止（2026-11-30，拍板「轻装上阵」）**。

- **曾经是什么**：v0.7.1 起版本帧从「等值匹配」升级为区间协商 `{proto, floor}`，
  `agreed=min(双方 proto)` 且不低于双方 floor，高版本端降级到 agreed 对话；
  并立下「wire 破坏性变更（v5 起）必须带 N-1 双格式实现，否则不得升 proto」的硬约束。
- **现在**：v5 **删除全部版本兼容逻辑**——`floor` 字段、区间协商、降级路径、
  双格式承诺一并退役；协商回归严格等值，异版对端在协商层被可读拒绝并指向下载页。
- **为什么敢删**：v5 的 manifest 流改分片发送（解除单帧 1MB 与文件数的耦合），
  线上形态与 v4 真的不同 ⇒ 不带双格式就**必须**拒 v4 对端，两者是同一件事的两面。
  「双格式否则不得升 proto」这条约束随之失去前提。
- **用户可见后果（写进 Release 说明）**：存量 fleet（NAS/desktop 钉版 v4）与 v5 端
  **不再互操作**，直传双端须同升到 ≥v5；单端升级会对另一端给出
  「传输协议版本不兼容…请升级较旧的一端」的可读报错（不是 AEAD 密码学报错）。
- **废止动作的机械证据**：`protocol.go` 的 `checkVersion` 严格等值 +
  `TestNoVersionCompatSneaksBack`（负对照：把区间协商加回来必红）+
  `internal/interop` 同版必通/异版必拒两格。

② 打包钉版与列车脱钩（**已实施**，2026-12-05 核对）。钉版点位与实际状态：

| 点位 | 原目标 | 实际状态（2026-12-05 核对） |
|---|---|---|
| server `.p2pc-version` / Dockerfile `ARG P2PC_VERSION` | 冻结在 v0.7.0；仅 p2p 出安全/相关 bug 修复时手动 bump | **点位已退休**（3.0.0 起 server 镜像不再随包 p2pc） |
| fnos `DEPS.env P2PC_REF`（+sha256 校验） | 同上 | 已脱钩：**冻结在 v0.10.0**（自列车 6.10.0 起）；仅显式 `--set p2pc_ref=` 手动 bump |
| qnap `P2PC_REF` | 同上 | 同上 |
| openwrt `P2PC_REF` | 同上 | 同上 |
| desktop sidecar（CI 按 triple 拉 + bundle.externalBin） | 同上 | **点位已退休**（3.0.0 起 desktop 不再随包 p2pc sidecar） |

实施要点：列车编排器（hub `release/train.yaml` + trainctl）把上述点位从自动 bump 矩阵移出，保留手动 bump 通道；sha256 校验、缺省优雅降级机制一律不动；`make train-verify` 对钉版一致性的断言保留（防幽灵版本的守卫仍需钉版点自洽）。收益：直传维护模式下 p2p 不再绑架列车节奏；过渡期互操作由 ① 保障。

**Phase 3（已随 3.0.0 实施；细案见 hub `docs/specs/2026-10-16-two-app-split-design.md`，D1-D4 均已裁决）**
两应用终态分拆（原 2.0.0 窗口已随 v2.0.1 发运，破坏性拆除顺延至下一主版本）：Box 侧整体拆除直传编排层——p2px supervisor / admin 8 直传端点 / MCP 4 工具 / CLI 5 子命令 / P2pTransfer 直传控制台 / SystemConfig `direct` 段 / 随包钉版 / desktop sidecar；联邦面与 p2pd 原样留守。**桥方向翻转**：不再是 Box 内嵌编排 p2pc，而是 Beam 作 Box 的 API 客户端——p2pcweb「投递到柜」（收件经 Box 公开 API 建分享拿取件码），Box 零 Beam 代码。Wave A 非破坏项（投递到柜 / NAS 内嵌 Beam 客户端 / desktop sidecar 冻结 / docs）随 2.0.x 列车先行。

**实施状态（2026-12-05 核对）**：3.0.0 起 admin 直传端点 / MCP 直传工具 / `pb` 直传子命令 / `P2pTransfer` 控制台 / `p2p.direct` 段均已退役（NAS 三仓仍随带内嵌 Beam，入口 `/beam`；「投递到柜」随 v0.8.0 发货）。D1=NAS 继续随带（内嵌形态）、D2=desktop sidecar 摘除、D3=删而非「探测存活才暴露」、D4=repo 不改名（Wave C 缓）。

## 品牌约定

- 品牌名 **PigeonBeam**，中文 **信鸽直传**（2026-10-16 选定）。`PigeonDrop` 已否决——pigeon drop 是知名诈骗手法名称（警方公告通用术语），检索污染严重。
- **二进制名与协议名不改**：`p2pc` / `p2pc-web` / `p2pd` 维持原名；协议名 `wire` 不变（线上版本自 7.0.0 起为 v5、p2p v0.24.0 起为 v6），打包钉版（`P2PC_REF` / `.p2pc-version` / triple 资产名）与既有文档不破坏。
- UI 呈现：p2pc-web 标题「PigeonBeam 信鸽直传」，副署 PigeonBox 生态；仓库名 `pigeonbox/p2p` 暂不改（Phase 3 后再评估）。

## 直传维护模式的本次豁免范围（p2p#51）

> 2026-11-18 拍板：把 p2p#51 的「可观测面最小豁免」（2026-11-15，commit 647e7f9 / PR #57）补成完整形态。
> 豁免**仅限**两件事：① 直连成功率遥测的**分桶统计**；② 中继回退的**可配置/可观测**。
> 本节是本次豁免的范围声明（既有拍板段落不改）。

**豁免一 = 直连成功率按网络环境分桶**

- 分桶维度 `net` ∈ {`public`, `nat`, `unknown`}：判定依据是**本机网卡上有没有公网地址**（`public` = 裸机/云主机；`nat` = 私网或 CGNAT，即处于 NAT 之后；`unknown` = 判定不了）。
- **不按 NAT 行为类型（对称/端口受限/锥形）分桶**：那需要 RFC 5780 行为探测（同一 socket 换源端口再探、看映射端口是否变化），本仓没有这类探测 ⇒ 臆造「对称 NAT」标签只会得到错误结论。宁可少一维，不造假维度。
- 脱敏与基数封顶：桶标签**只记枚举**（不含任何 IP/前缀/设备指纹/用户标识）；集合外取值一律折进 `unknown`，指标层再兜底折进 `other` ⇒ 灌入任意多不同维度都不增序列。

**豁免二 = 中继回退可配置 + 可观测**

- 可配置（触发条件与延迟，环境变量注入，**不新增 CLI 旗标**）：`PB_P2P_DIRECT_FAST_PUNCH_BUDGET`（快打洞预算 = 回退触发延迟，缺省 1.5s）、`PB_P2P_DIRECT_PUNCH_BUDGET`（长打洞兜底预算，缺省 4s）、`PB_P2P_DIRECT_RELAY_PROBE_TIMEOUT`（中继可达性探测窗口，缺省 2s）、`PB_P2P_DIRECT_RELAY_FALLBACK_ENABLED`（是否允许回退中继，缺省 true）。
- 可观测（此前回退是黑盒）：是否回退、回退原因分类（`punch_failed` / `direct_failed`）、回退触发耗时（直连尝试开始→回退决策）、直连升级耗时与结果（`upgraded` / `upgrade_timeout` / `upgrade_failed`，中继就绪→升级就绪/超时）。
- 指标：`p2p_session_established_by_net_total{path,net}`、`p2p_session_failed_by_net_total{reason,net}`、`p2p_relay_fallback_by_net_total{reason,net}`、`p2p_relay_fallback_duration_seconds{reason,net}`、`p2p_direct_upgrade_total{result,net}`、`p2p_direct_upgrade_duration_seconds{result,net}`（既有三个 `p2p_session_*`/`p2p_relay_fallback_total` 指标不动，避免打断既有看板）。

**本次豁免**不包含（明文边界）

- **不做 DHT**（p2p#51 原方向③，与本文件定位一致，仍然冻结）。
- **不改 wire 协议字节布局**：`internal/wire/**` 是破坏性冻结区，本次零改动。
- **不改 `p2pc` CLI 行为**：不加旗标、不改子命令；策略一律走环境变量注入。
- **不新增第三方依赖**：直传策略只用标准库读 env，落在**无 viper 的 `internal/directpolicy`**（viper 只留在 p2pd 侧的 `internal/config`）⇒ viper 不再被链进 p2pc 二进制（相对 main 净增 **272B**，而非策略留在 `internal/config` 时的 +899KB）。
- **不新增直传产品能力**：本次只加观测面与策略旋钮，不加用户可见功能。

**默认行为不变（硬要求，已由单测钉住）**

- 四项策略缺省值**逐字等于** 2026-11-15 前的硬编码值（1.5s / 4s / 2s / 允许回退）⇒ 不配置时回退决策链与今天完全一致。
- **取值口径逐字不变**：与原 viper 实现做**逐项对账**（21 组矩阵：取值 + 告警文案与出现顺序全等）⇒ 换实现不改行为（时长解析复刻 `cast.ToDuration` 字符串分支：串内不含 `ns/u/µ/m/h` 时按纳秒解析，故 `"5"` 仍是 5ns）。
- 遥测契约 v2：签名负载 `node_id|kind|path|reason|net|dur_ms|ts`；旧 v1 负载验签回落已随 #145 删除（服务端只接受 v2）。
