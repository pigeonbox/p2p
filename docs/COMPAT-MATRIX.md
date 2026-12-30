# PigeonBeam 兼容矩阵（v6 / sync sv2，2026-12-24）

> 严格等值哲学：wire 协议与同步子协议均**不做 N-1 降级/兼容窗口**；异版在协商层给出可读拒绝。
> 本矩阵随 v0.47.0 发布更新。

## 1. 协议/接口维度

| 维度 | 当前版本（v0.47.0） | 同版行为 | 异版/旧版行为 |
|---|---|---|---|
| wire 传输协议 | **v6**（严格等值） | 文件/目录直传、文本/剪贴板（`MsgText` 12 / `MsgTextAck` 13）、同步控制/块帧（20–29） | v5/v4/v3 对端在版本协商层可读拒绝：`传输协议版本不兼容: 本端 v6,对端 v5——请升级较旧的一端`；更高版本同样拒绝（不降级、不冒充） |
| 同步子协议 | **sv2**（独立 `sv` 字段） | `SyncHello` sv=2；完整快照交换 + 版本向量合并 + 冲突副本/墓碑物化 + 双向合并结果确认 | sv1 对端：`同步子协议 sv=1 不支持（本端 sv=2）`（`sv_unsupported`）；sv2 不保证与 sv1 互通 |
| 同步无变化快速路径 | sv2 可选 `Hello.folder_digests`（v0.40+） | 双方摘要一致 → 跳过索引快照/合并（noop，0 索引帧）；P3 块修复照常执行 | v0.24–v0.39 端不发送/忽略该字段 → 自动回退完整合并交换（sv2 内兼容增量，不破坏旧端） |
| 同步块并行段流 | sv2 可选 `Hello.block_streams`（v0.49+） | 协商 = min(双方宣告，0=未宣告/禁用 ⇒ 1)；仅直连 QUIC 生效（`sync-seg-<i>` 独立派生密钥），中继/旧端/`--no-sync-streams` 自动单流顺序；帧格式/相位哨兵（ctrl PullDone）不变 | v0.24–v0.48 端不发送/忽略该字段 → 自动单流顺序回退（sv2 内兼容增量，不破坏旧端） |
| 同步块压缩 | sv2 可选 `Hello.block_compress`（v0.41+） | 双方均声明且压缩收益为正 → `MsgSyncResponse` 带 `compressed`/`wire_size`、负载为 zstd(原始块)；`size`/`sha256` 仍描述原始块；拉取端 16MiB 解压上限 + 长度/sha256 复验 | v0.24–v0.40 端不发送/忽略该字段 → 自动原始帧回退（sv2 内兼容增量，不破坏旧端）；未协商收到压缩帧可读拒绝 |
| 同步消息类型 | wire v6 20–29 | `MsgSyncHello/Config/Index/IndexUpdate/NeedFull/Error`（20–25）+ `MsgSyncRequest/Response/Block/PullDone`（26–29） | 仅 v6 内有效；`MsgSyncIndexUpdate` 在 sv2 不再发送（类型保留解码） |
| 注册中心 HTTP API | 当前版（v0.30+ 最新） | 节点注册**恒为扩展负载签名**（`node_id..ts|discoverable|public_url|box_pub`）；`/health` 必发 `relay_pool`；telemetry v2（`net`+`dur_ms`） | 旧八字段注册签名 → 401；`/health` 缺 `relay_pool` → 客户端明确报错（不再回退 `host:12347`）；telemetry v1 验签已删；`directory`/`mailbox` 的 `--json` 兼容旗标已删 |
| 设备表/审计 | P1 当前版 + 哈希链（v0.33+） | `devices.json` v1；`audit.log` JSONL + `prev_hash`/`hash` sha256 链（UTC 微秒）；`devices audit --verify`；node.key 缺省联动（v0.48+）：显式 `--devices`/`PB_P2P_DEVICES_FILE` 而 `--key` 未给时 key 缺省随设备表同目录（身份随状态走；显式 `--key` 仍最高优先；两者都未给 = cache 缺省不变） | 无哈希旧前缀行可读且计入 `legacy`；链开始后的篡改/删行/未入链/损坏行判破损（退出 1）；`devices.json` 高版本/损坏 fail-closed；v0.47− 及更早二元组「`--devices` 持久 + key 在 cache」在容器重启后身份轮换（#167 根因），升级后该形态自动同址化——已轮换过的两端仍需重新配对一次 |
| 同步索引/计划文件 | v1（v0.36+ 写版本向量/块表） | `sync/<folder_id>.json` v1（条目 `name/size/mtime_ms/deleted/seq/blocks/version`）；`sync/plans.json` v1；根目录 `.p2pignore` 为本地扫描排除规则（不入索引不同步，v0.41+） | 高版本/损坏/重复/非法条目 fail-closed；缺 `version` 条目在 sv2 合并时按内容指纹生成确定性合成版本；sv2 合并后 `Seq` 规范化为 1..N |
| p2pc-web HTTP/SSE API | 当前版 | `/api/devices`、`/api/sync*`（v0.37+；v0.41+ 增 `/api/sync/daemon` 后台守护开关与 `sync_stopped` SSE）、SSE `id:`/Last-Event-ID 游标回放（v0.33+）；`sync_done` 增 `wire_bytes_*`（v0.41+）；全局 CSP/安全头、直下普通文件强制 `application/octet-stream`+attachment、`?inline=1` 白名单媒体与 `?thumb=1` 缩略图（v0.44+）；`/api/inbox`（登录）与公开一次性收件上传 `/u/{id}?t=`（只写不读；POST 需 `X-P2PC-Inbox`）（v0.45+）；SSE 增 `inbox_saved`（v0.45+）；上传/分享/收件写前磁盘空间检查（不足 507，v0.46+）；`exit` 事件仅 `paths[]` | v0.32 起 `exit.path` 已删（旧前端只看 `path` 需同升）；`X-P2PCWEB` 头与 HttpOnly Cookie 双形态均受支持；query `?t=` 长期令牌已拒 |
| 文件名校验（Windows 目标） | 当前版（v0.44+） | 接收/发送/同步在 Windows 目标拒绝 `:`（NTFS ADS）、`<>"|?*`、结尾点/空格、保留设备名（`CON/PRN/AUX/NUL/COM1-9/LPT1-9/CONIN$/CONOUT$`，含带扩展名形式） | POSIX 目标保持原口径（仅拒绝越界/盘符/反斜杠/控制字符等）；旧版本接收端无此限制 |
| 命令行 `p2pc` | 当前版 | `capabilities --json` schema `p2pc.capabilities/v1` / `version --json`；`send/recv/sync/sync-folder/sync-plan/devices/doctor/directory/mailbox`；doctor 本地 `identity/devices/audit/sync` 检查（identity 为 v0.48+：持久同步状态 + cache 密钥位 → warn）；`sync-plan list --json` 增 `peer_name/peer_state/index`（v0.42+） | 新增字段/事件为向前兼容增量；删除的旧旗标/别名（`PB_P2P_RELAY_MBPS`、`directory/mailbox --json`）不再接受 |
| 依赖矩阵 | `oekit/pkg v0.89.1`、`oekit/concurrency v0.55.0`、`oekit/core v0.25.0`、`oekit/network v0.19.1`、`oagentkit/runtime v0.15.0`、`fsnotify v1.10.1`（direct）、`pandatix/go-abnf v0.6.0`、`prometheus/common v0.75.0` | 仅升级/既有依赖，零新增第三方模块；`httpjson.DecodeJSON` 有界读体（投递到柜/`/health` 1MiB） | Go `1.27.x` / toolchain `go1.27.5`；无业务链兄弟模块依赖（CI Dep guard） |

## 2. 端点互通格点（传输/同步）

| 组合 | 文件直传 | 文本/剪贴板 | 同步（索引+块） | 说明 |
|---|---|---|---|---|
| v6（≥v0.24）↔ v6（同一构建线） | ✅ | ✅ | sv2 需双方 ≥v0.36 | 双端同版/同线；v0.24–v0.35 可文件/文本互通但同步协议为 sv1 |
| v6 sv1（v0.24–v0.35）↔ v6 sv2（v0.36+） | ✅ | ✅ | ❌ `sv_unsupported` 可读拒绝 | 同步子协议独立 `sv` 字段；需两端同升 ≥v0.36 才可同步 |
| v6 sv2 ↔ v6 sv2 | ✅ | ✅ | ✅ 版本向量合并 + 冲突副本/墓碑物化 | 异 index_id 非空可合并；同版本不同内容显式失败 |
| v5 ↔ v6 | ❌ 协商层可读拒绝 | ❌ | ❌ | v5 端见 `传输协议版本不兼容`；v6 端同理拒绝 v5 |
| v4/v3 ↔ v6 | ❌ 协商层可读拒绝 | ❌ | ❌ | 同上；双端须同升 ≥v0.24（同步 ≥v0.36） |
| 同版 v6 + 旧注册中心（缺 `relay_pool` / 旧 8 字段签名） | ❌ 明确报错 | ❌ | ❌ | 自带注册中心（p2pd）与 p2pc/p2pc-web 须同车升级；不再回退旧发现面 |

## 3. 发布/随包资产矩阵

| 分发面 | 形态 | 当前钉版/版本 | 兼容要求 |
|---|---|---|---|
| GitHub Release `p2pc` / `p2pc-web` | 六平台静态二进制 + `p2pc-checksums.txt`（共 13 资产）+ ghcr 镜像 | 最新 **v0.47.0** | 独立下载双方须同线（wire v6；同步 sv2 需 ≥v0.36） |
| NAS 三端（fnos / qnap / openwrt） | 打包期按 `DEPS.env P2PC_REF` 拉取 p2pc 二进制（+sha256），服务脚本注入 `PB_P2PC_PATH` | 列车 `terminal.p2pc_ref` 仍 **v0.11.0（wire v4）**；`lib.p2p` v0.13.0（历史列车 7.5.0） | 随包抬版必须走 `make train ... SET="p2pc_ref=vX.Y.Z"`，**禁绕列车手改**；切换前须复核 soak/外部签核/列车六闸（见 `docs/V6-FLEET-ROLLOUT.md`） |
| desktop | 纯客户端（sidecar 已退役）；独立下载/更新通道 | 与 p2pc 同线要求 | 直传对端须同 wire 版；更新通道验收按 `latest.json`+签名 |
| PigeonBox hub / server | 业务镜像不含 p2pc（Wave B' 后） | 不随带 p2pc | `P2PC_REF` 只作用于 NAS 三端 |

## 4. 升级与回滚边界

- **wire v6 出后不可回退 v5 与已升端互通**；回滚只能双端同退或发新版本。
- **sv2 出后不可与 sv1 端同步**；通过 `sv_unsupported` 可读拒绝，不静默降级。
- 注册中心/客户端旧签名与旧发现面在 v0.30/v0.32 起已删除兼容；p2pd 与 p2pc/p2pc-web 必须同车。
- NAS 随包钉版回滚同样只能发新列车（tag/版本线不可回退）；切换前 soak 与外部评审是唯一闸门。
- 本地状态文件（devices v1 / index v1 / plans v1 / audit JSONL）sv2 向前写版本向量/哈希链，升级后降级到旧二进制可能无法读取高特征或校验（审计链旧端可读但无校验）；需两端同步降级并备份数据。
