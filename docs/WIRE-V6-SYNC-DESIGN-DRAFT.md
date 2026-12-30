# Layer B P2 预研：wire v6 同步消息与文本/剪贴板消息设计草案（2026-12-17）

> **状态：实现中（2026-12-19）**——wire v6 协商（`protoVersion=6`）、§3 文本/剪贴板
> 消息（`MsgText` 12 / `MsgTextAck` 13，含 `p2pc send --text` / `recv` 接受门）、
> §4 同步子协议 v0 索引交换引擎（`MsgSync*` 20–25）、§5 P3 块交换引擎（`MsgSyncRequest`
> 26 / `MsgSyncResponse` 27 / `MsgSyncBlock` 28 / `MsgSyncPullDone` 29）与 P4-A 扫描/版本
> 向量/冲突解决引擎（周期全扫、版本向量支配/并发冲突副本、删除-修改规则）已落地；
> CLI/daemon/网页同步面板、实际文件冲突物化与 watcher、P5 产品化、块级多流优化待后续
> 阶段。以下保留为设计真相源；已实现部分详见 §10。
>
> 原状态：预研草案（非最终协议；不写实现代码、不改 wire）。对应已批：
> - D1：Layer B（P1–P5）全量立项；**P1 硬前置 hub#517 收口 + 安全评审**；
> - D2：选项 1——**wire v6 加同步消息**（P2 启动时走破坏性变更流程，冻结区届时以 v6 解冻）；
> - R3（2026-12-16）：**文本/剪贴板小消息并入 wire v6 设计清单**。
>
> 启动门槛不变：**P2 在 P1（#93）完成之后启动**；本稿只收敛消息集、边界、安全与待拍板项，
> 供 P2 kickoff 定稿；**不得据本稿直接写协议/实现代码**（`internal/wire/**` 当前仍冻结）。

## 1. 已定前提（不再重开）

- **v5 严格等值哲学延续到 v6**：v6 端只讲 `proto=v6`，与 v5 对端在协商层给可读拒绝并指向上游下载页；
  不带区间协商 / N-1 双格式 / 降级（`protocol.go:checkVersion` 规则原样沿用，仅 `protoVersion` 5→6）。
- **帧格式与密码学不变**：`u32(len) || nonce(12) || ciphertext`；`plaintext = type(1) || JSON body`；
  ChaCha20-Poly1305；方向标签/epoch/seq 的 nonce 空间分离原样；单帧明文上限 1MB（`wire.MaxMessageSize`）。
- **不引入 protobuf/LZ4**（D 决策）：沿用 JSON body + zstd（仅对高重复大块，压缩由上层显式标注）。
- **同步只在 P1 可信设备表内设备间**（长期信任 + 撤销检查）；v5 临时口令会话的直传路径不变，
  不默认解锁同步面。**新增依赖需单独拍板**（sqlite、文件系统 watcher 均不在本稿默认范围）。
- **不复用/不破坏 v5 文件传输语义**：现有 type 1–11 与 manifest/chunk 流程语义不动；新消息使用新 type，
  文本/同步与文件传输各自独立状态机。

## 2. 消息集草案（v6）

现有 `internal/wire/wire.go` 常量 1–11 保留；v6 新增（编号仅为草案，kickoff 定稿后写入 `wire.go`）：

| type | 名称 | 方向 | 载荷 | 用途 / 阶段 |
|---|---|---|---|---|
| 12 | `MsgText` | 任一方→对端 | JSON `{id,kind,name?,text}` | R3 文本/剪贴板（P2 起） |
| 13 | `MsgTextAck` | 对端→发起方 | JSON `{id,ok,message?}` | 文本单条回执（含拒绝原因） |
| 20 | `MsgSyncHello` | 双向 | JSON `{sv,node_id,folders[],client?}` | 同步握手 + 能力（P2） |
| 21 | `MsgSyncConfig` | 双向 | JSON `{folder_id,label?,index_id,max_seq,files?}` | 文件夹/索引身份声明（P2） |
| 22 | `MsgSyncIndex` | 双向 | JSON `{folder_id,index_id,seq_to,entries[],more}` | 全量索引快照（分片，P2） |
| 23 | `MsgSyncIndexUpdate` | 双向 | JSON `{folder_id,index_id,base_seq,seq_to,entries[],more}` | 增量索引（P2） |
| 24 | `MsgSyncNeedFull` | 双向 | JSON `{folder_id,reason}` | index_id 失配/seq 缺口→请求全量（P2） |
| 25 | `MsgSyncError` | 双向 | JSON `{folder_id?,code,message}` | 可读拒绝/限流/非法条目（P2） |
| 26 | `MsgSyncRequest` | 请求方→提供方 | JSON `{folder_id,name,offset,size,sha256}` | P3 单块请求 |
| 27 | `MsgSyncResponse` | 提供方→请求方 | JSON `{folder_id,name,offset,size,sha256,ok,code?,message?}` | P3 块响应头；ok 后随 MsgSyncBlock 数据帧 |
| 28 | `MsgSyncBlock` | 提供方→请求方 | 原始块数据分片（≤256KiB/帧） | P3 块数据 |
| 29 | `MsgSyncPullDone` | 请求方→提供方 | JSON `{folder_id,ok,message?}` | P3 一轮拉取结束哨兵 |
| 30–31 | 预留 | — | — | 后续扩展 |

**未知 type**：v6 同版双端本应实现 v6 全部 type；收到未知 type 直接 `MsgSyncError`/断开（可读错误），
**不做忽略或降级**（避免悄悄丢数据）。

**密钥域隔离**：继续用 `wire.DeriveKey(session, label)`（HKDF-SHA256，info=`fcb-p2p/v2/<label>`）。
同步/文本分别用新标签（如 `sync/ctrl`、`sync/block`、`msg/text`），与现有 `data`/`cand`/`relay` 不重叠；
每条 `wire.Conn` 仍由 `New()` 分配新 epoch（并发多流安全前提不变）。

## 3. R3 文本/剪贴板消息（type 12/13）

- **载荷**（JSON，单帧 ≤1MB 硬顶；草案上限 **64 KiB UTF-8 `text`**，超限发端拒绝/提示改用文件传输）：
  - `id`（会话内单调整数，独立于 manifest 文件 id 空间）、`kind` ∈ `text|clipboard`、
    `name`（可选展示名，仅单层/消毒）、`text`（UTF-8 字符串；不做自动压缩）。
  - 接收方回 `MsgTextAck{id,ok:bool,message?}`：拒绝（超限/未授权/不支持）必须显式回执，不静默丢。
- **接受门**：沿用逐文件授权口径——缺省人工确认（`--yes`/`--json` 自动接受）；**绝不自动写系统剪贴板**
  （仅显式复制动作；防剪贴板劫持/误覆盖）。终端/网页展示前做控制字符转义（防转义序列注入）。
- **不在 v5 上做**：v5 阶段只能「生成 .txt 走文件 manifest」的临时演示，不进主线；正式承载在 v6。
- **事件/CLI**（已实现 2026-12-19）：`p2pc send --text <文本> [--name 展示名]`（普通口令会话）；
  `p2pc recv` 缺省交互 `y/N`，`--yes`/`--json`/`--stdout` 自动接受；`--json` 发
  `{"event":"text","kind":...,"name":...,"text":...}` 后补 `done`；非 JSON 展示经
  `client.EscapeTextForDisplay`（保留换行/制表、转义其余控制字符防终端转义注入），
  `--stdout` 原样输出文本字节；没有任何自动剪贴板写入。

## 4. 同步子协议 v0（P2：索引交换）

### 4.1 会话与握手

- 同步会话仅建在 **P1 可信设备**已认证的传输会话之上；每个连接先 `MsgSyncHello{sv:1, node_id, folders}`，
  双方 `sv` 不一致给可读错误（**建议 `sv` 独立于 wire protoVersion**，见 D-V6-2：同步子协议演进不再
  反复动 wire 冻结区；wire v6 只承载消息通道）。
- 文件夹集合由本机配置（设备×folder_id 显式共享）；对端只能看到已共享的 folder_id；未共享的 folder_id
  一律 `MsgSyncError{code:"folder_unknown"}`，不泄露存在性。
- 可信设备撤销/TOCTOU 检查在 P1 层已有；P2 在**接受每条索引/响应前**再查快照（沿用 P1 验收口径）。

### 4.2 文件夹身份与索引

- `folder_id`：16 字节随机值 hex（32 字符）；`index_id`：64-bit 随机 hex/十进制（重建索引换新）；
  `seq`：单文件夹内单调递增 64-bit；条目以 `seq` 驱动增量。
- 条目 schema（草案）：
  ```json
  {"name":"dir/file.txt","size":123,"mtime_ms":1797350000000,"deleted":false,"seq":42}
  ```
  - `name`：相对路径（`/` 分隔；沿用 `sanitizeRel` 口径：拒绝绝对路径/`..`/盘符/反斜杠/控制字符）；
  - `deleted:true` 为墓碑（P4 冲突/删除传播使用，P2 索引交换先支持字段与校验）；
  - P3 加入 `blocks:[{offset,size,sha256}]`；P4 加入 `version:[{device_prefix,count}]`；
    字段均为可选、旧端忽略未知字段（**但 wire proto 同版才互通**）。
- **全量/增量**：
  - `MsgSyncIndex`：全量快照（`entries[]` 按 name/seq 排序，`more` 分片）；
  - `MsgSyncIndexUpdate`：仅 `seq > base_seq` 的条目（`base_seq = 对端已知最大 seq`）；
    对端发现 `index_id` 不同或 `base_seq` 缺口 → 回 `MsgSyncNeedFull` 或直接要求重发全量；
  - 分片：沿 v5 `splitManifestEntries` 形态（**按真实序列化字节**切，目标 512 KiB/片，`more` 续片）；
    接收侧累计总条目/总字节上限（草案：单文件夹 ≤100,000 条、单次全量 ≤64 MiB、单帧仍 ≤1 MiB），
    超限 `MsgSyncError{code:"index_too_large"}`；重复 name/非法条目整包拒绝。

### 4.3 存储

- 第一版索引/同步元数据 **JSON 文件**（`~/.fcb-p2p/sync/<folder_id>.json` 或随 P1 devices 目录；路径/命名
  kickoff 定），0600、临时文件+`fsync`+`rename` 原子写、单一 daemon 写者；版本字段与未知大版本拒载。
- sqlite 列为候选但**新增依赖需单独拍板**，不在 P2 默认实现内。

### 4.4 传输复用

- 直连 QUIC：索引帧走控制流（沿用 v5 `ctrl` 连接语义，受 1MB 帧与分片约束）；P3 块数据优先复用
  多流并行（`segKeyLabel`/新标签）避免大块阻塞控制面。
- 中继单管道：所有消息经同一条 `wire.Conn` 顺序帧；P2 索引分片 ≤512 KiB 足够；P3 块响应按有界块
  （草案 ≤256 KiB/帧）串行，控制面与数据面按消息类型交错并受总预算约束，防饿死/内存放大。

## 5. P3/P4 预留（只记边界，不展开）

- **P3 块交换**：`MsgSyncRequest{folder_id,name,offset,size,sha256}` → `MsgSyncResponse`（分块）；
  块大小 128 KiB–16 MiB 二次幂、**「<2000 块」规则**选档（对齐 BEP，但 JSON/无 protobuf）；sha256 校验复用
  现有管线；中继单管道块响应须限单帧/总在途字节；坏块可单独重传。
- **P4 扫描/版本/冲突**：周期扫描起步，文件系统 watcher（FSEvents/inotify）**需新依赖→单独拍板**；
  版本向量（device_prefix + counter，非 mtime/时钟）；冲突副本命名 `name.sync-conflict-...`；
  `deleted` 墓碑传播；忽略模式/模式位（mode/可执行位）是否入索引另定。
- **P5 产品化**：p2pc-web 同步面板/SSE、`--json` 事件扩展、六平台 Release + COMPAT-MATRIX 格点、
  威胁模型评审、随包钉版走列车。

## 6. 安全与限额（P2 kickoff 必须逐项过评审）

1. **信任**：只在 P1 可信设备间；撤销/TOCTOU 每请求复查；审计日志（P1 `audit.log` 记 sync 事件）；
   ad-hoc 口令会话默认不启用同步（需显式升级为可信设备）。
2. **路径/文件**：`sanitizeRel` 同口径消毒；拒绝符号链接（索引条目不跟随/不记录链接目标）；
   接收落盘根目录限定配置的 folder 根，不做越界写。
3. **资源上限**：单帧 1MB；索引/条目/块数/单响应字节均设上限并拒绝；zstd 解码上限复用
   `maxZstdDecodeBytes` 防解压炸弹；索引累计按字节而非条目估算内存。
4. **重放/乱序**：wire 层 epoch/seq 重放窗原样；应用层 `index_id`+`seq` 单调校验，旧 `index_update`
   或 `base_seq` 失配 → 拒/全量重同步；不信任 `mtime` 做因果排序。
5. **状态机边界**：消息只在对端已认证且 folder 已共享时处理；未知 type / 非法 JSON / 超限 → 可读错误 +
   关闭会话，不静默降级；文本展示做控制字符转义、不自动执行/打开。
6. **不可信中继**：服务器只见 AEAD 密文（v6 不改变信任模型；中继 token 仍由 PAKE 派生）。

## 7. v6 升级、互操作与车队

- `internal/client/protocol.go`：`protoVersion` 5 → 6（P2 实施时）；`checkVersion` 严格等值文案泛化到
  v6；`internal/interop` 矩阵新增 v5 真实帧 ↔ v6 本端**双向可读拒绝**用例（v6 端拒绝 v5 对端；
  v5 端拒绝 v6 对端），并保持 `TestNoVersionCompatSneaksBack` 意义不变（不引入任何 N-1/降级）。
- **车队同升**：v6 破坏性 ⇒ 双端及随包端须同版（NAS 三仓 `P2PC_REF` 经发布列车 bump，**禁绕列车手改**；
  desktop sidecar 已退役但独立下载用户需与 p2pc/p2pc-web 同版）。需要一张 **#517 式 v6 随包切换追踪单**，
  在 P2 release 前完成车队升级编排（含 soak/回滚边界说明：wire v6 出后不可回退到 v5 与已升端互通）。
- **冻结区纪律**：本稿不触发解冻；P2 kickoff 经批准后才改 `internal/wire/**`，且保留现有
  `TestNoVersionCompatSneaksBack`、形态锁/负对照测试全绿要求。

## 8. 待 P2 kickoff 拍板项

| # | 问题 | 候选 | 预研倾向 |
|---|---|---|---|
| D-V6-1 | v6 消息承载：同步控制与块数据在 QUIC 上用专用流 / 复用控制流分片；中继单管道如何防饿死 | 专用流（数据面）+ 控制流（索引）；中继串行有界块 | 直连多流、中继单流有界分块 |
| D-V6-2 | 同步子协议演进是否引入独立 `sv` 字段 | 有 `sv`（wire 冻结区少动）/ 每次升 wire protoVersion | **有 `sv`**（v6 只做一次 wire 破坏） |
| D-V6-3 | 索引上限（条目/字节）与 text 上限（64 KiB 是否足够） | 100k 条/64 MiB/64 KiB；或更小 | kickoff 结合实测定 |
| D-V6-4 | 索引存储格式与路径 | JSON 文件（默认）/ sqlite（需新依赖拍板） | JSON 先行 |
| D-V6-5 | 文本接受门与展示/复制语义（不自动写剪贴板） | 缺省确认 + 显式复制 | 按 §3 |
| D-V6-6 | 墓碑/删除传播在 P2 是否即支持（还是 P4 才启用） | P2 先带字段校验、P4 生效 | P2 校验、P4 生效 |
| D-V6-7 | 随包 v6 切换追踪单与 release 节奏（v6 出后车队同升） | 新建 #517 式追踪单，走列车 | 必须，release 前完成 |

## 9. 验收对照（规划稿 §5.1 P2）

- 双端索引收敛测试（随机文件集，含删除/改名）；
- 增量只发变化条目（断言消息数 < 全量）；
- 1 万条目索引分片不破 1MB 帧上限（含超限拒绝负对照）；
- v5↔v6 协商层可读拒绝（双向）；`internal/wire/**` 改动仅限已批 p2c-v6 变更集；
- `MsgText`/`MsgTextAck` 单测（超限/拒绝/控制字符转义/不自动写剪贴板负对照）；
- COMPAT-MATRIX 新增 v6 格点；安全评审对 §6 逐项签核。

*预研草案完。P1 完成 + 安全评审后，P2 kickoff 将本稿定稿为正式协议设计并走破坏性变更流程。*

## 10. 实现进展（2026-12-19 P2-A）

- **已完成**：`internal/client/protocol.go` `protoVersion=6`（严格等值；v5/v4 对端可读拒绝，
  `internal/client/protocol_test.go` + `internal/interop/interop_versions_test.go` 更新并保持
  `TestNoVersionCompatSneaksBack`）；`internal/wire/wire.go` 新增 type 12/13（文本）与 20–25
  （同步消息类型号，载荷/状态机待接）；`internal/client/text.go`（`TextMessage`/`NormalizeTextMessage`/
  `EscapeTextForDisplay`/`SendText`/接受门 `Options.AcceptText` 缺省拒绝）；`postGateRecv` 首个控制帧
  分流 `MsgText` 与 `MsgManifest`（文件传输 1–11 状态机零改动）；CLI `send --text` / `recv` 文本展示与
  `--json text` 事件；测试覆盖接受/拒绝/缺省拒绝/回执 ID 校验/超限/非法 UTF-8/展示名消毒/转义/端到端。
- **已完成（P2-B 索引交换引擎，2026-12-19）**：
  - `internal/client/sync_index.go`：`FolderIndex` JSON 索引存储（`sync/<folder_id>.json`，version=1，
    0600 临时文件+fsync+rename 原子写，损坏/高版本/重复条目/路径越界 fail-closed）；条目
    `{name,size,mtime_ms,deleted,seq}`；`Upsert/Delete/Rename/PutBatch` 本地变更；`applyFull/applyUpdate`
    校验（index_id/base_seq/seq 范围/重复 name/sanitizeRel+拒绝控制字符与反斜杠）；64-bit `index_id`。
  - `internal/client/sync_protocol.go`：`RunSyncSession(ctrl, SyncSessionOptions)`（`Hello` sv=1/预期
    peer node_id 校验 → 每共同 folder `Config` 双向 → 发起者推 `SyncIndex`/`SyncIndexUpdate`/空操作
    Config → 对端应用并回 Config 确认 → 反向推 → 确认；node_id 小者为发起者，半双工防双端同写死锁）；
    分片 target=512KiB、单帧 ≤1MB；累计 ≤10 万条/64MiB（超限回 `MsgSyncError{index_too_large}`）；
    非空异 index_id 回 `index_id_mismatch`；未知帧/非法配置/条目一律显式 `MsgSyncError`（中途错误先 drain
    剩余分片防半双工互阻塞）；每次推/应用前调 `CheckPeer`（P1 撤销/信任 fresh 复查，防 TOCTOU）；
    结果 `SyncSessionResult` 带 `ModeSent/ModeRecv/SentEntries/RecvEntries/SentIndexFrames/RecvIndexFrames/
    MaxFrameBytes` 供断言语义。
  - 测试 `internal/client/sync_test.go`：索引存储/校验/损坏 fail-closed；双端随机 120 条目收敛（全量
    多分片 → B 侧增删改名增量同步 → A 侧反向增删再收敛，断言增量条目与分片均 < 全量）；1 万条目默认
    512KiB 分片双端收敛且帧 ≤1MB；超限（条目数/体量/异 index_id/非法条目名，含中途分片 drain 防挂死）
    负对照；`CheckPeer` 初始失败即拒。
- **已完成（P3 块交换引擎，2026-12-19）**：
  - `internal/client/sync_index.go`：`SyncBlock{offset,size,sha256}` + `SyncEntry.Blocks`（可选，P2 旧条目无块表仍兼容）；
    `validateSyncBlocks`（连续覆盖 `[0,size)`、sha256 小写 hex、单块 ≤16MiB、单文件块数 ≤2000、墓碑不得带块表）；
    `UpsertWithBlocks`/`PutBatch` 支持块表；深拷贝防共享 slice。
  - `internal/client/sync_blocks.go`：`ChooseSyncBlockSize`（128KiB–16MiB 二次幂、`<2000 块` 规则）、
    `ComputeSyncBlocks`（流式 sha256、拒符号链接/非普通文件）、`RunSyncFileSession`（先 `RunSyncSession` 索引交换，
    随后每共同 folder 双向块交换：node_id 小者先拉后服、大者先服后拉，半双工兼容中继单管道）；请求方逐块比对
    本地文件哈希（`inspectMissingBlocks`）**只请求缺失/损坏块**；支持 `.sync-part` 跨会话续传，全部块复验通过后
    原子改名；空文件单独建 0 字节文件；`CheckPeer` 每轮复查；提供方只服务本机索引内且块表精确匹配的块，
    拒符号链接，块内容 sha256 复验，数据帧 ≤256KiB。
  - 测试 `internal/client/sync_blocks_test.go`：A→B 全量收敛（含空文件/子目录/块表经 JSON 往返）+ B 新增文件的
    反向增量同步与 A 拉取；单块损坏仅重传 1 块（`BytesReceived=4096 < 全量 32768`）；`.sync-part` 半成品只重传
    缺失 6 块（`24576 < 32768`）并原子落盘；单块 >256KiB 多帧分片；块大小规则/块表校验/非法块表拒绝；
    提供方文件缺失双端可读失败不挂死。
- **已完成（P4-A 扫描 / 版本向量 / 冲突解决引擎，2026-12-19）**：
  - `internal/client/sync_scan.go`：`DevicePrefixFromNodeID`（node_id 前 8 字节=16 hex 作为 64-bit 设备前缀）；
    `ScanFolder`（周期全扫：只收普通文件，跳过符号链接/非普通文件/.sync-part；路径相对化+校验；块表按
    `<2000 块` 规则或测试注入 BlockSize；条目带初始版本向量）；`FolderIndex.UpdateFromScan`（与现有索引
    比对：内容未变（size+块表一致）幂等不涨版本；新增/修改/删除递增本地前缀计数与 seq；墓碑后同名文件
    复活继续递增版本；单次原子保存+失败回滚）。
  - `internal/client/sync_conflict.go`：`SyncVersion{device_prefix,count}` 并入 `SyncEntry.Version`（可选，
    P2/P3 旧条目兼容；validateSyncVersions：16hex/计数>0/严格升序/≤256）；`CompareSyncVersions`
    （支配/相等/并发）、`IncrementSyncVersion`、`CanonicalSyncVersion`、`MergeSyncEntries`（对称纯条目合并）：
    一致/支配新者胜；同版本内容不一致显式报错；并发删除择一墓碑；**删除 vs 修改：修改胜（数据不丢）**；
    并发双方修改按版本规范串确定性选 winner，loser 生成冲突副本条目
    `<name>.sync-conflict-<loser_prefix>-<count>`（重名追加 -2/-3，Seq 取合并表最大+递增，保留 loser 块表
    与版本）；输出按 name 排序，入参顺序无关。
  - 测试 `internal/client/sync_p4_test.go`：设备前缀/扫描（symlink 与 .sync-part 跳过/块表/排序）；扫描落索引
    幂等、修改/删除/复活版本递增与持久化；版本向量比较表；冲突矩阵（并发双方修改/离线交叉改/顺序支配/
    删除-修改交叉/并发删除/同版本一致/同版本冲突报错/冲突副本重名追加）；200 轮属性测试（合并对称、数据
    不丢、name 唯一排序、冲突名合法）。
- **已完成（可信设备同步会话接线，2026-12-20）**：
  - `internal/client/sync_session.go`：`DeriveSyncRendezvousCode(linkKey, selfNodeID, peerNodeID)`（32B link_key +
    排序双方 node_id 经 HKDF 域分隔派生 64 hex 高熵 rendezvous code）；`Client.SyncWithPeer(peerID, folderID, idx, root)`
    （设备表校验 trusted/link_key/撤销墓碑 → 同口令公告/解析 → registry 信道身份钉定 → 版本协商 → PAKE →
    候选交换/打洞/中继承载 → 复用 `RunSyncFileSession` 完成索引交换 + 块交换；node_id 小者公告发起、大者
    解析响应；`CheckPeer` 全程 fresh 撤销复查；未信任/缺 link_key/已撤销直接可读拒绝）。
  - 测试 `internal/client/sync_session_test.go`：口令派生对称/域分隔/非法输入负对照；真实 fixture 端到端
    （双客户端互 trust → P4 扫描索引 → 并发 `SyncWithPeer` → B 落盘/索引/块统计收敛）；未信任/已撤销/
    非法参数拒绝。
- **已完成（一次性 CLI 入口，2026-12-20）**：
  - `cmd/p2pc/syncfolder.go`：`p2pc sync-folder --peer <id|短ID|前缀> --folder-id <32hex> --root <dir> [--json]`：
    本地扫描/索引更新（`sync_scan` 事件）→ 设备表解析+未信任/已撤销拒绝 → `Client.SyncWithPeer`
    （索引交换+块交换）→ `done` 事件（kind=`sync-folder`，含拉取/提供字节与块统计）；根目录不存在自动创建，
    符号链接根/文件拒绝；新增错误码 `peer_not_trusted`。
  - 测试 `cmd/p2pc`：capabilities 收录 `sync-folder`/`sync_scan`/`peer_not_trusted`；错误分类用例；
    库级端到端沿用 `sync_session_test.go`。
- **已完成（`sync-folder --interval` 周期调度，2026-12-20）**：
  - `cmd/p2pc/syncfolder.go`：`--interval >0` 周期循环（每周期扫描→索引交换→块交换），单周期失败输出
    `sync_error`（code/hint）并继续等待下一周期；SIGINT/SIGTERM 优雅停止输出 `sync_stopped`（退出码 0）；
    `sync_scan`/`done` 增 `cycle` 字段；`runSyncFolderLoop` 调度循环单测。
- **已完成（持久同步计划/多目录编排 + watcher，2026-12-20）**：
  - `internal/client/sync_plan.go`：`sync/plans.json`（0600 原子写、version 1、folder_id 唯一、损坏/高版本 fail-closed）
    + `SyncPlanStore`（List/Add/Remove 前缀/IntervalDuration，root 绝对化、interval>0 缺省 30s）；
  - `cmd/p2pc/syncplan.go`：`p2pc sync-plan add|list|remove|run`：run 逐条预检设备信任/根/索引/watcher，
    每计划独立周期循环；同对端多目录 peer mutex 串行、不同对端并行；单周期失败 `sync_error`（folder_id）续跑；
    信号停止每计划 `sync_stopped`；`--json` add/list/remove 单 JSON、run NDJSON；
  - `internal/client/watch.go`：`WatchFolder` 基于 fsnotify（既有依赖提升直接，无新模块）递归监听 + 自动补新子目录
    + 300ms 防抖 + 忽略 `.sync-part`；`--watch` 触发提前同步，周期全扫兜底。
  - 测试：`sync_plan_test.go`/`watch_test.go`/`cmd/p2pc/syncplan_test.go`。
- **已完成（版本向量接入 P2/P3 + 文件层冲突副本/墓碑物化，2026-12-20，sv=2）**：
  - `internal/client/sync_protocol.go`：`SyncSubprotocolVersion=2`；每文件夹「发起者完整快照 → 响应者完整快照 →
    `mergeSyncFolder` 确定性合并 → Config 提案/确认/收尾」严格交替；空索引发哨兵帧；中途错误 drain；
    合并 index_id/seq 双向核对；`OnMergePlan` 钩子在应用索引前物化。
  - `internal/client/sync_merge.go`：`mergeSyncFolder`（缺版条目合成确定性版本；调用 lenient P4 合并；规范化
    seq=1..N；异 index_id 合并 id 派生；计算 LocalCopies/LocalDeletes）；`materializeSyncConflictPlan`
    （loser 本地文件原子复制为 `<name>.sync-conflict-<prefix>-<count>`；墓碑删除本地旧文件；拒 symlink/目录/越界）。
  - `RunSyncFileSession` 在索引交换前接入 `OnMergePlan` 物化，随后 P3 块交换补齐 winner/冲突副本内容和删除；
    `SyncFolderTransferStats.Conflicts` + CLI `done.conflicts`。
  - 测试 `sync_merge_test.go`：并发冲突副本双端物化、并集合并+墓碑删除本地文件、legacy 合成版本对称性；
    原 sync/blocks/session/p4 测试适配 sv2 全绿。
- **已完成（P5 网页同步面板，2026-12-20）**：
  - `cmd/p2pcweb/sync.go`：`GET /api/sync`（计划+索引摘要+受信设备+运行态+sv2）、`POST /api/sync/plan/add|remove`、
    `POST /api/sync/run`（后台单飞立即同步，单计划/全部，逐条预检，复用 `client.SyncFolderCycle`）；
    Event 增同步字段并经既有 SSE 推送 `sync_scan`/`sync_done`/`sync_error`；
  - `web/index.html` 新增「目录同步」tab：计划表单/列表/立即同步/全部同步/实时日志；
  - 测试 `cmd/p2pcweb/sync_panel_test.go`（API CRUD+负对照、真实端到端落盘+SSE 事件、运行态/索引摘要）。
- **已完成（安全评审内部底稿 + 兼容矩阵 + 随包编排，2026-12-20，v0.38.0）**：
  - `docs/SECURITY-REVIEW-2026-12-20.md`：§6/§7 逐项证据 + F1–F8（F1 物化 TOCTOU 指纹复核、F2 合并后条目上限、
    F3 同步成功/失败审计 `sync_completed`/`sync_failed` 已修；F4–F8 残留/流程登记）；**外部独立评审签核仍待**；
  - `docs/COMPAT-MATRIX.md`（wire v6 / sync sv2 / 注册中心 / 状态文件 / 发布资产格点）；
  - `docs/V6-FLEET-ROLLOUT.md`（NAS 三端 P2PC_REF 列车 `SET="p2pc_ref=…"` 步骤、soak/验收/回滚边界；未绕列车手改）。
- **已完成（同步无变化快速路径，2026-12-20，v0.40.0）**：
  - `FolderIndex.Digest()`（folder_id/index_id/seq + 排序 entries 含 blocks/version 的 SHA-256）；
  - `SyncHello.FolderDigests` 可选字段（sv2 内向后兼容：旧端忽略/不发送 digest 时自然回退完整合并交换）；
    双方同 folder 摘要相同即跳过该 folder 的完整快照/合并交换（`ModeSent/Recv=noop`、0 索引帧）；
    P3 块拉取/提供仍执行（坏块修复、缺失文件、.sync-part 续传不受影响）；
  - 测试 `TestSyncDigestFastPathSkipsIndexExchange`。
- **已完成（五向自改进轮次，2026-12-21，v0.41.0）**：
  - 自检：`client.Diagnose` 追加本地只读 `devices`/`audit`/`sync` 检查（未初始化 OK；损坏/篡改 fail）；
  - p2pc-web 后台同步守护：`Config.SyncDaemon` + `POST /api/sync/daemon` + 页面开关，进程内按计划周期/watch 运行，计划增删热重载、优雅停止推 `sync_stopped`，端到端测试；
  - 模糊/性质测试：`FuzzValidateSyncEntryName`/`FuzzParseSyncConfig`/`FuzzMergeSyncFolderSymmetric`/`FuzzAuditVerifyArbitrary`/`FuzzFolderDigestStable`；
  - 块 zstd 压缩：`SyncHello.block_compress` 双方声明协商，旧端自动原始帧回退；`SyncBlockResponse.Compressed/WireSize`，专用 16MiB 上限解码器 + 长度/sha256 复验；`WireBytesReceived/WireBytesServed` 透出 CLI/web 事件；
  - `.p2pignore` 本地排除：`ScanFolder` gitignore-lite 规则（basename/根相对路径/目录剪枝/注释；自身不同步；非法/符号链接/超大 fail-closed），新忽略既有文件转墓碑。
- **已完成（续自改进轮次 6–8，2026-12-21，v0.42.0）**：
  - watch：目录 `Create|Rename` 移入自动补递归 watch；监听错误触发尽快全扫（周期兜底）；
  - 只读索引摘要 `SummarizeSyncFolderIndex`（缺失零值/损坏 Error）接 CLI `sync-plan list`（peer_state/index）与 p2pc-web 面板（守护运行态/更新时间/压缩节省）；
  - `ScanFolder` 并发块哈希（Workers 默认 ≤4，输出确定性排序）+ 块读写缓冲复用；CLI 人读完成行冲突/压缩节省。
- **未完成（流程/后续）**：外部安全评审签核（owner）、§7 v6 车队随包实际发车（hub#559/#517，待 soak 与 owner 拍板）、
  直连 QUIC 多流块级并行与吞吐压测；F4–F6 残留项后续版本评估。
- **已知边界**：文本目前仅走普通口令会话（`--pair --text` 暂不支持，配对接收链路已具备
  `postGateRecv` 文本分流但发送侧未接配对铸码）；P5 文本子命令/网页文本展示后置。P2 sv2 版本向量合并
  已接入 P2/P3 与 CLI/daemon/p2pc-web 入口（含 `CheckPeer` 钩子）；直连多流块级并行/吞吐压测未做。

## 11. 同步块并行段流（2026-12-26，v0.49.0）

- **协商**：`Hello.block_streams`（sv2 内向后兼容增量，旧端忽略/不发送自然回退）宣告并行段流上限；
  协商 = **min(双方)**，对端未宣告（0=旧端/禁用）⇒ 恒 1——任一侧不对称会相位互等挂死（测试实测）。
  运维开关 `--no-sync-streams` / `PB_P2P_NO_SYNC_STREAMS`。
- **承载**：仅直连 QUIC（`xport.syncOpenSeg/syncAcceptSeg`，独立派生命名空间 `sync-seg-<i>`，
  opener=true/acceptor=false 与 ctrl 同机制防 nonce 重用）；**中继单管道自动回退单流顺序**。
- **分区**：按**文件**分区（Size 降序稳定排序 round-robin）——每文件整文件归一条段流，杜绝跨流写同一
  文件，`.sync-part` 续传状态仍单写者；拉方全流完成后才发 ctrl `PullDone`（**相位哨兵恒走 ctrl**——
  并行路径漏发=服务侧永久挂等，测试实测）；服务侧每流一个 serve 协程，`PullDone` 后限时收尾，段流
  统计各自累计最后合并；运行期任一段流打开失败 → 关闭已开段流整体回退单流顺序（幂等重拉）。
- **压测**（loopback QUIC 直连，16×4MiB，`PB_P2P_SYNC_BENCH=1`）：单流 11.1 MB/s → 并行 13.9 MB/s
  （**+25%**）；真网络收益更大（顺序路径每请求一个 RTT，回环无 RTT 可掩盖）。帧格式/密码学/sv2 不变。
