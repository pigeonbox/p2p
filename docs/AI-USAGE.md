# PigeonBeam（p2pc）人类与 AI / 自动化使用指南

面向两类调用方：
- **人类**：交互式终端（见 [README](../README.md) 快速开始）；缺省全是人读文案 + 交互接受门。
- **AI agent / 脚本 / supervisor**：优先走机器可读面（`--json` / `capabilities --json` / `doctor --json`），
  不解析人类文案、不把口令放进 argv。

> 契约版本：`p2pc.capabilities/v1`（schema_version=1）· wire 协议 v6 · 同步子协议 sv2
> （以 `p2pc capabilities --json` 的实时输出为准）。

## 1. 三步发现环境

```bash
p2pc capabilities --json    # 机器可读能力契约：命令/协议/事件/错误码/退出码/env
p2pc version --json         # 版本 + commit + built + wire_version + sync_subprotocol_version
p2pc doctor --json          # 只读环境自检：{"ok":bool,"checks":[{name,status,detail,ms?}]}
```

- `capabilities --json` 是**纯静态**输出（不读密钥、不访问网络、无副作用），适合每次启动先探测；
- `doctor --json`：`status ∈ ok|warn|fail`；存在 `fail` 时退出码 `1`，`warn` 不改退出码（降级仍可传），
  不要只看退出码，建议同时检查 `ok` 与 `checks[].status`；
- `capabilities --json` 的 `commands[]` 标明每条命令的 `machine_readable`（`ndjson` / `json` / 空）。

## 2. 输出与退出码契约

| 流 | 内容 |
|---|---|
| **stdout** | 机器数据**唯一出口**：`send`/`recv`/`mailbox` 为 NDJSON（每行一个 JSON 对象）；`doctor`/`devices`/`capabilities`/`version` 为单个 JSON 对象（`--json` 时）；`directory` 恒输出单个 JSON 对象 |
| **stderr** | 日志/进度/人读提示/错误提示（`--log-level` 控制）；**不要**作为数据流解析 |
| **退出码** | `0` 成功（doctor 无 fail 同码）· `1` 运行时失败/doctor 阻断 · `2` 参数/用法错误 |

- `--json` 下强制非交互（`recv --json` 自动接受；`send/recv` 的接受门不等待终端输入）；
- `--json` 与 `--stdout` 互斥（`--stdout` 把收到的单文件/文本字节直接写 stdout，不混事件）；
- `devices ... --json` 成功输出一个 JSON 对象；失败时 stdout 发一条 `{"event":"error",...}`（退出码 1）；
- 所有 NDJSON 事件都是单行合法 JSON；新增字段向后兼容，**不要**依赖字段顺序。

### 2.1 NDJSON 事件（schema v1）

| event | 关键字段 | 说明 |
|---|---|---|
| `code` | `code` | 发送方口令（`send --json`） |
| `pair_code` | `code`,`ttl_seconds` | 4 位定时配对码（`--pair`；5 分钟有效、一次性） |
| `pair_request` | `from`,`name`,`short_id` | 对方请求连接（`short_id` = 前 8 hex + mod-37 校验位，两端同串，供人眼核对） |
| `pair_denied` | `from` | 已拒绝敲门 |
| `pair_expired` | — | 配对码过期（将重铸新码） |
| `peer` | `node_id`,`short_id` | PAKE 成功且对端身份核对通过（早于传输/接受门；人类模式打印「对端身份已核对」） |
| `trust` | `node_id`,`short_id` | `--trust` 成功写入设备表（双方都 `--trust` 才共享链路密钥） |
| `progress` | `got`,`total` | 传输进度（`--json` 下由客户端每 ~1MB 进度日志转成结构化事件；`total=0` 表示未知） |
| `text` | `kind`,`name?`,`text` | 收到文本/剪贴板消息（`kind ∈ text\|clipboard`；**不自动写剪贴板**） |
| `invite` | `code`,`from`,`name`,`note` | `mailbox` 弹出密封邀请 |
| `invite_sent` / `invite_error` | `to` / `msg` | 发送后邀请投递结果（失败不影响文件发送） |
| `daemon_starting` | `node_id`,`short_id`,`heartbeat`,`lease_ttl` | `sync --json` 守护启动（开始注册前） |
| `daemon_started` / `daemon_reconnected` | `node_id`,`short_id`,`heartbeat`,`lease_ttl` | 守护首次上线 / 断网退避后恢复上线 |
| `daemon_reconnecting` | `node_id`,`short_id`,`backoff`,`err` | 守护注册/续租失败，退避后重试 |
| `daemon_stopped` | `node_id`,`short_id` | 守护退出（ctx/信号取消并注销租约后） |
| `sync_scan` | `cycle`,`folder_id`,`root`,`added`,`updated`,`deleted`,`unchanged` | `sync-folder` 本地扫描更新索引结果（同步前，每周期一条） |
| `sync_error` | `folder_id`,`cycle`,`code`,`msg`,`hint?` | 周期同步单周期可恢复失败（不终止循环，等待下一周期） |
| `sync_stopped` | `folder_id`,`cycles` | 周期同步/计划收到 SIGINT/SIGTERM 优雅停止（退出码 0） |
| `done` | `kind` +（`recv`: `files`,`paths[]`; `sync-folder`: `cycle`,`folder_id`,`root`,`peer_node_id`,`peer_short_id`,`files_updated`,`files_skipped`,`blocks_requested`,`blocks_received`,`bytes_received`,`wire_bytes_received`,`blocks_served`,`bytes_served`,`wire_bytes_served`,`conflicts`） | 会话成功结束（`sync-folder` 每周期一条；`conflicts`=本轮并发冲突副本数；`wire_bytes_*`=块帧线上字节，启用 zstd 压缩时小于逻辑 `bytes_*`） |
| `error` | `code`,`msg`,`hint?` +（`recv` 部分失败: `files`） | 运行时失败；`code` 为稳定错误码（见 §3） |

### 2.2 error 事件的稳定错误码（`error.code`）

| code | 触发 | 建议动作 |
|---|---|---|
| `version_mismatch` | 双方 wire 协议版本不同（严格等值；v6 拒 v5/v4） | 双端升级到同版本；用 `p2pc version --json` 核对 `wire_version` |
| `device_revoked` | 对端在设备表撤销墓碑中，配对门拒绝 | `p2pc devices remove <设备>` 后双方重新 `--trust` 配对 |
| `peer_not_trusted` | 对端不在设备表/未信任/缺少链路密钥，或短 ID 未找到 | 双方先完成一次配对并 `--trust` 写入设备表；`p2pc devices list --json` 核对 |
| `device_store_error` | 设备表/审计路径损坏、高版本或权限错误 | `p2pc devices list --json` 查看；备份并修复/移走损坏文件 |
| `pair_code_invalid` | 配对码不存在/已过期/已拒绝/已使用 | 让对方重新亮码（5 分钟有效、一次性） |
| `peer_not_found` | 注册中心解析不到口令公告 | 核对口令与注册中心（`p2pc doctor --json`）；确认发送方已启动并公告 |
| `proxy_invalid` | `PB_P2P_PROXY` 语法非法 | 改为 `socks5://[user:pass@]host:port` 或 `http://[user:pass@]host:port`，或留空直连 |
| `text_message_invalid` | 文本超 64KiB / 非法 UTF-8 / 未知 kind / 被拒收 | 文本须 ≤64KiB UTF-8；大内容改用文件发送；接收方须启用接受门 |
| `no_files` | 发送清单过滤后为空 | 检查路径与 `--exclude` / `--exclude-file` |
| `timeout` | 网络/注册中心/控制面等待超时 | `p2pc doctor --json` 排查；可加 `--no-punch` 强制走中继 |
| `command_failed` | 其它运行时失败 | 读 `msg` / stderr；必要时重试或报障 |

人类模式（非 `--json`）下同类错误会在 stderr 打印 `✗ <原因>` + `提示: <动作>`（与上表 hint 同源）。

## 3. 常用自动化配方

### 3.1 发送并等待被取走（文件）

```bash
# 发送方：stdout 第一条事件通常即 {"event":"code","code":"XXXX-XXXX-XXXX"}
p2pc send 报告.pdf --registry http://127.0.0.1:12346 --json --trust
```

解析 `code` 事件后把口令通过**环境变量**交给接收方（不要写进 argv）：

```bash
# 接收方：--json 强制非交互；--yes 跳过逐文件接受门（确认来源可信时使用）
PB_P2P_CODE=XXXX-XXXX-XXXX p2pc recv - \
  --registry http://127.0.0.1:12346 --out /tmp/recv --json --yes --trust
```

- 接收成功的 `done` 事件含 `files` 与绝对路径 `paths[]`；`--trust` 双方成功后会各收到 `trust` 事件；
- 配对完成后双方各自收到 `peer` 事件（完整 `node_id` + 短 ID），可在传输/接受门之前做身份核对；
- 断点续传：接收目录存在 `<name>.part` 时自动从已有字节数续传；
- 同名覆盖/重命名策略：接收方 `--rename` 或 `--overwrite`（互斥）。

### 3.2 文本 / 剪贴板小消息（wire v6，≤64KiB UTF-8）

```bash
# 发送方
p2pc send --text "会议改到 15:00" --name "备注" --registry http://127.0.0.1:12346 --json

# 接收方（--json 自动接受；收到 text 事件后跟 done）
PB_P2P_CODE=XXXX-XXXX-XXXX p2pc recv - --registry http://127.0.0.1:12346 --json --yes
```

- 接收方 `text` 事件：`{"event":"text","kind":"text","name":"备注","text":"..."}`；
- 人类交互模式（无 `--yes/--json/--stdout`）下缺省 `y/N` 确认；`--stdout` 原样输出文本字节；
- **绝不自动写入系统剪贴板**；终端展示会把控制字符转义（`\x1b` 等），防止转义序列注入；
- `--text` 暂不支持 `--pair` / `--stdin` / `--invite-to` / 位置文件参数。

### 3.3 配对码与 supervisor 接受门

```bash
# 亮码方（等待对方输码；--json 输出 pair_code/pair_request 事件）
p2pc send 报告.pdf --pair --registry http://127.0.0.1:12346 --json

# 敲码方
p2pc recv 4823 --registry http://127.0.0.1:12346 --json --yes
```

- 需要外部程序裁决敲门请求时用 `--pair-stdin`：`pair_request` 事件后向 stdin 写单行
  `y\n` / `n\n`（EOF=拒绝）；优先于 `--yes`/`--json` 自动语义；
- 反向亮码收件：`p2pc recv --pair --registry ... --json`（无位置参数）。

### 3.4 设备表、信任与审计

```bash
p2pc devices list --json                       # {"devices":[{...}],"path":...,"self_node_id","self_short_id"}（本机身份也列出）
p2pc devices show <短ID|前缀|node_id> --json
p2pc devices revoke <设备> --reason 丢失 --json   # 落墓碑并清空 link_key；新会话立即被拒
p2pc devices remove <设备> --json                # 撤销墓碑重新配对的前置
p2pc devices audit --limit 20 --json           # {"path":...,"events":[{time,event,node_id,detail,prev_hash,hash}]}
p2pc devices audit --verify --json             # 追加 "verify":{ok,checked,legacy?,first_broken_id?,reason?}；破损退出码 1
```

- 信任来源只能是成功会话后的 `--trust`（PAKE 会话密钥 HKDF 派生长期链路密钥）；不存在静默自动信任；
- 设备表/审计缺省与 `node.key` 同目录（`PB_P2P_DEVICES_FILE` 可改）；损坏 fail-closed；
  v0.48+ 反向联动：显式 `--devices`/`PB_P2P_DEVICES_FILE` 而 `--key` 未给时 node.key 缺省随设备表
  同目录（身份随持久状态走，容器只挂载 devices 目录即身份持久；显式 `--key` 仍最高优先）；
  持续同步两端须统一同一 `--key`/`--devices`，身份轮换过须重新 `--trust` 配对；
- 审计日志 `audit.log` 为 append-only **哈希链**（`oekit/pkg/auditchain`：canonical 字段序
  `time|event|node_id|detail|prev_hash`、sha256 链、创世锚；时间归一 UTC+微秒）；
  `--verify` 从首个哈希行起校验前后链接与逐行哈希，链开始后的未入链/损坏/删行/篡改即破损；
  旧无哈希前缀行计入 `legacy`；p2pc-web `/api/devices` 同步返回 `audit_verify` 并在「我的设备」页展示；
- 撤销后需显式 `devices remove` 才能重新配对/信任。

### 3.5 常驻守护（p2pc sync --json）

```bash
p2pc sync --registry http://127.0.0.1:12346 --heartbeat 30s --json
# {"event":"daemon_starting","node_id":"...","short_id":"...","heartbeat":"30s","lease_ttl":"1h0m0s"}
# {"event":"daemon_started","node_id":"...","short_id":"...","heartbeat":"30s","lease_ttl":"1h0m0s"}
# 断网时：{"event":"daemon_reconnecting",...,"backoff":"1s","err":"..."} → {"event":"daemon_reconnected",...}
# 进程退出/收到 SIGINT/SIGTERM：{"event":"daemon_stopped",...}
```

- 日志与告警仍走 stderr；stdout 只出 NDJSON 生命周期事件；退出码 0=正常停止、1=运行时失败；
- 非 TTY 环境下 `send --pair` / `recv` 交互接受门会 stderr 提示改用 `--yes` / `--pair-stdin` / `--json`，
  避免脚本在 EOF 上误判——自动化请显式带非交互旗标。

### 3.6 可信设备目录同步（p2pc sync-folder）

```bash
# 一次性：双方**同时**执行（各自指定本地根目录；文件夹 ID 双方一致）
# 设备表中对端须为 trusted 且带 link_key（先经 --trust 建立）
p2pc sync-folder --peer <短ID|node_id> --folder-id <32位hex> --root ~/Sync/项目 \
  --registry http://127.0.0.1:12346 --json
# {"event":"sync_scan","cycle":1,"folder_id":"...","root":"...","added":1,"updated":0,"deleted":0,"unchanged":2}
# {"event":"peer","node_id":"...","short_id":"..."}
# {"event":"done","kind":"sync-folder","cycle":1,"folder_id":"...","root":"...","peer_node_id":"...",
#  "peer_short_id":"...","files_updated":2,"files_skipped":1,"blocks_requested":2,"blocks_received":2,
#  "bytes_received":12345,"blocks_served":0,"bytes_served":0}

# 周期模式：每 30s 重复「扫描→同步」，直到 SIGINT/SIGTERM（退出码 0）
p2pc sync-folder --peer <短ID|node_id> --folder-id <32位hex> --root ~/Sync/项目 \
  --interval 30s --registry http://127.0.0.1:12346 --json
# 每周期：sync_scan → peer → done；单周期失败：{"event":"sync_error","cycle":N,"code":"...","msg":"...","hint":"..."} 后继续
# 优雅停止：{"event":"sync_stopped","folder_id":"...","cycles":N}
```

- 链路：设备表 `link_key` + 排序 `node_id` 经 HKDF 派生 rendezvous code → 公告/解析 → PAKE →
  候选交换/打洞/中继 → P2 **sv2 版本向量合并**（双方交换完整索引快照后对称合并：异 index_id 也可合并、
  并发修改确定性 winner + 冲突副本条目、删除墓碑传播并删除本地旧文件）+ P3 块交换（只拉缺失/损坏块、`.sync-part` 续传）；
- 块压缩：双方 `SyncHello` 均声明 `block_compress` 时提供方对压缩收益为正的块发 zstd 帧（响应头
  `compressed`/`wire_size`，`size`/`sha256` 仍描述原始块）；旧端不声明自动原始帧回退；拉取端 16MiB
  解压上限 + 解码长度 + sha256 复验；
- 本地排除：根目录 `.p2pignore`（gitignore-lite）每行一个 `path.Match` glob——无 `/` 按 basename 任意深度、
  含 `/` 或前导 `/` 按根相对路径、尾随 `/` 仅匹配目录并整棵跳过、`#` 注释；`.p2pignore` 自身不同步；
  符号链接/超大/非法 glob fail-closed；被新忽略的既有共享文件下次扫描转墓碑（不再共享/删除传播）；
- 并发修改冲突：loser 侧在应用索引前把原文件物化为 `<name>.sync-conflict-<loser_prefix>-<count>`
  并通过块交换补齐双端 winner 与冲突副本内容；`done.conflicts` 报告本轮冲突副本数；同版本向量内容不一致
  显式报错不静默择一；
- 本地根目录不存在会自动创建；符号链接根目录/符号链接文件被拒；未信任/已撤销设备直接拒绝；
- 角色由 `node_id` 字典序确定（小者公告发起、大者解析响应），双方须同时运行；对端身份由设备表钉定；
- `--json` 一次性顺序：`sync_scan` → `peer`（PAKE 后）→ `done`，失败输出 `error`（稳定 `code`/`hint`）；
  `--interval >0` 时单周期失败改为 `sync_error` 并继续下一周期，信号停止输出 `sync_stopped`；
- 周期模式不终止单周期失败（网络抖动/对端暂离会下周期重试）；长期配置/多目录编排当前以服务启动参数或 supervisor 承载。

### 3.7 持久同步计划与多目录编排（p2pc sync-plan）

```bash
# 登记计划（sync/plans.json，0600 原子写；folder_id 唯一；对端须已 --trust）
p2pc sync-plan add --peer <短ID|node_id> --folder-id <32hex> --root ~/Sync/项目A \
  --interval 30s --watch --json
# {"plan":{"folder_id":"...","peer_node_id":"...","peer_short_id":"...","root":"...","interval":"30s","watch":true},"path":".../sync/plans.json"}
p2pc sync-plan list --json     # {"path":"...", "plans":[{...,"peer_name?","peer_state","index":{index_id?,seq,entries,tombstones,conflicts,modified?,error?}}]}
p2pc sync-plan remove <folder_id|唯一前缀> --json   # {"removed":true,"plan":{...}}

# 运行全部计划直到 SIGINT/SIGTERM（双方设备各自运行）
p2pc sync-plan run --registry http://127.0.0.1:12346 --json
# 每计划独立周期循环：sync_scan → peer → done；失败 sync_error（带 folder_id/cycle）；
# 同对端多目录串行（避免共用 rendezvous code 冲突）、不同对端并行；
# --watch 计划额外用 fsnotify 监听本地目录变更（防抖）提前触发，周期全扫兜底；
# 停止时每计划输出 {"event":"sync_stopped","folder_id":"...","cycles":N}（退出码 0）。
```

- 计划只存配置（folder_id / peer_node_id / root / interval / watch），不存密钥/口令；运行前逐条校验
  对端设备表 trusted+link_key、根目录可用、索引可打开，任一失败即 fail-closed；
- `--watch` 使用 `fsnotify`（依赖图中既有模块，转直接依赖）递归监听并自动补新子目录/从外部移入的目录，
  忽略 `.sync-part`；监听错误（事件队列溢出等）会在无待触发时安排一次尽快全扫；
  文件变更经 300ms 防抖触发下一轮；即使监听失败/漏事件，interval 全周期扫描仍兜底；
- `sync-plan list` 逐计划显示对端信任态（trusted/revoked/missing）与只读索引摘要（条目/墓碑/冲突副本/seq/更新时间；
  索引缺失显示未创建且不生成随机 index_id）；`--json` 增 `peer_name`/`peer_state`/`index` 字段（兼容增量）；
- 扫描按多个文件并发计算块哈希（默认 min(NumCPU,4)，输出按路径排序确定性一致）；`sync-folder`/`sync-plan`
  人读完成行在有冲突副本或块压缩收益时附加显示；
- 单周期失败（对端暂离/撤销/网络抖动）继续等待下一周期；撤销后持续 `sync_error` 直到恢复信任或停止；
- p2pc-web「目录同步」页可开启「后台自动同步」（配置 `sync_daemon:true` 或 `POST /api/sync/daemon {"enabled":true|false}`，
  `GET /api/sync` 返回 `daemon_enabled`/`daemon_running`），由页面进程运行同一套计划循环；计划增删热重载、
  停止时 SSE 推 `sync_stopped`；与 `p2pc sync-plan run` 建议二选一。

### 3.8 环境自检与代理

```bash
p2pc doctor --registry http://r:12346 --json
PB_P2P_PROXY=socks5://127.0.0.1:1080 p2pc send 报告.pdf --json
```

- `doctor` 逐项 `key` → `registry` → `reflector` → `relay` →（双失效时）`crossnet`，随后本地只读状态
  `devices`（设备表损坏/高版本 fail，报告可信/已撤销计数）→ `audit`（`audit.log` 哈希链校验，篡改/断链 fail，
  报告 `checked`/`legacy`）→ `sync`（`sync/plans.json` 各计划索引损坏 fail，报告条目/冲突副本计数）；
  未初始化的设备表/审计/同步索引视为 OK（不误报阻断）；
- `PB_P2P_PROXY` 覆盖注册中心 HTTP/WS 与中继/探测 TCP；UDP 打洞与本地发现仍直连（失败回落经代理的中继）；
- 常见 `PB_P2P_*` 环境变量完整清单见 `p2pc capabilities --json` 的 `env[]` 与 README 配置表。

## 4. AI / 自动化安全纪律

1. **口令 = bearer 凭据**：不要写进 argv、日志、prompt 回显；发送方从 `code` 事件读，接收方用
   `PB_P2P_CODE=... p2pc recv -`；口令一次性会话用完即废。
2. **接受门**：接收方缺省人工确认/拒绝；只有确认调用方能承受时才用 `--yes`/`--json`；
   文本/文件接收不自动执行、不自动打开、不自动写剪贴板。
3. **身份核对**：显示名可自选（不可信）；对外告知/核对请用 `short_id`（8 hex + 校验位）或完整 `node_id`。
4. **版本**：wire 协议严格等值（当前 v6）；先比对 `p2pc version --json` 的 `wire_version`，异版给可读错误而非
   密码学报错；双端须同升。
5. **解析规则**：只解析 stdout JSON；一行一个事件；忽略未知事件/未知字段（向前兼容）；不要解析 stderr 日志。
   单文档 JSON 命令（`doctor`/`devices`/`directory`/`capabilities`/`version`）成功返回一个 JSON 对象。
6. **超时与重试**：给子进程设总超时；`timeout` 可重试但配对码/已消费口令可能已失效——重试应重新走
   `p2pc send` 拿新口令，而不是复用旧码。
7. **默认不联网/不落盘副作用**：`capabilities` / `version` / `doctor` 可安全探测；`doctor` 只做临时可写探针不建密钥。

## 5. 未来/边界

- 同步引擎已提供 `p2pc sync-folder`（一次性/`--interval` 周期、`.p2pignore`、块 zstd 压缩）、`p2pc sync-plan`（持久计划/多目录/
  `--watch` fsnotify 触发）与 p2pc-web「目录同步」面板（计划管理/索引摘要/立即同步/后台自动同步 `sync_daemon`/SSE 同步事件）；
  sv2 版本向量合并 + 冲突副本/墓碑物化已接入 P2/P3；内部安全评审底稿见
  `docs/SECURITY-REVIEW-2026-12-20.md`、兼容矩阵 `docs/COMPAT-MATRIX.md`、随包编排 `docs/V6-FLEET-ROLLOUT.md`；
  **仍待外部安全评审签核与列车实际发车（owner 拍板）**。
- `p2pc capabilities --json` 的 `schema` / `schema_version` 发生破坏性变更时会升版本；新增命令/字段为兼容增量。
