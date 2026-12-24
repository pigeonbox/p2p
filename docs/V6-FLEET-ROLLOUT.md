# wire v6 / sync sv2 车队与随包切换编排（2026-12-20 初稿；2026-12-25 事实刷新）

> 追踪单：pigeonbox/pigeonbox#559（wire v6 随包切换，含同步 sv2 口径）；关联 #517（原 Beam v5 随包切换，建议并入 #559 后关闭）。
> **纪律**：NAS 三端 `P2PC_REF` 与 `terminal.p2pc_ref` 只能经发布列车 `SET="p2pc_ref=…"` 变更，**禁止绕列车手改**；
> 本文件是切换前的编排清单，不代替 owner 拍板/外部安全评审签核。

## 1. 当前版本事实（任务起点）

| 项 | 值 | 备注 |
|---|---|---|
| p2p 最新发布 | **v0.47.1**（2026-12-24T17:19Z）→ 本 PR 随发 **v0.48.0**（#167 身份生命周期，wire v6/sv2 不变） | v0.47.0=#163 依赖升级、v0.47.1=#166 修 #164（soak 实证修复有效）；v0.48.0=#167：显式 `--devices` 时 node.key 缺省同目录 + doctor `identity` 自检 + 同步失联可读文案（见 SECURITY-REVIEW §10）；Release 3 job 全绿、13 资产 + ghcr + hub 回挂 |
| wire 破坏面 | v5→v6（v0.24.0） | 严格等值：双端须 ≥v0.24.0 且同版本线；v5/v4 协商层可读拒绝 |
| 同步破坏面 | sv1→sv2（v0.36.0） | sv2 版本向量合并 + 冲突副本/墓碑物化；sv1 端 `sv_unsupported` 可读拒绝；双端须 ≥v0.36.0 |
| 注册中心破坏面 | v0.30.0 telemetry v2；v0.32.0 扩展开名签名 + `/health relay_pool` | p2pd 与 p2pc/p2pc-web 必须同车；旧 8 字段注册签名 401、缺 `relay_pool` 明确报错 |
| 本地状态文件 | devices.json v1 / sync index v1 / plans.json v1 / audit.log 哈希链 | sv2 写入 blocks/version；audit.log 旧无哈希前缀可读并标 legacy |
| hub 列车现状 | 8.0.2 shipped：`terminal.p2pc_ref: v0.11.0`（wire v4）、`lib.p2p: v0.30.0`（2026-12-25 远端 train.yaml 事实） | NAS 随包 p2pc 仍为旧线；库线（lib.p2p）已随列车走到 v0.30.0，与随包线解耦 |
| 外部安全评审 | **未签核** | `docs/SECURITY-REVIEW-2026-12-20.md` 为内部评审底稿（§6 逐项证据 + F1–F8 处置；§8 delta 已延展覆盖至 v0.46.0）；外部签核仍须 owner 决定/安排 |
| soak | **进行中**（2026-12-25 起，现跑 v0.47.1，将换血 v0.48.0 并自发布日重算 2 周） | 实验室 rpi-k3s 双端长驻同步取证（`docs/lab/soak/`）；#164 已修复并实证；#167 产品侧修复随 v0.48.0（soak 集群已用显式 `--key`，行为不受缺省变化影响，换血为口径对齐） |
| p2p 仓测试/CI | 全绿 | `go test -race ./...`、vet、govulncheck、golangci-lint v2.14、gitleaks、Dep guard；PR/main CI 绿 |

## 2. 切换目标与前置闸门

建议目标：**`p2pc_ref=v0.48.0`**（或发车时最新已发布且已过 soak 版本；soak 窗口自 v0.48.0 发布日
重算 2 周，早于期满只能等，除非 owner 显式降目标版本并接受更短 soak）。

**Hard gates（全部满足才可发车）**
1. **外部安全评审签核**（owner/评审人）——当前内部评审完成（§8 delta 覆盖至 v0.46.0，§9/§10 延展至 v0.48.0），外部签核 OPEN。
2. **soak 期**：目标版本发布后至少 2 周——v0.48.0 换血后自发布日重算；取证=实验室长跑
   （`docs/lab/soak/` 判读口径）+ 期间 p2p 仓无 P0/P1 回归/open、无安全公告。
3. **列车六道闸**：`make train-preflight TRAIN=<next>` 全绿。
4. **兼容矩阵复核**：按 `docs/COMPAT-MATRIX.md` 确认双端同升线；NAS 三端旧 `P2PC_REF` 与目标版本的
   wire v6/sv2 断代已在 Release notes 明示（双端须 ≥v0.24，文件/文本；同步需 ≥v0.36）。
5. **p2pc 独立下载线说明**：外部独立下载用户必须与 NAS/对端同版本线；wire v6 之后不可与 v5 互通。

## 3. 切换步骤（仅经列车）

1. **预检**
   ```bash
   cd ../pigeonbox
   make train-preflight TRAIN=<next>
   ```
2. **发车（显式抬 p2pc_ref，其他库线按常规列车）**
   ```bash
   make train TRAIN=<next> SET="p2pc_ref=v0.48.0"
   ```
   - `<next>` 车号由 owner 决定。参考：列车节奏 minor+1、**破坏性变更才升 major**；本次随包 p2pc
     wire v4→v6 + sv2 属对 NAS 车队的**破坏性切换**（双端须同升、不可与旧端混用）⇒ 建议 **8.1.0**
     并在 hub `docs/UPGRADE.md` 破坏节点表登记（若 owner 另有节奏考虑，8.0.3 亦可但需显式说明）。
   - 该 SET 只会写列车产物中的 `terminal.p2pc_ref` 与 NAS 三端 `DEPS.env P2PC_REF`（并走既有 verify）。
   - **不要**直接改 `release/train.yaml`、`DEPS.env` 或 NAS 仓手改钉版。
3. **发车后验收**
   - [ ] Release notes 渲染 v6/sv2 破坏口径：双端须同升 ≥v0.24（文本/文件），同步需 ≥v0.36；sv1 端 `sv_unsupported` 可读拒绝。
   - [ ] NAS 三端（fnos/qnap/openwrt）包内 `p2pc --version` = 目标版本，且 `p2pc version --json` 显示 `wire_version=6`、`sync_subprotocol_version=2`。
   - [ ] 双端 v6 文件直传 + `--text` 文本互通（含负对照：v5 端协商层可读拒绝）。
   - [ ] 双端 ≥v0.36 可信设备 `sync-folder`/`sync-plan`/p2pc-web「目录同步」：首次同步 + 并发修改冲突副本物化 + 墓碑删除传播（双端一致）。
   - [ ] 注册中心兼容：`/health` 含 `relay_pool`；扩展签名注册成功；旧 8 字段签名 401 负对照；telemetry v2 正常。
   - [ ] 回滚演练/边界确认：wire v6 与 sv2 出后不能与旧端混用；回滚只能双端同退或发新版本；NAS 回滚需发新列车。
4. **文档静态事实同步**
   - hub `docs/UPGRADE.md`、`docs/DEPLOY-NAS.md`、README/docs-site 两条版本线（独立下载线 vs NAS 随包线）、`docs/SUPPORT.md` 兼容周期表；
   - 更新 #559 验收勾选并关闭（若 #517 并入则一并关闭）；P2P 仓 `docs/COMPAT-MATRIX.md` 记录目标版本。
5. **回滚边界**
   - tag/版本线不可回退；wire v6/sv2 之后与已升端混用会协商层拒绝（可读错误，非静默降级）。
   - 若目标版本发现 P0：只能对两端同步降级到上一线（且双方必须一致）或发布修复新版本；NAS 三端降级亦须发新列车（`SET="p2pc_ref=<prev>"`）。

## 4. 当前阻塞与后续动作（2026-12-25 刷新）

- [ ] **外部安全评审/签核（owner）**：评审包已备齐——`docs/SECURITY-REVIEW-2026-12-20.md`（§8 delta +
      §9/§10，覆盖至 v0.48.0）+ WIRE-V6/COMPAT-MATRIX/本文件 + `docs/lab/soak/`；缺的动作只是 owner 指定外部评审人并取得签核。
- [ ] **soak 至期满（v0.48.0 换血起算 2 周）**：实验室长跑现跑 v0.47.1，v0.48.0 发布后换血并自发布日
      重算窗口（`docs/lab/soak/`）；期满复核 open P0/P1=0 与安全公告；~~#164 拍板~~ **已解决**（#166 随
      v0.47.1 发布，soak 实证 ~87%→0）；~~#167 处置~~ **产品侧已修**（随 v0.48.0：状态同址缺省/doctor
      `identity` 自检/可读失联文案，见 SECURITY-REVIEW §10）。
- [ ] 发车须在 hub 仓最新 main 上操作（`release/train.yaml` 已是 8.0.2 shipped；本地检出可能陈旧，先 fetch/同步）。
- [ ] 发车后完成 §3 验收勾选与 #559/#517 收口。
- [ ] 残留代码风险跟踪（评审 §4）：F4/F5/F6 已随 v0.39.0 加固收口；F8 撤销仅本机生效仍是设计边界；
      p2p#92（中继热备，挂遥测）、#93（P1 展望）维持 OPEN 不阻塞随包。
