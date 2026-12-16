# R5 watch：后量子 PAKE 与 SAS 核对词评估（2026-12-16）

> 状态：**评估稿 / watch 项**（规划稿 `docs/2026-12-16-pigeonbeam-landscape-and-gap-plan.md` §六 R5：
> 仅登记 watch、先写评估；**不进 wire v6 首批**，不阻塞任何排期）。
> 触发：对标的 Croc v11.7.3 已默认 `--pake auto`（P-384/ML-KEM-1024 混合后量子 PAKE，未审计草案）
> 并提供 `--confirm` SAS 两词核对；本仓 PAKE 为 `schollz/pake v3.2.1` SIEC 曲线、无 PQ 组件、无 SAS。

## 1. 现状（本仓事实）

| 面 | 现状 | 出处 |
|---|---|---|
| PAKE | `pake.InitCurve(pw, role, "siec")`；口令即身份，PAKE 产出 32B 会话密钥 | `internal/client/pake.go:1-60` |
| 会话加密 | HKDF 派生方向密钥 + ChaCha20-Poly1305；nonce 含方向标签/epoch/seq | `internal/wire/wire.go:1-70` |
| 长期身份 | Ed25519 `node.key`（`node_id` = 公钥 hex）；名录注册签名租约 | `internal/client/keys.go` |
| 密封信封 | 由 seed 确定性推导 X25519（`BoxKeypair`）；nonic/box 加密邀请 | `internal/client/sealed.go` |
| 人工核对 | A4 短 ID（前 8 hex + mod-37 校验位）屏显；4 位配对码/12 位口令 | `internal/client/shortid.go` |
| 前向保密 | 会话密钥由每会话 PAKE 生成、不落盘；`node.key` 仅用于签名/密封推导（不直接加密传输数据） | `pake.go`/`keys.go` |

**Croc 的对比面**：`--pake auto` 双方都宣告支持时走 P-384/ML-KEM-1024 混合（README 明确标注
unaudited draft），`--confirm` 要求双方比对两个 SAS 词；`--pake spake2` 可回退经典交换。
这说明竞品把 PQ/SAS 当实验/渐进能力，而不是已被标准/审计背书的基线。

## 2. 威胁与收益评估

### 2.1 后量子（HNDL：先存后解）

- **PAKE 的被动面**：攻击者录下 PAKE 转录本 + 后续密文，将来具备量子计算能力时可离线恢复会话密钥
  （若 SIEC/椭圆曲线离散对数被攻破）并解密历史传输。这是「harvest now, decrypt later」威胁。
- **本仓语境**：直传对象是「站长自己的设备」（NAS ↔ 桌面 ↔ 笔记本），传输内容可能是个人/敏感文件；
  但攻击前提是**现在录到完整流量**（含中继/信令/最终直连路径）且未来有能力攻破曲线。
  对公共节点运营者/中间网络窃听者，风险为低–中；不是当前首要威胁（口令弱熵、在线枚举、换人仿冒
  才是已发生的现实风险，已有 per-hash 限流、PAKE、A4 短 ID、盲值 beacon 等防线）。
- **换 PQ 的成本**：
  - PAKE 换算法/混合 = 协议破坏性变更（`protocol.go` 严格等值；v5 冻结区不可动）⇒ 必须落在未来
    版本窗口（v6 或 v7），且要双端/车队同升（NAS 随包滞后是既有约束，见 #517 教训）。
  - `schollz/pake` 生态无 ML-KEM 混合现成单源；自行拼接混合 KEX/PAKE 需密码学评审与负对照测试，
    在未审计状态下引入反而增加实现风险（Croc 自己也标 unaudited draft）。
  - 当前依赖树无 ML-KEM 实现；Go 标准库 `crypto/mlkem` 若随版本可用另议（引入前需核对 Go 版本与
    依赖门禁，本 watch 不预设方案）。

### 2.2 SAS 核对词（短路验证 / 防主动中间人）

- 本仓已有口令/配对码 + PAKE + resolve 交叉核对（`client.go` 身份核对）+ A4 短 ID；信令/中继服务端
  零知识（中继 token 由 PAKE session 派生），**被动中继无法 MITM**。真正剩余风险是：
  低熵 4 位配对码的在线猜测（已受 5min TTL + 单码一次性 + 接受门 + 单 IP 并发配额约束）与「用户
  抄错/对错码」——SAS 词可视作核对 UX 加强，但 A4 短 ID/配对码屏显已承担大部分。
- SAS 可在**零 wire 改动**下做纯展示层：PAKE 成功后双方各自
  `HKDF(session, "p2pc-sas-v1")` 派生出两个短词/数字，双方屏幕比对（与 ZRTP/`--confirm` 同思想）。
  不改传输协议、不引入新依赖（HKDF 已有），但需要中英文词表与形态锁测试。
- 对 4 位配对码流：PAKE 本身已抗离线字典；SAS 不能替代在线速率限制；若做，只作为可选显示项。

## 3. 结论与建议（watch 清单）

1. **不进入 wire v6 首批**：v6（D2 选项 1）聚焦同步消息 + 可选文本/剪贴板；同时动密码学是两处深水区，
   风险叠加且无标准/审计背书（R5 拍板：仅 watch）。
2. **不采用 Croc 式未审计草案做对齐**：竞品标记 unaudited draft；我方安全口径是负对照/审计/严格版本，
   不追未审草案。
3. **登记触发条件（满足任一再立项评估）**：
   - 标准组织/主流 TLS/Go 生态出现标准化、经审计的混合 PAKE/ML-KEM 基线（如 FIPS/IRTF 标准落地且
     依赖生态可用）；
   - 安全评审/用户威胁模型明确要求抗 HNDL（如传输高敏感数据）；
   - 未来另一次 wire 破坏性版本规划（v7+）窗口与密码学变更合并评审。
4. **SAS 可选预研（纯展示层、不排期）**：若产品侧认为需要更强的「人对人」核对（尤其配对码流），
   可在未来 S 级任务中按 `HKDF(session,"p2pc-sas-v1")` 派生词对 + 形态锁单测评估，**不改 wire**；
   当前优先级低（A4 已覆盖屏显核对）。
5. **记录与复审**：本文件作为 watch 台账；下次复审可绑定下一个 wire 版本规划或下一轮安全评审。

*评估稿完。无代码/协议改动。*
