# R6 对标实测：p2pc vs croc vs sendme（2026-12-16）

对应 issue #127（规划稿 `docs/2026-12-16-pigeonbeam-landscape-and-gap-plan.md` §六 R6）。
**纯评测/文档：不改产品面、不改 wire、不加依赖。** 目标是给 A3 多活热备（#92）与发布材料提供同环境实测数据。

## 环境与二进制

| 项 | 值 |
|---|---|
| 主机 | macOS 27.3 (Darwin arm64)，12 vCPU / 24 GiB，同机回环端口（非跨 NAT/弱网） |
| 被测 | p2pc / p2pd：本仓 `main @ 589e599`（v0.20.0 之后；`go build ./cmd/p2pc ./cmd/p2pd`） |
| 对照 | croc `v11.7.3`（macOS-ARM64）、sendme `v0.37.3`（darwin-aarch64） |
| LocalSend | **未纳入自动实测**：官方无 CLI/headless（Flutter GUI，需交互选择/授权），见「已知缺口」 |
| 文件 | 128 MiB 随机数据（`os.urandom`），两端 sha256 校验；每工具 3 次 |

## 方法（`bench.py`）

- 本地起 `p2pd`（HTTP/反射器 `22346` + 中继 `22347`，`PB_P2P_RELAY_MBPS_PER_CHANNEL=0` 不限速）与 `croc relay`（`19009–19013`）。
- **p2pc**：默认路径（未加 `--no-punch`；日志实际 `via=quic-direct(v4)`），`p2pc send` 亮码 → `p2pc recv -`（`PB_P2P_CODE`）。
- **croc**：`--relay 127.0.0.1:19009` + `send --transport relay`（本地 croc relay；已验证停掉 relay 时无法完成）。
- **sendme**：默认 ticket（`RelayAndAddresses`），同机两进程。
- 口径：
  - `elapsed_s`：接收方进程启动 → 退出（端到端墙钟，含建连/PAKE/候选交换/传输/校验）。
  - `transfer_s`：p2pc 日志「传输通道建立 → 接收完成」耗时（仅 p2pc 有此阶段日志）。
  - `first_disk_ms`：接收目录首次出现目标文件 / `.part`（5ms 轮询近似；p2pc 为 `.part`，croc 为目标文件，sendme 为目标文件最终落盘）。
  - `mib_s_total` = 128 MiB / `elapsed_s`；`mib_s_transfer` = 128 MiB / `transfer_s`。
- 续传：p2pc 128 MiB 传输中 `kill -9` 接收方（`.part` 达 16 MiB），再以**同码同钥**重跑发送/接收。

## 结果（`results-2026-12-16.json`）

| 工具 | elapsed (s) | transfer (s) | first_disk (ms) | 端到端 MiB/s | 传输阶段 MiB/s | 路径 | 校验 |
|---|---|---|---|---|---|---|---|
| **p2pc** | 11.632 / 11.674 / 11.886 | 0.778 / 0.812 / 1.043 | 10843 / 10835 / 10830 | 10.8–11.0 | **122.7–164.5** | `quic-direct(v4)`（回环直连） | 3/3 sha256 ✓ |
| **croc** | 0.665 / 0.707 / 0.707 | —（工具无阶段日志） | 531–539 | **181.0–192.5** | —（进度条自报峰值 2.6–3.5 GB/s，仅瞬时采样，不作口径） | 本地 relay（`--transport relay`） | 3/3 sha256 ✓ |
| **sendme** | 2.551 / 2.689 / 2.002 | — | 1308–1504 | 47.6–63.9 | — | 默认 ticket（iroh，relay+addresses） | 3/3 sha256 ✓ |

**p2pc 断点续传**：首跑截杀于 `.part` = 16,777,216 B（16 MiB），剩余 112 MiB；同码重跑传输阶段
0.809s → **138.4 MiB/s**（按剩余字节折算），最终 sha256 一致、`.part` 已清理；总 elapsed 11.654s 仍由准备期主导。

## 关键发现（供排期 / 新 issue，R6 未改代码）

1. **传输阶段吞吐同一量级**：p2pc 122.7–164.5 MiB/s（含默认 zstd 对随机数据压缩 + sha256）vs croc 本地 relay
   181–192.5 MiB/s（端到端口径）；sendme 47.6–63.9 MiB/s（BLAKE3 验证流式，慢 2–3×）。
2. **p2pc 会话准备期在本机 ~10.8s，端到端被 setup 主导**：日志时间线上 PAKE 完成 → IPv6 反射失败警告
   约 10.8s（对应 `punch.go` 3×1.5s IPv6 反射重试 + `natport.go` 串行 PCP/NAT-PMP/UPnP 探测，2s/3s 超时；
   本机无 PCP/UPnP 网关且 IPv6 反射不可达）。对比 croc 落盘首现 ~0.53s、sendme ~1.3–1.5s。
   **建议单独立项优化**：候选构建/端口映射探测并行化、IPv6 不可达（或 registry 为 IPv4 字面量）时跳过 IPv6 反射、
   端口映射探测加总预算（本报告只记录，不修）。
3. **`--no-punch` 与帮助文案不一致（实测 + 代码）**：带 `--no-punch` 双方仍走 `quic-direct(v4)`；
   代码里 `DisablePunch` 仅在落中继后的升级分支生效（`internal/client/client.go:990`），首轮打洞照跑。
   当前没有「强制中继」开关；建议单独 issue（实现强制 relay 或订正文案）。
4. **续传验证通过**：`.part` + offset 跨会话续传、同码重跑成功、最终 hash 一致、`.part` 清理。
5. **A3 数据备注**：本机直连成功、未见直连抖动；A3 多活热备仍应以跨网遥测/对称 NAT 实验台
   （`docs/lab-symnat`、p2p#51 指标）为主，本报告只提供稳态吞吐与准备期基线。

## 已知缺口

- **LocalSend 未实测**：官方无 CLI/headless 构建（GUI 需交互选择与系统文件/网络授权）；且它仅局域网 HTTP
  （无跨网打洞/中继），与本 harness 的跨网对照目标不同。后续如需，可用其协议文档写 LAN HTTP 客户端侧，
  但那不是官方客户端实测，单独标明。
- **非真实跨网/弱网**：同机回环端口，不含 NAT 打洞、互联网中继抖动、丢包/限速场景；直连率口径见
  `docs/lab-symnat` 与 p2p#51 遥测。
- **路径不完全同构**：p2pc 默认走回环 `quic-direct(v4)`；croc 按 `--transport relay` 走本地 relay；
  sendme 含默认公网发现/relay 初始化（rep 间波动 2.0–2.7s 可见）。
- `sendme` 首现时延只反映最终文件落盘（其临时目录不作为目标文件口径）。

## 复跑

```bash
# 1) 构建被测二进制
go build -trimpath -o /tmp/r6bench/bin/p2pc ./cmd/p2pc
go build -trimpath -o /tmp/r6bench/bin/p2pd ./cmd/p2pd

# 2) 取对照二进制（macOS arm64；其他平台换对应资产名）
gh release download v11.7.3 --repo schollz/croc --pattern 'croc_v11.7.3_macOS-ARM64.tar.gz' --dir /tmp/r6bench/dl
tar -xzf /tmp/r6bench/dl/croc_v11.7.3_macOS-ARM64.tar.gz -C /tmp/r6bench/bin
gh release download v0.37.3 --repo n0-computer/sendme --pattern 'sendme-v0.37.3-darwin-aarch64.tar.gz' --dir /tmp/r6bench/dl
tar -xzf /tmp/r6bench/dl/sendme-v0.37.3-darwin-aarch64.tar.gz -C /tmp/r6bench/bin

# 3) 跑（约 2 分钟；--no-resume 可跳过续传段）
python3 docs/lab/r6-bench/bench.py --bin-dir /tmp/r6bench/bin \
  --size-mb 128 --reps 3 --out docs/lab/r6-bench/results-2026-12-16.json
```
