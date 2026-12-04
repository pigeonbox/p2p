# 排障手册（TROUBLESHOOTING）

直传不通时按「症状 → 第一步 → 日志看点」走。三端日志同源：

- **p2pc / p2pc-web**：`--log-level debug`（缺省 `info`；env `PB_P2P_LOG_LEVEL` 改缺省）
- **p2pd**：配置 `log.level: debug` 或 env `PB_P2P_LOG_LEVEL=debug`
- 非法级别**启动即拒**（不静默回退）；debug 行前缀 `∴`，与信息行 `·` 区分

## 先跑自检

```bash
p2pc doctor --registry http://r:12346          # 人读
p2pc doctor --registry http://r:12346 --json   # 机读(退出码 1=有阻断项)
```

| 检查项 | 探什么 | fail 含义 |
|---|---|---|
| `key` | 节点密钥存在/格式/目录可写（损坏=warn，首用自动重生成=身份变更） | 密钥不可用且目录不可写 |
| `registry` | 全部注册中心基址 `/health`（含裸域名 DNS 展开） | 全不可达：公告/解析/信道全断 |
| `reflector` | 同端口 UDP 反射器单发查询（打洞前提） | UDP 套接字不可用 |
| `relay` | 中继 TCP 连通（地址推导与传输路径逐字同式） | —（单项只是 warn） |
| `crossnet` | 合成判定：反射器与中继**同时**失效 | 跨网传输必败（同网段仍可 LAN 直连） |

自检只读：不创建密钥、不注册节点、不发公告。`warn` 不改退出码（降级仍可传）。

## 症状 → 排查路径

| 症状 | 第一步 | 日志看点 |
|---|---|---|
| 连不上（信道接入/解析失败） | `p2pc doctor` 看 `registry` | `✗ registry` 行直接给错因；裸域名报「无法解析」=DNS 不通；多源时开 debug 看 `∴ 注册中心链(HRW 序)`——两端必须同表同序才汇聚同一节点 |
| 亮码后一直等对方 | 两端各开 `--log-level debug` | 本端 `∴ 信道已接入,等待对方上线` = 服务端已收妥、**差对端**（对方没亮码/口令不一致/对方连不上）；服务端 `信令进入等待配对` 同证 |
| 对方说「信令被拒」 | 看 **p2pd** 日志（Warn 缺省可见） | `信令拒绝:*`：`hello 缺失或非法`(客户端版本/网络)、`node_id 非法`、`签名校验失败`、`时间戳过期(时钟漂移?)`、`节点未注册或租约已过期`、`接入凭据重放`；占用类 `信令拒绝:配额或占用 reason=…` |
| 走不了直连（慢、绕中继） | `p2pc doctor` 看 `reflector` | `∴ 候选交换完成 own_pub4=0 …` = 没拿到公网候选；`∴ 单族打洞失败 fam=v4/v6 err=… targets_public=false` 区分「对端候选缺」vs「NAT 不可达」；服务端查 `reflector.enabled` 与 UDP 出站 |
| 回退不到中继 / 中继连不上 | `p2pc doctor` 看 `relay` | `∴ 中继地址发现 addr=… source=…`——用的哪个端口、从哪发现（`registry /health relay_port` vs `历史默认 12347`）；服务端 `中继拒绝:*`：`单 IP 并发达上限`/`等待配对槽已满`/`活动信道已达上限` |
| 版本不兼容 | 升级较旧一端 | 报错 `传输协议版本不兼容: 本端 vN,对端 vM——请升级较旧的一端` |
| 传输中途断 | 两端 debug + p2pd 日志 | 服务端 `∴ 中继管道结束 reason=…`：`空闲或生命周期超时`（2min 空闲/30min 上限）、`对端断开`（网络中断）、`进程停机`；`信令断开:非 data 帧/帧超限` = 协议违规（客户端 bug）；`信令对端离开` / `信令会话超时回收` |
| 打洞慢 / CI 偶发打洞失败 | 两端 debug | `打洞成功 fam=… elapsed=… budget=…` 读耗时；`单族打洞失败` 读单族死因；`∴ 中继等待超时清扫 reaped=…` 看服务端等待槽压力 |
| 配置不生效 | p2pd 启动日志 | 未识别键 → `未识别的配置键(将忽略,检查拼写): …`；`log.level` 非法**启动即拒**；启动 JSON 行 `log_level=…` 确认生效值。配置四方对账测试（setDefaults↔knownKeys↔结构体↔Load 实读）守「死配置」回归 |

## debug 面清单（开了能看到什么）

客户端（p2pc / p2pc-web，`--log-level debug`）：

- `协议版本协商通过 proto=…`
- `注册中心链(HRW 序) chain=… n=…`（多源 failover 分片）
- `中继地址发现 addr/source/registry`
- `解析未命中,窗口内重试 base/attempt/err`（含 `注册中心解析未命中,顺延下一节点` 的 Warn）
- `429 限流,按服务端建议退避 hint=…`（服务端 429 带 `Retry-After`，客户端采信为退避间隔）
- `候选交换完成 own_* / peer_*`（只记计数/布尔，**不记地址**——隐私红线）
- `信道已接入,等待对方上线 registry/timeout`
- `单族打洞失败 fam/err/targets_public/targets_lan`

服务端（p2pd，拒绝类为 Warn 缺省可见；其余 debug）：

- 信令：`信令拒绝:*`、`信令配对成功`、`信令进入等待配对`、`信令对端离开`、`信令会话超时回收`、`信令断开:*`
- 中继：`中继配对成功`、`中继拒绝:*`、`中继进入等待配对`、`中继管道结束 reason=…`、`中继等待超时清扫`
- 反射器：非超时读错误落 Error（`p2p#39`，不许静默停摆）
- 优雅停机（core/lifecycle 相位制，Info 恒可见）：`stopped accepting new requests` →
  `resource closed`（http 排水）→ 停机快照（PhaseFinal，HTTP 排水**之后**拍最终态）→
  `shutdown completed`；`resource close failed resource=…` = 该资源关闭超时/失败

## 安全红线（改日志前先读）

- 中继 bearer token（64-hex）**永不落日志**
- `code_hash` 只记前 8 位（`hash8`）
- 候选只记计数/布尔，不记地址；对端 IP 仅服务端自身访问日志可见

## 环境速查

| 变量 / 配置键 | 作用 | 缺省 |
|---|---|---|
| `PB_P2P_LOG_LEVEL` | 三端共用日志级别 `debug\|info\|warn\|error` | `info` |
| `p2pd` `log.level` | 服务端日志级别（同上；非法启动拒） | `info` |
| `PB_P2P_REGISTRIES` | 额外注册中心（逗号分隔，多源 failover） | — |
| `PB_P2P_CODE` | `recv -` 读口令（argv 不留码） | — |

相关：快速用法见 [README](../README.md)；自建节点运营见 [PUBLIC-NODES.md](./PUBLIC-NODES.md)。
