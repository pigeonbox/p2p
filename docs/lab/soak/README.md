# p2pc-soak：wire v6/sv2 随包切换实验室 soak（rpi-k3s）

> 对应编排：`docs/V6-FLEET-ROLLOUT.md` + hub#559。硬闸门之一是「目标版本发布后 2 周 soak、
> 期间无 P0/P1」。本脚手架把 soak 从「等日历」变成**真实长跑取证**：两台互信对端在实验室集群
> 持续 `sync-plan run`，churn 发生器周期写/改/删文件，证据每小时落盘。
>
> 首轮部署：**2026-12-25**，目标版本 **v0.46.0**（2026-12-24 发布）→ soak 期满 **2027-01-07**。
> 首小时发现：p2p#164（发起方周期性误报 sync_error，数据仍收敛）。

## 拓扑

```
ns p2pc-soak
├── p2pd        Deployment+Service：registry(12346/tcp+udp) + relay(12347/tcp)，内存态，重启即自愈观察项
├── p2pc-a      Deployment ×1，PVC p2pc-a-data
│   ├── sync      等 /data/plans-ready 后 exec ./p2pc sync-plan run --json
│   ├── churn     15s 一拍：唯一文件重写 / 单向追加 / 共享桶文件 / 低频真冲突 / 墓碑演练
│   └── evidence  每小时 audit --verify + sync-plan list 快照 → /data/logs/evidence.log
└── p2pc-b      同上（CHURN_APPEND 关，循环步长错开制造相位漂移）
```

- 镜像按 soak 目标钉死（`ghcr.io/pigeonbox/p2p:<ver>`，arm64 多架构；tag 无 `v` 前缀）。
- 每客户端一个 PVC（默认 local-path）：`devices.json`、`sync/`（索引/计划/锁）、`audit.log`、`logs/` 全持久。
- 策略必须 `Recreate`（RWO PVC，滚动更新会卡双 pod 抢卷）。
- p2pd 注册态在内存：registry 重启 → 客户端租约续租/下一同步周期自动重注册，属 soak 观察项。

## 部署 + bootstrap

```bash
export KUBECONFIG=~/.kube/rpi-k3s.yaml
kubectl apply -f 00-namespace.yaml
kubectl apply -f 10-registry.yaml -f 20-churn-evidence-scripts.yaml -f 30-clients.yaml
kubectl -n p2pc-soak rollout status deploy/p2pd

REG=http://p2pd.p2pc-soak.svc.cluster.local:12346   # ⚠️ 客户端必须显式 --registry（缺省 127.0.0.1）
KEY=/data/node.key                                  # ⚠️ 全部命令必须统一 --key：不带 --key 的每次调用
                                                    #    都在铸造新身份，rendezvous code 身份绑定 ⇒ 静默失联（#167）
FID=$(openssl rand -hex 16)

# 1) 配对（互 trust 共享链路密钥）：A 发、B 收
kubectl -n p2pc-soak exec deploy/p2pc-a -c sync -- sh -c \
  "(umask 077; printf 'soak hello\n' > /data/hello-a.txt; \
    nohup ./p2pc send /data/hello-a.txt --trust --json --key $KEY --registry $REG > /data/logs/pair-a.jsonl 2>&1 &); sleep 4; head -1 /data/logs/pair-a.jsonl"
# ↑ 取 {"code":"XXXX-XXXX-XXXX","event":"code"}
kubectl -n p2pc-soak exec deploy/p2pc-b -c sync -- sh -c \
  "umask 077; PB_P2P_CODE=<上一步 code> ./p2pc recv - --trust --yes --json --out /data/inbox --key $KEY --registry $REG"

# 2) 取双方 self id，互加同步计划（同一 FID）
kubectl -n p2pc-soak exec deploy/p2pc-a -c sync -- ./p2pc devices list --json --key $KEY | jq .self_node_id
kubectl -n p2pc-soak exec deploy/p2pc-a -c sync -- \
  ./p2pc sync-plan add --peer <B_id> --folder-id $FID --root /data/root --interval 60s --watch --json --key $KEY
kubectl -n p2pc-soak exec deploy/p2pc-b -c sync -- \
  ./p2pc sync-plan add --peer <A_id> --folder-id $FID --root /data/root --interval 60s --watch --json --key $KEY

# 3) 放行 sync runner
kubectl -n p2pc-soak exec deploy/p2pc-a -c sync -- touch /data/plans-ready
kubectl -n p2pc-soak exec deploy/p2pc-b -c sync -- touch /data/plans-ready
```

## 证据读取

| 证据 | 位置 / 命令 |
|---|---|
| 同步事件流（NDJSON） | `kubectl -n p2pc-soak logs deploy/p2pc-a -c sync`（A/B 同理） |
| 审计哈希链校验 | `kubectl -n p2pc-soak exec deploy/p2pc-a -c sync -- ./p2pc devices audit --verify --json` → `verify.ok=true` |
| 每小时快照（持久） | `exec … cat /data/logs/evidence.log`（audit 校验 + sync-plan list 索引摘要） |
| churn 台账（持久） | `exec … tail /data/logs/churn.log` |
| 冲突副本/墓碑观察 | `exec … ls /data/root/churn`（`.sync-conflict-<device>` 成对出现、delme 文件删后消失） |
| registry 健康 | `exec … wget -qO- http://p2pd.p2pc-soak.svc.cluster.local:12346/health`（须含 `relay_pool`） |

判读口径（对齐 V6-FLEET-ROLLOUT soak 闸门）：

- 双端 `audit --verify` 持续 `ok=true`；
- 事件流无 P0/P1（崩溃/restart 循环/数据不一致）——P2 观察项按 issue 跟踪（当前：p2p#170，审计尾部撕裂；#164/#167 已修复关闭）；
- `sync_scan` 计数与 `churn.log` 节奏吻合、双端根目录收敛；
- registry 或 pod 重启后下一周期自愈（重注册/重同步）。

## 换版本 / 清理

- 换 soak 目标版本：改三个 YAML 里的镜像 tag → `kubectl apply`（设备表/索引/审计随 PVC 保留，跨版本升级本身也是 soak 观察项）。
- **audit.log 尾部撕裂修复口径**（2026-12-24 实踩，见 p2p#170）：`verify.ok=false` 且 `reason=记录 JSON 非法、first_broken_id` 为最后一行时 = 尾部撕裂（存储层 NUL 尾）——先 `cp /data/audit.log /data/audit.log.torn-<ts>` 留证，再 `truncate -s $(tr -d '\0' < /data/audit.log | wc -c) /data/audit.log` 截到最后一完整行，verify 复 `ok=true` 后自动续链；链中破坏（非尾行）不得用此法。
- 全部清理：`kubectl delete ns p2pc-soak`（含 PVC/PV）。

## 当前部署事实（2026-12-25 换血后）

- 版本 **v0.48.0**（#167 身份生命周期修复；窗口自发布日重算 2 周）；folder_id `b082a57c1c1f8baf685cdcc2875958f5`；双端互信（`9c924ad0…` ↔ `f57a9669…`）跨版本保留、`wire_version=6`/`sv2` 不变。
- 换血前 v0.47.1 基线：v0.46.0 的 ~87% 周期假失败已消失（#164 实证）；另发现 B 端 audit 尾部撕裂（#170，已修复续链）与 churn 并发写下偶发 `hash_mismatch`（提供方 TOCTOU 检出，协议正确 fail-closed、次周期自愈，属预期扰动检测）。
