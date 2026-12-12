# lab-symnat —— p2p 直传「对称 NAT」实验台

[复测报告](../SYMMETRIC-NAT-RETEST.md) 的可复现环境。用途：构造**双侧对称 NAT**拓扑，
实跑 `p2pc send` / `p2pc recv`，测量直连率、回退耗时与首字节延迟。

## 构成

| 文件 | 作用 |
|---|---|
| `Dockerfile` | debian-slim + iproute2/iptables/tcpdump；把两个 p2pc 变体放到 `/lab/bin/{s1,base}/` |
| `setup-topology.sh` | 建 netns 拓扑 + 对称 NAT 规则 + 启注册中心（幂等重建） |
| `trial.sh` | 跑一次传输（发送侧/接收侧可换 netns），产出 `result.json` + 两侧日志 + sha256 |
| `analyze.py` | 解析 slog 时间戳，算直连率/TTFB/S1 窗口/打洞→落中继 |

## 拓扑语义（对称 NAT 三条）

1. **映射随目的地变化**：到注册中心 `401xx/402xx` 段、到对端 `403xx/404xx` 段；
2. **外部不可主动连入**：网关 `INPUT` 策略 DROP、无 DNAT；
3. **只放行出站新连接 + 入站 `ESTABLISHED,RELATED` 回程**。

## 准备二进制

实验台需要两个 `p2pc` 变体（基线 / 被测），静态 linux/arm64：

```bash
cd <p2p 仓>
git worktree add ../p2p-base --detach v0.15.0
git worktree add ../p2p-s1   --detach origin/main
for v in base:0.15.0 s1:0.16.0; do
  d=${v%%:*}; ver=${v##*:}
  (cd ../p2p-$d && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
     go build -trimpath -ldflags "-X 'github.com/oekit/core/version.Version=$ver'" \
     -o p2pc ./cmd/p2pc)
  mkdir -p docs/lab-symnat/bin/$d && cp ../p2p-$d/p2pc docs/lab-symnat/bin/$d/
done
```

## 跑

```bash
docker build -t symnat-lab:1 docs/lab-symnat
docker run -d --privileged --name symnat symnat-lab:1 sleep infinity
docker cp docs/lab-symnat/setup-topology.sh symnat:/lab/
docker cp docs/lab-symnat/trial.sh symnat:/lab/
docker exec symnat bash /lab/setup-topology.sh
docker exec symnat bash /lab/trial.sh s1 pa pb clean-s1-1     # 对称 NAT：pa 在 NAT-A 后、pb 在 NAT-B 后
docker exec symnat bash /lab/trial.sh base pa pb clean-base-1  # 基线
docker exec symnat bash /lab/trial.sh s1 ca cb clean-ctrl-1    # 无 NAT 对照
docker cp symnat:/lab/out/. /tmp/lab-out/
python3 docs/lab-symnat/analyze.py /tmp/lab-out
```

## 隔离纪律（踩过的坑）

- **每轮用全新节点密钥**（`--key <ns>-<tag>.key`）：复用节点身份会让上一轮的会话/公告被本轮
  `resolve` 命中，出现「文件早于中继配对出现」的串台假象。
- **每轮重启注册中心**：清空中继等待槽与公告表。

## 已知缺口

无 IPv6、无 PCP/NAT-PMP/UPnP 应答器、网关丢弃全部入站（比真实端口受限锥形更严格）。
详见报告 §2.4。
