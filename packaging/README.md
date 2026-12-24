# p2pc-web 部署模板（systemd / OpenWrt）

本目录提供 `p2pc-web` 作为局域网常驻服务运行的最小示例；**不是**官方
fnOS/FnDepot/OpenWrt 安装包（NAS 三端随包与 OpenWrt `.ipk/.apk` 打包仍由
`pigeonbox/pigeonbox` 发布列车统一管理，避免绕列车手改钉版）。

## systemd

```bash
sudo useradd --system --home /var/lib/p2pc-web --shell /usr/sbin/nologin p2pc
sudo install -d -o p2pc -g p2pc -m 0700 /var/lib/p2pc-web /etc/p2pc-web
sudo install -m 0644 packaging/systemd/p2pc-web.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now p2pc-web
```

- 令牌文件 `/etc/p2pc-web/token` 首次启动自动生成（0600）；无头部署用页面
  「输入令牌」或启动日志里的一次性配对码登录；长期令牌不写入启动日志/URL。
- 默认示例监听 `0.0.0.0:12348`，仅用于可信局域网；不需要局域网接入时改回
  `--addr 127.0.0.1:12348`。
- 上传暂存与下载分享落在 `--out` 目录下隐藏子目录 `.p2pcweb-tmp`（同盘、
  不占 `/tmp`；启动清理 24h 前陈旧暂存）。请确保 `--out` 所在卷空间充足。

## OpenWrt（procd）

把 Release 的 `p2pc-web-<arch>-unknown-linux-gnu` 放到 `/usr/bin/p2pc-web`：

```bash
install -m 0755 p2pc-web-aarch64-unknown-linux-gnu /usr/bin/p2pc-web
install -m 0755 packaging/openwrt/p2pc-web.init /etc/init.d/p2pc-web
install -m 0600 packaging/openwrt/p2pc-web.config /etc/config/p2pc-web
# 修改 /etc/config/p2pc-web：enabled=1、out 指向外挂盘（如 /mnt/sda1/p2pc-web）
/etc/init.d/p2pc-web enable && /etc/init.d/p2pc-web start
```

- 建议 `out` 指向外挂硬盘/U 盘，避免写路由器闪存；配置/设备表/同步计划随
  `--config-file` 所在位置持久化（NAS/路由器请放数据卷）。
- 需要登录时用页面「手机接入」二维码一次性登录（60s 用后即焚）。
