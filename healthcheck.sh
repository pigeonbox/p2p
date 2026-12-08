#!/bin/sh
# 容器 HEALTHCHECK（p2p#77）：端口必须与 p2pd 实际监听端口一致。
#
# 端口解析顺序：
#   1. PB_P2P_HEALTH_PORT（显式覆盖）
#   2. PB_P2P_SERVER_PORT（p2pd 环境变量覆盖，优先级高于配置文件）
#   3. 配置文件 server.port（按 --config 旗标 > CONFIG_PATH > /app/configs/config.yaml）
#   4. PB_P2P_DEFAULT_PORT（Dockerfile 构建期默认，缺省 12346）
#
# 注意：不得在 HEALTHCHECK 里硬编码端口字面量——用户改端口后容器会永远 unhealthy。
set -u

PORT="${PB_P2P_HEALTH_PORT:-}"

if [ -z "$PORT" ] && [ -n "${PB_P2P_SERVER_PORT:-}" ]; then
    PORT="$PB_P2P_SERVER_PORT"
fi

if [ -z "$PORT" ]; then
    CFG_FILE=""
    if [ -r /proc/1/cmdline ]; then
        CFG_FILE=$(tr '\0' '\n' < /proc/1/cmdline 2>/dev/null | awk '
            $0 == "--config" || $0 == "-config" { next_is_cfg = 1; next }
            next_is_cfg { print; exit }
            /^--?config=/ { sub(/^--?config=/, ""); print; exit }
        ')
    fi
    if [ -z "$CFG_FILE" ] && [ -n "${CONFIG_PATH:-}" ]; then
        CFG_FILE="$CONFIG_PATH"
    fi
    if [ -z "$CFG_FILE" ] && [ -r /app/configs/config.yaml ]; then
        CFG_FILE="/app/configs/config.yaml"
    fi
    if [ -n "$CFG_FILE" ] && [ -r "$CFG_FILE" ]; then
        PORT=$(awk '
            /^[[:space:]]*#/ { next }
            /^[[:space:]]*$/ { next }
            /^[^[:space:]]/ { in_server = ($1 == "server:"); next }
            in_server && $1 == "port:" { v = $2; gsub(/[^0-9]/, "", v); if (v != "") { print v; exit } }
        ' "$CFG_FILE" 2>/dev/null || true)
    fi
fi

if [ -z "$PORT" ]; then
    PORT="${PB_P2P_DEFAULT_PORT:-12346}"
fi

case "$PORT" in
    ''|*[!0-9]*)
        echo "healthcheck: 端口非法: ${PORT:-<empty>}" >&2
        exit 1
        ;;
esac

# wget --spider 发 HEAD，/health 未注册 HEAD 恒 404 → 健康检查永不通过，须显式 GET
exec wget -q -O /dev/null "http://127.0.0.1:${PORT}/health" || exit 1
