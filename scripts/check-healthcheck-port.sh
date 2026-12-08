#!/bin/bash
# Dockerfile 一致性门禁（p2p#76 / p2p#77）：
#   1) builder 阶段的 golang 镜像主次版本 >= go.mod 的 go 地板指令（防 GOTOOLCHAIN=local 构建必败）；
#   2) HEALTHCHECK 不得硬编码端口字面量，必须调用 /app/healthcheck.sh；
#   3) 构建期默认端口 PB_P2P_DEFAULT_PORT 与 configs/config.yaml server.port 一致；
#   4) EXPOSE 覆盖 HTTP/WS、UDP 反射器（与 server.port 同端口）及 TCP relay 端口，不宣告不存在的 12347/udp。
set -euo pipefail

cd "$(dirname "$0")/.."
DF="Dockerfile"
CFG="configs/config.yaml"
FAIL=0

chk() {
    local desc="$1"; shift
    if "$@"; then
        printf '  ✓ %s\n' "$desc"
    else
        printf '  ✗ %s\n' "$desc" >&2
        FAIL=1
    fi
}

gomod_go=$(awk '$1 == "go" { print $2; exit }' go.mod)
df_go=$(sed -n 's/^FROM[[:space:]][[:space:]]*golang:\([0-9][0-9]*\.[0-9][0-9]*\).*/\1/p' "$DF" | head -1)

cfg_port=$(awk '
    /^[[:space:]]*#/ { next }
    /^[[:space:]]*$/ { next }
    /^[^[:space:]]/ { in_server = ($1 == "server:"); next }
    in_server && $1 == "port:" { v = $2; gsub(/[^0-9]/, "", v); if (v != "") { print v; exit } }
' "$CFG")
arg_port=$(sed -n 's/^ARG PB_P2P_DEFAULT_PORT=\([0-9][0-9]*\).*/\1/p' "$DF" | head -1)
hc=$(awk '/^HEALTHCHECK/{flag=1} flag{print} flag && !/\\$/{exit}' "$DF")
expose_line=$(grep -E '^EXPOSE ' "$DF" | head -1 || true)

echo "── Dockerfile Go 地板与 HEALTHCHECK/EXPOSE 门禁"
chk "go.mod 有 go 指令（当前 ${gomod_go:-缺}）" test -n "$gomod_go"
chk "Dockerfile builder 有 golang:<ver>（当前 ${df_go:-缺}）" test -n "$df_go"
chk "Dockerfile golang:${df_go:-?} >= go.mod go ${gomod_go:-?}" bash -c '
    a="$1"; b="$2"
    IFS=. read -r am an _ <<< "$a"
    IFS=. read -r bm bn _ <<< "$b"
    an="${an:-0}"; bn="${bn:-0}"
    [ "$am" -gt "$bm" ] || { [ "$am" -eq "$bm" ] && [ "$an" -ge "$bn" ]; }
' _ "${df_go:-0.0}" "${gomod_go:-99.0}"
chk "configs/config.yaml 有 server.port（当前 ${cfg_port:-缺}）" test -n "$cfg_port"
chk "Dockerfile 有 ARG PB_P2P_DEFAULT_PORT（当前 ${arg_port:-缺}）" test -n "$arg_port"
chk "构建期默认端口 = 配置默认端口（${arg_port:-?} = ${cfg_port:-?}）" test "$arg_port" = "$cfg_port"
chk "HEALTHCHECK 调用 /app/healthcheck.sh" bash -c "printf '%s' \"\$1\" | grep -Fq '/app/healthcheck.sh'" _ "$hc"
chk "HEALTHCHECK 不硬编码 localhost:端口" bash -c "! printf '%s' \"\$1\" | grep -Eq 'localhost:[0-9]+'" _ "$hc"
chk "HEALTHCHECK 不硬编码 127.0.0.1:端口" bash -c "! printf '%s' \"\$1\" | grep -Eq '127\\.0\\.0\\.1:[0-9]+'" _ "$hc"
chk "healthcheck.sh 读取 PB_P2P_SERVER_PORT" grep -Fq 'PB_P2P_SERVER_PORT' healthcheck.sh
chk "EXPOSE 声明 UDP 反射器端口（与 PB_P2P_DEFAULT_PORT 一致）" bash -c "printf '%s' \"\$1\" | grep -Fq '\${PB_P2P_DEFAULT_PORT}/udp'" _ "$expose_line"
chk "EXPOSE 不声明不存在的 12347/udp" bash -c "! printf '%s' \"\$1\" | grep -Fq '12347/udp'" _ "$expose_line"

if [ "$FAIL" -ne 0 ]; then
    echo "✗ Dockerfile 门禁失败" >&2
    exit 1
fi
echo "✓ Dockerfile 门禁通过"
