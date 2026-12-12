#!/bin/bash
# 单次传输试验：$1=变体(s1|base) $2=发送侧 netns $3=接收侧 netns $4=试验标签
#
# 隔离纪律（第二轮补的坑）：
#   ① 每轮用**全新节点密钥**（--key <ns>-<tag>.key）⇒ 跨轮不复用节点身份，
#      避免上一轮会话/公告被本轮 resolve 命中（实测出现过"文件早于配对出现"）；
#   ② 每轮**重启注册中心**⇒ 清空中继等待槽与公告表，跨轮不串台；
#   ③ 首字节判据取**接收侧 传输进度 首条日志**（got≥1MB），不用目录轮询
#      （轮询会被"预分配/残留文件"误判）。
set -uo pipefail
VARIANT=$1; SENDER=$2; RECV=$3; TAG=$4
BIN=/lab/bin/$VARIANT/p2pc
REG=http://10.88.0.2:12346
STAMP=$(date +%s%N)
D=/lab/out/$TAG
rm -rf "$D"; mkdir -p "$D/out"
: >"$D/send.log"; : >"$D/recv.log"

# 重启注册中心（清中继等待槽 + 公告）
pkill -f '/lab/bin/.*/p2pd' 2>/dev/null || true
sleep 0.5
ip netns exec reg /lab/bin/$VARIANT/p2pd >"$D/p2pd.log" 2>&1 &
sleep 1

ip netns exec "$SENDER" "$BIN" send /lab/data/test.bin --registry "$REG" --json \
  --key "/lab/keys/$SENDER-$TAG.key" >"$D/send.json" 2>"$D/send.log" &
SPID=$!

CODE=""; T_CODE=""
for _ in $(seq 1 300); do
  CODE=$(grep -o '"code":"[^"]*"' "$D/send.json" 2>/dev/null | head -1 | cut -d'"' -f4)
  if [ -n "$CODE" ]; then T_CODE=$(date +%s.%N); break; fi
  sleep 0.05
done
if [ -z "$CODE" ]; then
  echo "{\"error\":\"no_code\"}" >"$D/result.json"
  echo "TRIAL_FAIL $TAG: 发送侧未产出口令"
  kill $SPID 2>/dev/null
  exit 1
fi

ip netns exec "$RECV" "$BIN" recv "$CODE" --registry "$REG" --out "$D/out" --yes --json \
  --key "/lab/keys/$RECV-$TAG.key" >"$D/recv.json" 2>"$D/recv.log" &
RPID=$!

T_DONE=""
for _ in $(seq 1 3000); do
  if ! kill -0 $RPID 2>/dev/null; then T_DONE=$(date +%s.%N); break; fi
  sleep 0.02
done
[ -z "$T_DONE" ] && T_DONE=$(date +%s.%N)
wait $SPID 2>/dev/null
wait $RPID 2>/dev/null
sha256sum /lab/data/test.bin "$D/out"/* >"$D/sha256.txt" 2>/dev/null

cat >"$D/result.json" <<EOF
{"tag":"$TAG","variant":"$VARIANT","sender":"$SENDER","recv":"$RECV","code":"$CODE",
 "t_code":"$T_CODE","t_done":"$T_DONE","dir":"$D"}
EOF
echo "TRIAL_OK $TAG code=$CODE"
