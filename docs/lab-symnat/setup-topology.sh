#!/bin/bash
# 对称 NAT 实验台拓扑（幂等重建）
#
#   pub(L2 br0 10.88.0.0/24, 网关=容器 root ns 10.88.0.1)
#     ├─ reg  10.88.0.2   注册中心 + UDP 反射器 + 中继
#     ├─ nata 10.88.0.11  对称 NAT 网关 A ── 10.77.0.0/24 ── pa(10.77.0.2)
#     ├─ natb 10.88.0.12  对称 NAT 网关 B ── 10.79.0.0/24 ── pb(10.79.0.2)
#     ├─ ca   10.88.0.21  对照组（无 NAT）
#     └─ cb   10.88.0.22  对照组（无 NAT）
#
# 对称 NAT 语义（关键判据）：
#   ① 映射随目的地变化：到注册中心用 401xx/402xx 段，到对端用 403xx 段（每网关独立）；
#   ② 外部不可主动连入：入站到网关自身外部 IP 的端口一律 INPUT DROP（无 DNAT 规则）；
#   ③ FORWARD 只放行 出站新连接 + 入站 ESTABLISHED 回程 ⇒ 对端探针打不进来。
# ⇒ 双方打洞必然失败 ⇒ 必落中继（S1 的最坏场景）。
set -euo pipefail

NS="reg pa pb nata natb ca cb"
for ns in $NS; do ip netns del "$ns" 2>/dev/null || true; done
for l in br0 vpub-reg vpub-na vpub-nb vpub-ca vpub-cb vna-int vnb-int; do ip link del "$l" 2>/dev/null || true; done

# ---------- 公共网段 ----------
ip link add br0 type bridge
ip addr add 10.88.0.1/24 dev br0
ip link set br0 up

mk_peer_on_pub() { # $1=ns $2=ip
  ip netns add "$1"
  ip link add "vpub-$1" type veth peer name "v$1-0"
  ip link set "v$1-0" netns "$1"
  ip link set "vpub-$1" master br0
  ip link set "vpub-$1" up
  ip netns exec "$1" ip addr add "$2/24" dev "v$1-0"
  ip netns exec "$1" ip link set "v$1-0" up
  ip netns exec "$1" ip link set lo up
}
mk_peer_on_pub reg 10.88.0.2
mk_peer_on_pub ca  10.88.0.21
mk_peer_on_pub cb  10.88.0.22

mk_nat() { # $1=gw ns $2=pub ip $3=int ip $4=int netns $5=peer ip
  local gw=$1 pubip=$2 intip=$3 peer=$4 peerip=$5
  ip netns add "$gw"
  ip link add "vpub-$gw" type veth peer name "v$gw-0"
  ip link set "v$gw-0" netns "$gw"
  ip link set "vpub-$gw" master br0
  ip link set "vpub-$gw" up
  ip netns exec "$gw" ip addr add "$pubip/24" dev "v$gw-0"
  ip netns exec "$gw" ip link set "v$gw-0" up
  ip netns exec "$gw" ip link set lo up
  ip netns exec "$gw" sysctl -qw net.ipv4.ip_forward=1

  ip netns add "$peer"
  ip link add "v$gw-int" type veth peer name "v$peer-0"
  ip link set "v$peer-0" netns "$peer"
  ip link set "v$gw-int" netns "$gw"
  ip netns exec "$gw" ip addr add "$intip/24" dev "v$gw-int"
  ip netns exec "$gw" ip link set "v$gw-int" up
  ip netns exec "$peer" ip addr add "$peerip/24" dev "v$peer-0"
  ip netns exec "$peer" ip link set "v$peer-0" up
  ip netns exec "$peer" ip link set lo up
  ip netns exec "$peer" ip route add default via "$intip"

  # 防火墙：外部不可主动连入（②③）
  ip netns exec "$gw" iptables -P INPUT DROP
  ip netns exec "$gw" iptables -A INPUT -i lo -j ACCEPT
  ip netns exec "$gw" iptables -A INPUT -i "v$gw-int" -j ACCEPT
  ip netns exec "$gw" iptables -A INPUT -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
  ip netns exec "$gw" iptables -P FORWARD DROP
  ip netns exec "$gw" iptables -A FORWARD -i "v$gw-int" -o "v$gw-0" -j ACCEPT
  ip netns exec "$gw" iptables -A FORWARD -i "v$gw-0" -o "v$gw-int" -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
  # SNAT：映射随目的地分段（①）
  ip netns exec "$gw" iptables -t nat -A POSTROUTING -s "$peerip" -d 10.88.0.2 -p tcp --dport 12346 -j SNAT --to-source "$pubip:40101-40120"
  ip netns exec "$gw" iptables -t nat -A POSTROUTING -s "$peerip" -d 10.88.0.2 -p udp --dport 12346 -j SNAT --to-source "$pubip:40201-40220"
  ip netns exec "$gw" iptables -t nat -A POSTROUTING -s "$peerip" -p tcp -j SNAT --to-source "$pubip:40301-40320"
  ip netns exec "$gw" iptables -t nat -A POSTROUTING -s "$peerip" -p udp -j SNAT --to-source "$pubip:40401-40420"
}
mk_nat nata 10.88.0.11 10.77.0.1 pa 10.77.0.2
mk_nat natb 10.88.0.12 10.79.0.1 pb 10.79.0.2

# 对照组：同网段直连（默认路由走网关）
for n in ca cb; do ip netns exec $n ip route add default via 10.88.0.1; done

# 注册中心（reg netns）：HTTP/WS 12346 + UDP 反射器 + 中继 12347
pkill -f '/lab/bin/s1/p2pd' 2>/dev/null || true
sleep 0.3
ip netns exec reg /lab/bin/s1/p2pd >/lab/out/p2pd.log 2>&1 &
echo $! >/lab/out/p2pd.pid
sleep 1
ip netns exec reg sh -c 'ss -lntup | head -10'
echo "TOPOLOGY_READY"
