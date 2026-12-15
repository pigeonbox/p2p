package main

// LAN 轻接入（R1.2）：p2pc-web 以 --addr 非回环监听时，为手机/平板浏览器
// 生成一次性登录二维码提供地址推导。只推导「基址」（http://ip:port/），
// 不含任何凭据；真正的一次性码由 /api/login-code 每次铸造（60s、用后即焚）。

import (
	"net"
	"sort"
)

// isWildcardHost 监听地址是否为通配（0.0.0.0 / :: / 空）。
func isWildcardHost(h string) bool {
	return h == "" || h == "0.0.0.0" || h == "::"
}

// lanBaseURLs 返回手机可访问的基址（不含凭据）。
//   - 回环监听 → nil（手机不可达；路由层给可操作提示）
//   - 绑定到具体非回环 IP → 仅该 IP
//   - 通配监听 → 枚举网卡非回环 IPv4（私网优先、去重）
func (s *Server) lanBaseURLs() []string {
	if s.loopback {
		return nil
	}
	if !isWildcardHost(s.bindHost) {
		return []string{accessURL(s.bindHost, s.port)}
	}
	ips := lanIPv4s()
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		out = append(out, accessURL(ip.String(), s.port))
	}
	return out
}

// lanIPv4s 枚举本机可用局域网 IPv4（Up 且非回环网卡、非链路本地）。
func lanIPv4s() []net.IP {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var ips []net.IP
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			if ip4 := ipn.IP.To4(); ip4 != nil {
				ips = append(ips, ip4)
			}
		}
	}
	return sortLANIPv4s(ips)
}

// sortLANIPv4s 过滤（去回环/未指定/链路本地/组播）→ 去重 → 私网优先排序。
// 排序仅影响多网卡时二维码默认指向哪个地址：192.168/16 > 10/8 > 172.16/12 > 其他。
func sortLANIPv4s(in []net.IP) []net.IP {
	seen := make(map[string]bool, len(in))
	out := make([]net.IP, 0, len(in))
	for _, ip := range in {
		ip4 := ip.To4()
		if ip4 == nil || ip4.IsLoopback() || ip4.IsUnspecified() || ip4.IsLinkLocalUnicast() || ip4.IsMulticast() {
			continue
		}
		key := ip4.String()
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, ip4)
	}
	sort.SliceStable(out, func(i, j int) bool {
		return lanIPv4Rank(out[i]) < lanIPv4Rank(out[j])
	})
	return out
}

func lanIPv4Rank(ip net.IP) int {
	ip4 := ip.To4()
	if ip4 == nil {
		return 4
	}
	switch {
	case ip4[0] == 192 && ip4[1] == 168:
		return 0
	case ip4[0] == 10:
		return 1
	case ip4[0] == 172 && ip4[1] >= 16 && ip4[1] <= 31:
		return 2
	default:
		return 3
	}
}
