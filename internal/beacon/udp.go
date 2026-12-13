package beacon

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"
)

// DefaultInterval 缺省广播节奏：配对是短时人机交互，3s 一发换秒级可见性
// （设计稿 §4；Syncthing 30–60s 是常驻发现的节奏，场景不同）。
const DefaultInterval = 3 * time.Second

// Broadcaster 亮码方发射器：配对窗口内周期广播，窗口外零发包。
type Broadcaster struct {
	port     int
	ann      Announce
	interval time.Duration

	conn *net.UDPConn
	// 目标：IPv4 广播 + 127.0.0.1 自环副本（同机双端/测试必达——广播环回
	// 各平台行为不一致，自环副本把它变成确定性）+ IPv6 组播（尽力而为，
	// 单接口失败不致命）。测试可经 targetOverride 改投单播。
	targets        []*net.UDPAddr
	targetOverride *net.UDPAddr
}

// NewBroadcaster 构造发射器（不发包；Run 才开始）。
func NewBroadcaster(port int, ann Announce, interval time.Duration) (*Broadcaster, error) {
	if interval <= 0 {
		interval = DefaultInterval
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return nil, fmt.Errorf("beacon: 发射套接字: %w", err)
	}
	b := &Broadcaster{port: port, ann: ann, interval: interval, conn: conn}
	if a, err := net.ResolveUDPAddr("udp4", fmt.Sprintf("255.255.255.255:%d", port)); err == nil {
		b.targets = append(b.targets, a)
	}
	b.targets = append(b.targets, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	return b, nil
}

// SendOnce 立即发一发（Run 内部节奏用；测试也用）。
func (b *Broadcaster) SendOnce() error {
	payload := Encode(b.ann)
	if b.targetOverride != nil {
		_, err := b.conn.WriteToUDP(payload, b.targetOverride)
		return err
	}
	var firstErr error
	for _, t := range b.targets {
		if _, err := b.conn.WriteToUDP(payload, t); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Run 周期发送直至 ctx 结束（结束即停，窗口外零发包语义由调用方控 ctx）。
func (b *Broadcaster) Run(ctx context.Context) {
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()
	_ = b.SendOnce() // 首发立即（人已亮码，别等一个周期）
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = b.SendOnce() // 发射失败（网卡抖动）下周期重试,不致命
		}
	}
}

// Close 释放套接字。
func (b *Broadcaster) Close() error { return b.conn.Close() }

// Listener 敲码方监听器：v4 wildcard + v6 组播（尽力而为）双套接字。
type Listener struct {
	port   int
	conns  []*net.UDPConn
	closed sync.Once
}

// NewListener 绑定监听端口。v6 组播加入失败不致命（纯 v4 环境常见），
// 全部套接字都失败才报错。
func NewListener(port int) (*Listener, error) {
	l := &Listener{port: port}
	v4, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: port})
	if err != nil {
		return nil, fmt.Errorf("beacon: 监听 udp4:%d: %w", port, err)
	}
	l.conns = append(l.conns, v4)
	// IPv6 组播（设计稿 ff12 段）：尽力而为——组播组/接口选择各平台差异大，
	// 失败降级纯 v4（LAN 主流是 v4；v6-only 网为已知边界，见设计稿 §9）。
	if group := net.ParseIP("ff12::5fcb"); group != nil {
		if c6, err := net.ListenMulticastUDP("udp6", nil, &net.UDPAddr{IP: group, Port: port}); err == nil {
			l.conns = append(l.conns, c6)
		}
	}
	return l, nil
}

// Wait 等第一条通过 filter 的公告；ctx 超时/取消即停。filter=nil 表示全收。
func (l *Listener) Wait(ctx context.Context, filter func(Announce) bool) (Announce, error) {
	var zero Announce
	buf := make([]byte, 1024)
	// 每次读都随 ctx 收尾：套接字设读截止轮询（UDP 读不带 ctx）。
	for {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		default:
		}
		for _, c := range l.conns {
			_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			n, src, err := c.ReadFromUDP(buf)
			if err != nil {
				continue // 超时/瞬时错：回到循环查 ctx
			}
			a, err := ParseLine(buf[:n])
			if err != nil {
				continue // 垃圾包静默丢（LAN 上任何主机都能发）
			}
			a.SrcIP = src.IP // 拨入地址唯一来源（载荷不带地址，见 Announce.SrcIP）
			if filter != nil && !filter(a) {
				continue
			}
			return a, nil
		}
	}
}

// Close 关闭全部套接字。
func (l *Listener) Close() error {
	l.closed.Do(func() {
		for _, c := range l.conns {
			_ = c.Close()
		}
	})
	return nil
}
