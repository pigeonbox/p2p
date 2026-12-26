package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/quic-go/quic-go"
	// 空导入仅为副作用：qlog 的 init() 会 qlogwriter.RegisterEventSchema(EventSchema)，
	// 少了它写出的 .qlog 里没有 event schema（v0.65 起 schema 走全局注册，不再逐次传参）。
	_ "github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"

	"github.com/pigeonbox/p2p/internal/wire"
)

// ---- 传输建立：打洞成功走 QUIC(打洞套接字),失败走中继 TCP ----

const quicALPN = "fcb-p2p/1"

// QUIC 保活常量(p2p#91 核查提取,值与历史字面量逐字一致)。
// 口径:KeepAlivePeriod 必须 < MaxIdleTimeout(quic-go 语义,否则 keepalive
// 永不触发,连接在 MaxIdleTimeout 处被自杀),且须落在常见 NAT UDP 映射
// 存活窗(30–120s)之内——15s 两侧都满足。断言见 quic_keepalive_test.go。
const (
	quicKeepAlivePeriod = 15 * time.Second
	quicMaxIdleTimeout  = 60 * time.Second
)

// xport 传输承载:控制流(握手/元数据/收尾) + 数据流工厂(v3 多流并行,
// 仅 QUIC 直传路径;中继单管道 open/accept 为 nil,数据全部走控制流)。
type xport struct {
	ctrl *wire.Conn
	// open/accept 打开/接受第 i 条数据流。数据流用独立派生密钥(data-seg<i>)
	// ——各流 AEAD 序号都从 0 起算,同密钥会跨流 nonce 重用。QUIC 的
	// AcceptStream 顺序与 OpenStreamSync 顺序一致(stream id 单调),两侧
	// 按同序号派生即配对。
	open   func(ctx context.Context, seg int) (*wire.Conn, error)
	accept func(ctx context.Context, seg int) (*wire.Conn, error)
	// syncOpenSeg/syncAcceptSeg 同步块并行段流工厂（v0.49，仅 QUIC 直传；中继为 nil）。
	// 与 transfer data-seg 各自独立派生命名空间（sync-seg-<i>），两侧同序号配对。
	// 同步相位里「拉方开、服务方收」且每相位对调，故两侧都具备开/收两种能力。
	syncOpenSeg   func(ctx context.Context, seg int) (*wire.Conn, error)
	syncAcceptSeg func(ctx context.Context, seg int) (*wire.Conn, error)
	// direct 是否 QUIC 直传(多流可用)。
	direct bool
	// peerClosed 对端关闭连接的信号(QUIC 两侧都接)。
	//
	// 为什么两侧都要(2026-10-28 实录修正)：QUIC 的 Transport.Close **不保证
	// 在途数据交付**——只关 socket 的话对端收不到 CONNECTION_CLOSE，感知不到
	// 「对端已拆」⇒ 发送侧拆得太早 ⇒ 末帧(final)在途丢失 ⇒ 对端
	// 「final 接收: timeout: no recent network activity」(CI 高载实测)。
	// ⇒ 拆传输时走 qc.CloseWithError(0) 发 CONNECTION_CLOSE(优雅关闭)，
	// 对端的 qc.Context() 立即 Done ⇒ 两侧都能感知。
	peerClosed <-chan struct{}
	cleanup    func()
}

// finish 收尾：**发送侧**等对端关闭(上限 2s)，接收侧直接拆。
//
// 等待方向跟着 v4 协议走(2026-10-28 实录修正)：v4 里 **final 由发送方发**
// (sendAll 末尾写 MsgFinal、recvAll 末尾读 MsgFinal —— wire.go 的帧注释
// 至今仍写着「接收方→发送方」，那是旧协议形态的遗留)。
//
//	· 发送侧：发完 final ⇒ 必须等对端**读完并拆**才能拆本端，否则末帧在途
//	  丢失 ⇒ 对端等 final 超时(60s)。
//	· 接收侧：读到 final 即证明末帧已落到对端 ⇒ 直接拆。
//
// ⚠️ 旧实现是「接收侧等、发送侧不等」——旧协议形态(final 由接收方发)留下的，
// 协议演进后没跟着改 ⇒ 同一根因反复复发三轮。
// ⚠️ 两侧都等会**互等**(发送侧等接收侧关、接收侧等发送侧关)⇒ 白等 2s/次。
func (x *xport) finish(isSender bool) {
	if isSender && x.peerClosed != nil {
		select {
		case <-x.peerClosed:
		case <-time.After(2 * time.Second):
		}
	}
	x.cleanup()
}

// segKeyLabel 第 i 条数据流的派生标签。
func segKeyLabel(i int) string { return "data-seg-" + strconv.Itoa(i) }

// syncSegKeyLabel 同步块并行段流（v0.49）的派生标签——与 transfer 数据流独立
// 命名空间，防未来同连接混用两种段流时密钥串线。
func syncSegKeyLabel(i int) string { return "sync-seg-" + strconv.Itoa(i) }

// relayToken 由会话密钥派生的中继信道凭据（无口令不可计算;窃取仅构成 DoS——
// 传输层首帧 AEAD 认证,攻击者产不出合法帧）。
func relayToken(session []byte) string {
	k := wire.DeriveKey(session, "relay")
	return hex.EncodeToString(k[:])
}

// sessionCert 生成会话级临时自签证书（P-256,2h 有效;指纹经 PAKE 加密信道
// 交换,QUIC 握手双向按指纹钉定——无指纹者握手必败）。
func sessionCert() (tls.Certificate, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	tmpl := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "fcb-p2p-session"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	fpBytes := sha256.Sum256(der)
	fp := hex.EncodeToString(fpBytes[:])
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, fp, nil
}

// verifyFP 证书指纹钉定校验器（替代链式校验——只认 PAKE 加密信道里
// 交换过的那张证书,信任锚=口令本身）。
func verifyFP(want string) func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
	return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return fmt.Errorf("对端未出示证书")
		}
		sum := sha256.Sum256(rawCerts[0])
		if hex.EncodeToString(sum[:]) != want {
			return fmt.Errorf("对端证书指纹不匹配")
		}
		return nil
	}
}

// establishQUICBudget 在打洞成功的 UDP 套接字上建立 QUIC 传输。
// sender 作为服务端监听;receiver 拨号 punch 验证过的对端地址——直连路径
// 必须传 tgt.addr/punchTarget 实测收到探针的地址(p2p#33 根因①:旧调用点传
// peer.pickUDP 静态候选(UDPPublic→UDPMapped→UDPLAN 优先),可能选中从未验证
// 可达的地址,与本契约背离);升级通道例外:按 offer 协商族取候选
// (startUpgradeReceiver,族经信令对齐、无 punch 验证面)。
// 套接字交给 quic.Transport 后不得再用于原始读写(打洞循环须已停止——
// punchDual 返回前统一 quiesce 保证)。
// ctx 为预算父上下文:取消即中止 Accept/Dial——发送侧双族监听竞速(listenFirst)
// 的败者靠它及时收摊,不等满预算。
// ⚠️ 所有失败路径都已 tr.Close():quic-go 对**用户 conn** 的 Close=停读循环
// +读截止归零+不关 fd(升级/回退复用的前提,由 TestTransportCloseRestoresRawConn
// 钉住上游行为;上游语义若变该用例先红,再改走同端口换新套接字)。
// 返回控制流 + 数据流工厂(v3 多流)与清理函数。
//
// ⚠️ 预算必须由调用方**显式**给出,且发送侧与拨号侧**必须同源同值**
// （见 Client.quicOpBudget 与 p2p#20）⇒ 这里**不再提供**带默认预算的包装,
// 免得某侧悄悄拿到另一个硬编码值 ⇒ 两侧窗口不同步 ⇒ 拨号方在差值 Δ 内拨不通。
// （形态为包级函数变量：判据用例可按角色注入「快路径建立失败」来对称化
// 两侧行为——quic-go 服务端 Accept 只收完成握手的连接、握手失败被吞
// ⇒ 坏指纹构造不出「两侧同时落回退」。生产恒为下方实现。）
var establishQUICBudget = func(ctx context.Context, sock *net.UDPConn, session []byte, cert tls.Certificate, peerFP string, remote *net.UDPAddr, isSender bool, budget time.Duration, log *slog.Logger) (*xport, error) {
	// 阶段时间线（p2p#23 根因追踪面）：打洞→QUIC 交接此前零日志，CI 上
	// 「no recent network activity」只能靠秒数反推；三条打点给出
	// 角色/预算/握手耗时，flake 复现时日志即可定位 Δ 消耗环节。
	started := time.Now()
	role := "receiver-dial"
	if isSender {
		role = "sender-listen"
	}
	log.Info("quic 交接开始", "role", role, "budget", budget.String())
	tlsBase := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{quicALPN},
	}
	if isSender {
		tlsBase.ClientAuth = tls.RequireAnyClientCert
	} else {
		tlsBase.InsecureSkipVerify = true // 证书校验由指纹钉定承担
	}
	tlsBase.VerifyPeerCertificate = verifyFP(peerFP)
	qcfg := &quic.Config{
		MaxIdleTimeout: quicMaxIdleTimeout,
		// HandshakeIdleTimeout 随 budget 走（p2p#23 根因修复）：此前固定 10s——
		// 发送侧快打洞失败落入长打洞(PunchBudget 量级)时,接收侧 dial 在 10s
		// idle 处被 QUIC 内部超时杀掉("no recent network activity"),opCtx 预算
		// (PunchBudget+5s,p2p#20 对称化)根本没用上 ⇒ 预算怎么放宽都复发。
		// 抬到 budget+2s ⇒ dial 的死活由 opCtx 单一裁决,两侧预算对称化真正生效
		// (握手正常时亚秒完成,idle 上限只是兜底,抬高无代价)。
		HandshakeIdleTimeout: budget + 2*time.Second,
		KeepAlivePeriod:      quicKeepAlivePeriod,
		// 流控窗口(局域网 BDP 量级):高速直传的吞吐优化,给接收侧写盘抖动留缓冲。
		// ⚠️ 曾被误当"68MB/83.5s 定长墙"的修复——真根因是 punch 在 socket 上留的
		// 读截止未清就交接 QUIC(见 establish 的 SetReadDeadline(time.Time{})),
		// 截止一到双侧 QUIC 读循环饿死,冻结点=链路速度×打洞后剩余预算,与窗口无关。
		InitialStreamReceiveWindow:     32 << 20,
		MaxStreamReceiveWindow:         128 << 20,
		InitialConnectionReceiveWindow: 64 << 20,
		MaxConnectionReceiveWindow:     256 << 20,
	}
	if qlogDir := os.Getenv("PB_P2P_QLOG"); qlogDir != "" {
		_ = os.MkdirAll(qlogDir, 0o755)
		role := "server"
		if !isSender {
			role = "client"
		}
		qcfg.Tracer = func(_ context.Context, isClient bool, connID quic.ConnectionID) qlogwriter.Trace {
			f, _ := os.Create(filepath.Join(qlogDir, role+"-"+connID.String()+".qlog"))
			// quic-go v0.65 起 qlogwriter 不再逐次传 schema：QUIC 的 event schema 改为
			// 由 qlog 包 init() 里 qlogwriter.RegisterEventSchema 全局注册（见下方空导入）。
			return qlogwriter.NewConnectionFileSeq(f, isClient, connID)
		}
	}
	tr := &quic.Transport{Conn: sock}

	// 流方向: 发送方(QUIC 服务端)打开流并率先写 meta——QUIC 流在首字节
	// 上线前对端 AcceptStream 不会返回,故接收方以"收到 meta 帧"为准,
	// 不存在空等;错口令在首个 AEAD 帧解密处暴露。
	// 接受/拨号预算与打洞预算同量级:打洞结果不对称时(一侧直连一侧
	// 只能中继),快速失败让双方对齐到中继,避免 15s 级死等
	opCtx, opCancel := context.WithTimeout(ctx, budget)
	defer opCancel()
	var stream *quic.Stream
	var qc *quic.Conn
	if isSender {
		ln, err := tr.Listen(tlsBase, qcfg)
		if err != nil {
			_ = tr.Close()
			return nil, fmt.Errorf("quic 监听: %w", err)
		}
		log.Info("quic 监听就绪(等待对端拨号)", "budget", budget.String())
		qc, err = ln.Accept(opCtx)
		if err != nil {
			_ = tr.Close()
			// 父 ctx 主动取消(双族监听竞速败者收摊)不是故障,不打 Warn 噪声;
			// 真实超时/握手失败仍留时间线日志(CI flake 取证面)。
			if ctx.Err() == nil {
				log.Warn("quic 接受连接失败(对端未在预算内拨入)", "waited", time.Since(started).String(), "err", err)
			}
			return nil, fmt.Errorf("quic 接受连接: %w", err)
		}
		stream, err = qc.OpenStreamSync(opCtx)
		if err != nil {
			_ = tr.Close()
			return nil, fmt.Errorf("quic 打开流: %w", err)
		}
	} else {
		var err error
		qc, err = tr.Dial(opCtx, remote, tlsBase, qcfg)
		if err != nil {
			_ = tr.Close()
			if ctx.Err() == nil {
				log.Warn("quic 拨号失败(对端未在预算内监听/无响应)", "waited", time.Since(started).String(), "err", err)
			}
			return nil, fmt.Errorf("quic 拨号: %w", err)
		}
		stream, err = qc.AcceptStream(opCtx)
		if err != nil {
			_ = tr.Close()
			return nil, fmt.Errorf("quic 接受流: %w", err)
		}
	}
	ctrl, err := wire.New(stream, wire.DeriveKey(session, "data"), isSender)
	if err != nil {
		_ = tr.Close()
		return nil, err
	}
	x := &xport{ctrl: ctrl, direct: true, cleanup: func() {
		// 优雅关闭：先发 CONNECTION_CLOSE(让对端感知「对端已拆」)，再关 socket。
		// 只 tr.Close() 的话对端收不到 close 帧，感知不到 ⇒ 发送侧会以为
		// 对端还在等，末帧投递窗口被拖到 idle 超时。
		_ = qc.CloseWithError(0, "")
		_ = tr.Close()
	}}
	// 两侧都挂对端关闭信号(见 xport.peerClosed 的说明)。
	x.peerClosed = qc.Context().Done()
	log.Info("quic 交接完成", "role", role, "elapsed", time.Since(started).String())
	if isSender {
		x.open = func(ctx context.Context, seg int) (*wire.Conn, error) {
			st, err := qc.OpenStreamSync(ctx)
			if err != nil {
				return nil, fmt.Errorf("quic 打开数据流 seg%d: %w", seg, err)
			}
			return wire.New(st, wire.DeriveKey(session, segKeyLabel(seg)), true)
		}
	} else {
		x.accept = func(ctx context.Context, seg int) (*wire.Conn, error) {
			st, err := qc.AcceptStream(ctx)
			if err != nil {
				return nil, fmt.Errorf("quic 接受数据流 seg%d: %w", seg, err)
			}
			return wire.New(st, wire.DeriveKey(session, segKeyLabel(seg)), false)
		}
	}
	// v0.49 同步块并行段流：QUIC 直传两侧都可开/收（同步相位里拉方开、服务方
	// 收，发起方/响应方角色每相位对调）。段密钥独立命名空间；AEAD 方向标签
	// opener=true/acceptor=false（请求先行的方向约定），与 ctrl 同机制防 nonce 重用。
	x.syncOpenSeg = func(ctx context.Context, seg int) (*wire.Conn, error) {
		st, err := qc.OpenStreamSync(ctx)
		if err != nil {
			return nil, fmt.Errorf("quic 打开同步段流 seg%d: %w", seg, err)
		}
		return wire.New(st, wire.DeriveKey(session, syncSegKeyLabel(seg)), true)
	}
	x.syncAcceptSeg = func(ctx context.Context, seg int) (*wire.Conn, error) {
		st, err := qc.AcceptStream(ctx)
		if err != nil {
			return nil, fmt.Errorf("quic 接受同步段流 seg%d: %w", seg, err)
		}
		return wire.New(st, wire.DeriveKey(session, syncSegKeyLabel(seg)), false)
	}
	return x, nil
}

// establishRelay 经中继建立传输：TCP 接入 + 令牌配对 + AEAD 消息帧。
// 首帧即完成认证(无口令者产不出合法帧)。isSender 用于 AEAD 方向标签
// （nonce 空间分离，防跨方向 nonce 重用）。中继为单管道:数据全部走控制流。
func establishRelay(session []byte, relayAddr, token string, isSender bool) (*xport, error) {
	tcp, err := dialProxyTimeout("tcp", relayAddr, 10*time.Second)
	if err != nil {
		return nil, fmt.Errorf("中继接入: %w", err)
	}
	if _, err := tcp.Write([]byte("RELAY " + token + "\n")); err != nil {
		_ = tcp.Close()
		return nil, fmt.Errorf("中继令牌发送: %w", err)
	}
	ctrl, err := wire.New(tcp, wire.DeriveKey(session, "data"), isSender)
	if err != nil {
		_ = tcp.Close()
		return nil, err
	}
	return &xport{ctrl: ctrl, cleanup: func() { _ = tcp.Close() }}, nil
}

// establishRelayPool 按池序顺延接入（p2p#89 / Layer A2）：逐个尝试，
// 首个成功即返回；全部失败汇总末错。单元素池 = 与 establishRelay
// 单地址行为逐字一致（缺省即此形态）。已知边界沿现状：单次接入的
// 握手读无独立截止（拨号有 10s），挂死型中继会占住顺延——与单地址
// 版同风险，不因池扩大。
func establishRelayPool(session []byte, addrs []string, token string, isSender bool) (*xport, error) {
	if len(addrs) == 0 {
		return nil, fmt.Errorf("中继接入: 中继池为空(发现异常,见「中继地址发现」日志)")
	}
	var lastErr error
	for _, addr := range addrs {
		x, err := establishRelay(session, addr, token, isSender)
		if err == nil {
			return x, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("中继池全部失败(%d 个): %w", len(addrs), lastErr)
}
