package client

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/oekit/pkg/httpjson"
	"net/http"
	"strconv"
	"time"

	"github.com/oekit/core/version"
	"github.com/pigeonbox/p2p/internal/registry"
)

// registryAPI 节点身份生命周期：注册→公告→解析→注销。
// p2pc 是完整节点客户端的参考实现——与 core federation 域服务同一套契约。
type registryAPI struct {
	base string
	http *http.Client
}

func newRegistryAPI(base string) *registryAPI {
	// 429 Retry-After 捕获(httpjson 单源):ctx 带 sink 时把服务端建议
	// 回写给 retry.DelayHint;无 sink 时透传零开销(响应体不改写)。
	// Base 留 nil 维持缺省 http.DefaultTransport（PB_P2P_PROXY 未设置时行为
	// 逐字不变）；设置代理时走封装 Transport（R1.4）。注意不能直接把
	// typed-nil *http.Transport 塞进接口字段（nil 判断会失效）。
	rt := httpjson.RetryAfterTransport{}
	if tr := httpTransportForProxy(); tr != nil {
		rt.Base = tr
	}
	return &registryAPI{base: trimRight(base), http: &http.Client{
		Timeout:   10 * time.Second,
		Transport: rt,
	}}
}

func trimRight(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}

type nodeIdentity struct {
	id   string
	priv ed25519.PrivateKey
}

func newNodeIdentity(keyPath string) (*nodeIdentity, error) {
	priv, err := loadOrCreateNodeKey(keyPath)
	if err != nil {
		return nil, err
	}
	return &nodeIdentity{id: hex.EncodeToString(priv.Public().(ed25519.PublicKey)), priv: priv}, nil
}

func (n *nodeIdentity) sign(payload []byte) string {
	return base64.StdEncoding.EncodeToString(ed25519.Sign(n.priv, payload))
}

// register 注册节点租约（url 为占位——直传不经 url 字段，取件方走打洞/中继）。
func (r *registryAPI) register(ctx context.Context, n *nodeIdentity, name string, ttl time.Duration) error {
	// version 参与签名 payload——body 与 BuildPayload 必须同源(不同源即 401)
	ver := "p2pc/" + version.Version // kit/version,-ldflags 注入(镜像构建);裸 go build 为 dev
	body := map[string]any{
		"node_id": n.id, "url": "http://direct.invalid", "name": name, "version": ver,
		"caps": []string{"direct"}, "ttl_seconds": int64(ttl / time.Second),
		"nonce": "p2pc-" + strconv.FormatInt(time.Now().UnixNano(), 36), "ts": time.Now().Unix(),
	}
	body["ts"] = time.Now().Unix()
	payload := registry.BuildPayload(n.id, "http://direct.invalid", name, ver,
		"direct", fmt.Sprint(int64(ttl/time.Second)), body["nonce"].(string), fmt.Sprint(body["ts"].(int64)),
		"0", "", "") // 不带名录字段=仅续租（保留既有名录状态）
	body["sig"] = n.sign(payload)
	return r.do(ctx, http.MethodPost, "/v1/nodes/register", body, nil)
}

// announce 宣告口令路由（code 原样含连字符；哈希在服务端约定一侧计算）。
func (r *registryAPI) announce(ctx context.Context, n *nodeIdentity, code string, expires time.Time) error {
	hash := registry.CodeHash(code)
	ts := time.Now().Unix()
	body := map[string]any{
		"node_id": n.id, "code_hash": hash, "expires_at": expires.Unix(),
		"size_hint": 0, "ts": ts,
	}
	body["sig"] = n.sign(registry.BuildPayload(n.id, hash, fmt.Sprint(expires.Unix()), "0", fmt.Sprint(ts)))
	return r.do(ctx, http.MethodPost, "/v1/announces", body, nil)
}

// telemetry 会话建立结果遥测上报(p2p#51 直连率：补分桶与耗时)。
// 签名负载单源 registry.BuildTelemetryPayload(v2);path/reason/net 只传白名单
// 枚举(脱敏:无地址、无错误原文),dur_ms 只传耗时数字。
func (r *registryAPI) telemetry(ctx context.Context, n *nodeIdentity, kind, path, reason, net string, durMS int64) error {
	ts := time.Now().Unix()
	body := map[string]any{
		"node_id": n.id, "kind": kind, "path": path, "reason": reason,
		"net": net, "dur_ms": durMS,
		"ts": ts, "sig": n.sign(registry.BuildTelemetryPayload(n.id, kind, path, reason, net, durMS, ts)),
	}
	return r.do(ctx, http.MethodPost, "/v1/telemetry/session", body, nil)
}

// resolve 解析口令→源节点（接收方用于身份钉定）。
func (r *registryAPI) resolve(ctx context.Context, code string) (nodeID string, err error) {
	hash := registry.CodeHash(code)
	var out struct {
		NodeID string `json:"node_id"`
		URL    string `json:"url"`
	}
	if err := r.do(ctx, http.MethodGet, "/v1/resolve/"+hash, nil, &out); err != nil {
		return "", err
	}
	// 2xx + JSON 能解出来 ≠ 报文语义成立:反代/catch-all 网关常回 {} 或缺
	// 字段。node_id 缺失/形态非法必须当失败,否则 Receive 的 HRW failover 链
	// 被第一个「200 但没 node_id」的端点静默截断(err==nil 即认准,不顺延、
	// 不进重试窗口),且 expectedPeer="" 把报文非法误报成身份核对失败(p2p#41)。
	// 校验与身份模型同源(registry.ParseNodeID:node_id = Ed25519 公钥 hex),
	// 归属 resolve ⇒ resolveRetry 重试与 Receive 顺延两条路都自动受益。
	if _, err := registry.ParseNodeID(out.NodeID); err != nil {
		return "", fmt.Errorf("解析响应缺少合法 node_id: %q: %w", out.NodeID, err)
	}
	return out.NodeID, nil
}

// deregister 注销（best-effort）。
func (r *registryAPI) deregister(ctx context.Context, n *nodeIdentity) {
	body := map[string]any{"node_id": n.id, "ts": time.Now().Unix()}
	body["sig"] = n.sign(registry.BuildPayload(n.id, fmt.Sprint(body["ts"].(int64))))
	_ = r.do(ctx, http.MethodDelete, "/v1/nodes/"+n.id, body, nil)
}

// do 发一次 HTTP+JSON 调用（走 **oekit/pkg/httpjson**：ctx 感知构造请求 →
// 限容读体 → 状态码检查（错误体 rune 安全截断）→ JSON 解码，单源纪律）。
//
// ⚠️ 状态码判定从「精确等于期望码」放宽为「2xx 即成功」（httpjson 口径）——
// 本仓调用的注册中心端点恒回 200 ⇒ 无实际差异。
//
// ⚠️ doRaw（配对流程）**不走本函数**：它要原始状态码 + 报文（404/409 映射、
// 错误文案带报文），与 httpjson 的语义不同 ⇒ 保持原样。
func (r *registryAPI) do(ctx context.Context, method, path string, body any, out any) error {
	var payload []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = b
	}
	req := httpjson.Request{
		Method: method,
		URL:    r.base + path,
		Body:   payload,
		Header: func(h http.Header) {
			if payload != nil {
				h.Set("Content-Type", "application/json")
			}
		},
	}
	// out 为 nil 时响应体仍需被消费（httpjson 走 Unmarshal，out=nil 会报
	// "json: Unmarshal(nil)"）⇒ 用 RawMessage 承接丢弃。
	target := out
	if target == nil {
		var discard json.RawMessage
		target = &discard
	}
	if err := httpjson.DoJSON(ctx, r.http, req, target); err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	return nil
}
