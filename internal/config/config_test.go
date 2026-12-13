package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
)

func TestSplitProxies(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{"", nil},
		{"10.0.0.0/8", []string{"10.0.0.0/8"}},
		{"10.0.0.0/8,172.16.0.0/12", []string{"10.0.0.0/8", "172.16.0.0/12"}},
		{" 10.0.0.0/8 , 172.16.0.0/12 ", []string{"10.0.0.0/8", "172.16.0.0/12"}},
		// YAML 列表经 GetString 的形态
		{"[10.0.0.0/8 172.16.0.0/12]", []string{"10.0.0.0/8", "172.16.0.0/12"}},
		{",,", nil},
	}
	for _, c := range cases {
		got := splitProxies(c.in)
		if len(got) != len(c.want) {
			t.Fatalf("splitProxies(%q)=%v, want %v", c.in, got, c.want)
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Fatalf("splitProxies(%q)=%v, want %v", c.in, got, c.want)
			}
		}
	}
}

func TestLoadUnknownKeyWarning(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	body := "server:\n  port: 12346\n  prot: 12345\n" // prot=拼写错误
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Warnings) == 0 {
		t.Fatal("拼写错误的键应产生告警")
	}
	found := false
	for _, w := range c.Warnings {
		if strings.Contains(w, "server.prot") {
			found = true
		}
	}
	if !found {
		t.Fatalf("告警应点名 server.prot: %v", c.Warnings)
	}
	if c.Server.Port != 12346 {
		t.Fatalf("合法键不受影响: %d", c.Server.Port)
	}
}

func TestLoadCapacityKeysReachStructs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	// 2026-10-09 前这两个键 defaults 有值但 Load 漏读(死配置)
	body := "registration:\n  max_nodes: 123\nannounce:\n  max_total: 456\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Registration.MaxNodes != 123 || c.Announce.MaxTotal != 456 {
		t.Fatalf("容量键未生效: max_nodes=%d max_total=%d", c.Registration.MaxNodes, c.Announce.MaxTotal)
	}
}

func TestTLSValidation(t *testing.T) {
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	c.Server.TLSCert = "/tmp/a.pem"
	if err := c.validate(); err == nil {
		t.Fatal("只配证书不配私钥应报错")
	}
	c.Server.TLSKey = "/tmp/a.key"
	if err := c.validate(); err != nil {
		t.Fatalf("成对配置应通过: %v", err)
	}
}

func TestRelayCapacityValidation(t *testing.T) {
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	c.Relay.Enabled = true
	c.Relay.MaxConnsPerIP = -1
	if err := c.validate(); err == nil {
		t.Fatal("负容量应报错")
	}
	c.Relay.MaxConnsPerIP = 0 // 0=用内置默认,合法
	c.Relay.WaitingTimeout = 45 * time.Second
	if err := c.validate(); err != nil {
		t.Fatalf("合法容量应通过: %v", err)
	}
}

// p2p#38 死配置判据(与 TestLoadCapacityKeysReachStructs 同形状):
// signaling.ping_period / write_wait 此前 defaults+knownKeys 都有,但结构体
// 无字段、Load 漏读 ⇒ 拼错键会告警、改这两个键却零告警且改了等于没改。
func TestLoadSignalingPingWriteWaitReachStructs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	body := "signaling:\n  ping_period: 3s\n  write_wait: 77s\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Signaling.PingPeriod != 3*time.Second || c.Signaling.WriteWait != 77*time.Second {
		t.Fatalf("ping/write_wait 未生效(死配置?): ping=%s write_wait=%s",
			c.Signaling.PingPeriod, c.Signaling.WriteWait)
	}
	if len(c.Warnings) != 0 {
		t.Fatalf("合法键不应产生告警: %v", c.Warnings)
	}
}

// p2p#38 不变量判据:启动期必须拒绝(PingPeriod ≥ IdleTimeout 会让读截止先于
// 首次 ping 触发 ⇒ 心跳永远来不及发,健康连接必然被空闲超时踢掉),不许静默放行。
func TestSignalingPingPeriodBelowIdleTimeoutRejected(t *testing.T) {
	defaults, err := Load("") // 20s/10s/idle 120s:存量默认必须仍通过
	if err != nil {
		t.Fatal(err)
	}
	if err := defaults.validate(); err != nil {
		t.Fatalf("默认参数必须通过校验: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
		wantOK bool
	}{
		{"ping 等于 idle(违例)", func(c *Config) { c.Signaling.PingPeriod = c.Signaling.IdleTimeout }, false},
		{"ping 大于 idle(违例)", func(c *Config) { c.Signaling.PingPeriod = c.Signaling.IdleTimeout + time.Second }, false},
		{"ping 为 0(Ticker panic 面)", func(c *Config) { c.Signaling.PingPeriod = 0 }, false},
		{"ping 为负(违例)", func(c *Config) { c.Signaling.PingPeriod = -time.Second }, false},
		{"write_wait 为 0(写截止立即到期)", func(c *Config) { c.Signaling.WriteWait = 0 }, false},
		{"ping 小于 idle(合法)", func(c *Config) { c.Signaling.PingPeriod = c.Signaling.IdleTimeout - time.Second }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := Load("")
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(c)
			err = c.validate()
			if tc.wantOK && err != nil {
				t.Fatalf("合法参数应通过: %v", err)
			}
			if !tc.wantOK {
				if err == nil {
					t.Fatal("违例参数必须被启动期拒绝(而非静默生效)")
				}
				if !strings.Contains(err.Error(), "signaling 时长参数非法") {
					t.Fatalf("报错应与其他 signaling 校验同款措辞,得到: %v", err)
				}
			}
		})
	}
}

// ---- 缺省三方对账(setDefaults ↔ knownKeys ↔ Config 结构体)----
//
// 三处任何一处漂移都会产生「死配置」:键登记了没人读(p2p#38 同款)、
// 或结构体字段有键没人登记(改配置文件会误告警)、或缺省没登记(读到零值)。

// snake 字段名 → 配置键段(MaxUnpairedPerIP → max_unpaired_per_ip;
// TLSCert → tls_cert——缩写词尾后接小写才切)。
func snake(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			if i > 0 {
				prev := s[i-1]
				nextLower := i+1 < len(s) && s[i+1] >= 'a' && s[i+1] <= 'z'
				if isLowerASCII(prev) || nextLower {
					b.WriteByte('_')
				}
			}
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func isLowerASCII(c byte) bool { return c >= 'a' && c <= 'z' }

// structLeafKeys 反射遍历 Config,产出叶子键全集(跳过 json:"-")。
func structLeafKeys() map[string]bool {
	leaves := map[string]bool{}
	var walk func(prefix string, ty reflect.Type)
	walk = func(prefix string, ty reflect.Type) {
		for i := 0; i < ty.NumField(); i++ {
			f := ty.Field(i)
			if f.Tag.Get("json") == "-" {
				continue
			}
			key := snake(f.Name)
			if prefix != "" {
				key = prefix + "." + key
			}
			// time.Duration 的 Kind 是 Int64,不会被误当嵌套结构
			if f.Type.Kind() == reflect.Struct {
				walk(key, f.Type)
			} else {
				leaves[key] = true
			}
		}
	}
	walk("", reflect.TypeOf(Config{}))
	return leaves
}

// TestSetDefaultsMatchKnownKeys setDefaults 注册的键必须与 knownKeys 集合
// 完全一致——缺省没登记 ⇒ 配置文件写它会误告警;knownKeys 没缺省 ⇒ 读到零值。
func TestSetDefaultsMatchKnownKeys(t *testing.T) {
	v := viper.New()
	setDefaults(v)
	def := map[string]bool{}
	for _, k := range v.AllKeys() {
		def[k] = true
	}
	for k := range def {
		if !knownKeys[k] {
			t.Errorf("缺省键 %q 未登记 knownKeys(配置文件写它会被误告警)", k)
		}
	}
	for k := range knownKeys {
		if !def[k] {
			t.Errorf("knownKeys 登记了 %q 但 setDefaults 无缺省(缺省读到零值)", k)
		}
	}
}

// TestStructFieldsMatchKnownKeys Config 结构体叶子键必须与 knownKeys 完全
// 一致——结构体有字段没键 ⇒ 改配置文件误告警;键有字段没 ⇒ 死配置(p2p#38)。
func TestStructFieldsMatchKnownKeys(t *testing.T) {
	leaves := structLeafKeys()
	for k := range leaves {
		if !knownKeys[k] {
			t.Errorf("结构体字段键 %q 未登记 knownKeys(配置文件写它会被误告警)", k)
		}
	}
	for k := range knownKeys {
		if !leaves[k] {
			t.Errorf("knownKeys 登记了 %q 但 Config 无对应字段(死配置,p2p#38 同款)", k)
		}
	}
}

// fullSentinelYAML 把 knownKeys 全集写成**非缺省的合法值**——任何一个键
// 经 Load 后叶子仍是缺省值,即该键「登记了但 Load 漏读」(2026-10-09
// max_nodes 同款死配置)。bool 缺省 true 的键取 false、缺省 false 的取 true。
const fullSentinelYAML = `
server:
  port: 12399
  read_timeout: 11s
  write_timeout: 31s
  idle_timeout: 121s
  behind_proxy: true
  trusted_proxies: "10.0.0.0/8"
  tls_cert: /tmp/p2p-test.pem
  tls_key: /tmp/p2p-test.key
registration:
  mode: token
  token: sekrit
  min_node_ttl: 6m
  max_node_ttl: 25h
  max_nodes: 5001
announce:
  max_per_node: 1001
  max_ttl: 169h
  max_total: 50001
admin:
  password: hunter2
log:
  level: debug
signaling:
  enabled: false
  session_ttl: 11m
  idle_timeout: 90s
  hello_timeout: 11s
  ping_period: 15s
  write_wait: 11s
  max_frame_bytes: 8192
  max_sessions_per_node: 9
  max_total_sessions: 1025
  max_unpaired_per_ip: 65
  unpaired_ttl: 6m
pairing:
  enabled: false
  code_ttl: 6m
  session_ttl: 11m
  code_len: 6
  max_per_node: 9
  max_total: 4097
relay:
  enabled: false
  port: 12348
  pool: ["r1.sentry:12348", "r2.sentry:12348"]
  mbps_per_channel: 11
  max_waiting: 1025
  max_conns_per_ip: 17
  waiting_timeout: 61s
  idle_timeout: 150s
  max_channel_lifetime: 31m
  max_active_channels: 1025
reflector:
  enabled: false
store:
  snapshot_path: /tmp/p2p-sentinel-snap.json
  snapshot_interval: 31s
metrics:
  strict: true
`

// leafLeaves 反射收集 Config 全部叶子(跳过 json:"-")→ 路径→值。
func leafLeaves(c *Config) map[string]any {
	out := map[string]any{}
	var walk func(prefix string, v reflect.Value)
	walk = func(prefix string, v reflect.Value) {
		ty := v.Type()
		for i := 0; i < ty.NumField(); i++ {
			f := ty.Field(i)
			if f.Tag.Get("json") == "-" {
				continue
			}
			key := snake(f.Name)
			if prefix != "" {
				key = prefix + "." + key
			}
			fv := v.Field(i)
			if fv.Kind() == reflect.Struct {
				walk(key, fv)
			} else {
				out[key] = fv.Interface()
			}
		}
	}
	walk("", reflect.ValueOf(*c))
	return out
}

// TestLoadReadsEveryKnownKey 全键哨兵:每个已知键都写成非缺省合法值,Load 后
// 逐叶子对比缺省加载结果——任何一个叶子仍等于缺省 ⇒ 该键被 Load 漏读。
func TestLoadReadsEveryKnownKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sentinel.yaml")
	if err := os.WriteFile(path, []byte(fullSentinelYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatalf("哨兵配置应通过校验: %v", err)
	}
	if len(got.Warnings) != 0 {
		t.Fatalf("哨兵配置不应有未识别键告警: %v", got.Warnings)
	}
	def, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	defLeaves := leafLeaves(def)
	gotLeaves := leafLeaves(got)
	if len(defLeaves) != len(gotLeaves) {
		t.Fatalf("叶子数漂移: 缺省 %d vs 哨兵 %d", len(defLeaves), len(gotLeaves))
	}
	var unchanged []string
	for k, dv := range defLeaves {
		gv, ok := gotLeaves[k]
		if !ok {
			unchanged = append(unchanged, k+"(哨兵缺失)")
			continue
		}
		if reflect.DeepEqual(dv, gv) {
			unchanged = append(unchanged, k)
		}
	}
	if len(unchanged) > 0 {
		t.Fatalf("以下键经 Load 后仍为缺省值(登记了但 Load 漏读,死配置): %v", unchanged)
	}
}

// TestLogLevelValidation log.level 必须闭集校验:非法值启动即拒(此前
// newLogger 静默回退 info ⇒ 拼错零告警);合法值归一(大小写/空白)后写回。
func TestLogLevelValidation(t *testing.T) {
	dir := t.TempDir()
	write := func(level string) string {
		p := filepath.Join(dir, "lvl.yaml")
		if err := os.WriteFile(p, []byte("log:\n  level: \""+level+"\"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, good := range []string{"debug", "info", "warn", "error", "DEBUG", " Info "} {
		if _, err := Load(write(good)); err != nil {
			t.Errorf("合法级别 %q 应通过: %v", good, err)
		}
	}
	// 归一后写回:DEBUG → debug(下游 newLogger 拿到规范值)
	c, err := Load(write("  DEBUG  "))
	if err != nil {
		t.Fatalf("大小写/空白归一后应通过: %v", err)
	}
	if c.Log.Level != "debug" {
		t.Errorf("归一失败: got %q, want %q", c.Log.Level, "debug")
	}
	// 空值回缺省 info
	c, err = Load(write(""))
	if err != nil {
		t.Fatalf("空值应回缺省: %v", err)
	}
	if c.Log.Level != "info" {
		t.Errorf("空值缺省失败: got %q, want %q", c.Log.Level, "info")
	}
	// 非法值必须报错且点名键
	_, err = Load(write("verbose"))
	if err == nil {
		t.Fatal("非法级别应启动拒绝(静默回退=拼错零告警)")
	}
	if !strings.Contains(err.Error(), "log.level") {
		t.Errorf("报错应点名 log.level: %v", err)
	}
}
