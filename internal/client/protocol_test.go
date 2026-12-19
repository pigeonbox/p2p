package client

import (
	"encoding/json"
	"strings"
	"testing"
)

// fakeExch 内存假身:回放对端版本帧,捕获本端帧。
type fakeExch struct {
	peer []byte
	sent []byte
}

func (f *fakeExch) send(p []byte) error   { f.sent = p; return nil }
func (f *fakeExch) recv() ([]byte, error) { return f.peer, nil }

func mustFrame(t *testing.T, v versionFrame) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// 本端出帧形态锁:v6 严格等值 ⇒ 只有 proto 一个字段,恒为 {"proto":6}。
// 升版时本断言须同步改(它就是「协商帧长什么样」的唯一真相)。
func TestNegotiateOutboundFrameForm(t *testing.T) {
	f := &fakeExch{peer: mustFrame(t, versionFrame{Proto: protoVersion})}
	if err := negotiateVersion(f); err != nil {
		t.Fatalf("同版协商失败: %v", err)
	}
	if got := string(f.sent); got != `{"proto":6}` {
		t.Fatalf("本端出帧形态漂移: got %s", got)
	}
}

// 同版必过——严格等值的正例。
func TestNegotiateSameVersion(t *testing.T) {
	if err := negotiateVersion(&fakeExch{peer: mustFrame(t, versionFrame{Proto: 6})}); err != nil {
		t.Fatalf("同版应通过: %v", err)
	}
}

// 异版一律可读拒绝(2026-11-30 删净版本兼容逻辑后的核心行为,延续到 v6):
//   - v5 = 上一版 wire ⇒ 必须被拒,且错误带升级指引;
//   - v4/v3 = 更旧存量 ⇒ 同样拒;
//   - v7 = 更高版本 ⇒ 同样拒(本端不降级,也不假装能讲);
//   - 带 floor 的帧 = 旧协议形态 ⇒ 只读 proto 判同异,floor 字段被忽略。
func TestNegotiateIncompatiblePeers(t *testing.T) {
	cases := []struct {
		name  string
		frame string
		ver   string // 错误须点名的对端版本
	}{
		{"v5 上一版", `{"proto":5}`, "对端 v5"},
		{"v5 带 floor(旧形态)", `{"proto":5,"floor":4}`, "对端 v5"},
		{"v4 存量端", `{"proto":4}`, "对端 v4"},
		{"v4 存量端带 floor 形态", `{"proto":4,"floor":4}`, "对端 v4"},
		{"v3 过旧", `{"proto":3}`, "对端 v3"},
		{"v7 更高版本", `{"proto":7}`, "对端 v7"},
		{"v6 但带 floor(旧形态)", `{"proto":6,"floor":5}`, ""}, // proto 同版 ⇒ 其实会过,见下
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := negotiateVersion(&fakeExch{peer: []byte(tc.frame)})
			if tc.ver == "" {
				// proto 同版:floor 是被忽略的未知字段,协商必须通过
				if err != nil {
					t.Fatalf("同版(忽略 floor)应通过: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("异版应报错却放行")
			}
			if !strings.Contains(err.Error(), "传输协议版本不兼容") {
				t.Fatalf("错误须可读(版本不兼容): %v", err)
			}
			if !strings.Contains(err.Error(), tc.ver) {
				t.Fatalf("错误未点名对端版本(缺 %q): %v", tc.ver, err)
			}
			if !strings.Contains(err.Error(), "github.com/pigeonbox/p2p/releases") {
				t.Fatalf("错误须带下载指引: %v", err)
			}
		})
	}
}

// v2 及以下(无协商帧)保持可读报错。
func TestNegotiateLegacyNoFrame(t *testing.T) {
	err := negotiateVersion(&fakeExch{peer: []byte(`{"hello":"world"}`)})
	if err == nil || !strings.Contains(err.Error(), "不支持协议协商") {
		t.Fatalf("err=%v", err)
	}
}

// checkVersion 纯函数:严格等值,双向文案都读得通(对端更旧指对端,
// 本端更旧指本端——「较旧的一端」在两个方向上都指向正确对象)。
func TestCheckVersionStrictEquality(t *testing.T) {
	cases := []struct {
		name    string
		local   int
		peer    int
		wantErr bool
		// wantMistaken 对端版本须出现在错误里
		wantMention string
	}{
		{"同版", 6, 6, false, ""},
		{"对端更旧(v5 上一版)", 6, 5, true, "本端 v6,对端 v5"},
		{"对端更旧(v4 存量)", 6, 4, true, "本端 v6,对端 v4"},
		{"对端更旧(v3)", 6, 3, true, "本端 v6,对端 v3"},
		{"本端更旧(未来 v7 对端)", 6, 7, true, "本端 v6,对端 v7"},
		{"v5 端看 v6(反向拒绝同样可读)", 5, 6, true, "本端 v5,对端 v6"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkVersion(tc.local, tc.peer)
			if tc.wantErr {
				if err == nil {
					t.Fatal("应报错却通过")
				}
				if !strings.Contains(err.Error(), tc.wantMention) {
					t.Fatalf("错误须点名双方版本(缺 %q): %v", tc.wantMention, err)
				}
				if !strings.Contains(err.Error(), "github.com/pigeonbox/p2p/releases") {
					t.Fatalf("错误须带下载指引: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("同版应通过: %v", err)
			}
		})
	}
}

// 负对照:把 checkVersion 改回「区间协商」(min + floor 下限)⇒ 本用例必须红。
// 它钉住「v5 起不再放行任何异版对端」这条硬切断,防止兼容逻辑被悄悄加回来。
func TestNoVersionCompatSneaksBack(t *testing.T) {
	if err := checkVersion(6, 5); err == nil {
		t.Fatal("v5 对端必须被拒——放行即说明版本兼容逻辑又被加回来了")
	}
	if err := checkVersion(6, 7); err == nil {
		t.Fatal("更高版本对端也必须被拒——本端不做降级、也不冒充能讲")
	}
	if err := checkVersion(5, 6); err == nil {
		t.Fatal("v5 端看 v6 也必须可读拒绝——严格等值双向成立")
	}
}
