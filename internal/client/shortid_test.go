package client

import (
	"strings"
	"testing"
)

// TestShortNodeIDVectors 形态锁：固定 node_id ⇒ 固定短串（向量手工验算过：
// "01234567" 加权和 106 mod 37 = 32 → 'W'；"deadbeef" 加权和 398 mod 37 = 28 → 'S'）。
// 算法任何漂移（权重表/字符表/截断长度）在此红。
func TestShortNodeIDVectors(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "01234567W"},
		{"deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef", "deadbeefS"},
		{"", ""}, // 空输入直通
	}
	for _, c := range cases {
		if got := ShortNodeID(c.in); got != c.want {
			t.Errorf("ShortNodeID(%q…) = %q, 期望 %q", c.in[:min(len(c.in), 12)], got, c.want)
		}
	}
}

// TestShortNodeIDDeterministic 两端一致性判据（p2p#90 验收）：同一 node_id
// 任意次调用同一短串——CLI 屏显与网页事件字段（服务端同函数下发）逐字一致。
func TestShortNodeIDDeterministic(t *testing.T) {
	id := "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"
	first := ShortNodeID(id)
	if first == "" {
		t.Fatal("非空 node_id 不应得到空短串")
	}
	for i := 0; i < 100; i++ {
		if got := ShortNodeID(id); got != first {
			t.Fatalf("第 %d 次调用漂移: %q vs %q", i, got, first)
		}
	}
	// 形态：body 8 位 + 校验位 = 9 字符；body 与原 id 前 8 位逐字相同
	if len(first) != 9 {
		t.Fatalf("短串应为 9 字符(8+校验位), 实得 %d: %q", len(first), first)
	}
	if first[:8] != id[:8] {
		t.Fatalf("body 应为 node_id 前 8 位: %q vs %q", first[:8], id[:8])
	}
}

// TestShortNodeIDBodySensitivity 校验位对 body（前 8 位）单字符变化敏感：
// body 任一位改变 ⇒ 短串必变（防「截断后校验位不跟着变」的假校验）。
// 8 位之后的变化不影响是 PrefixOnly 的设计语义，不在此判。
func TestShortNodeIDBodySensitivity(t *testing.T) {
	base := "0123456789abcdef"
	baseShort := ShortNodeID(base)
	for i := 0; i < 8; i++ {
		for _, c := range "23456789abcdef" {
			if c == rune(base[i]) {
				continue
			}
			mutated := base[:i] + string(c) + base[i+1:]
			if got := ShortNodeID(mutated); got == baseShort {
				t.Fatalf("第 %d 位 %q→%q 短串未变: %q", i, base[i], c, got)
			}
		}
	}
}

// TestShortNodeIDPrefixOnly 校验位只依赖展示 body（前8位）而非全 id：
// 同前缀不同尾部 ⇒ 同短串（展示层语义；防换人的完整 id 判据在 client.go 交叉核对）。
func TestShortNodeIDPrefixOnly(t *testing.T) {
	a := "01234567" + strings.Repeat("aa", 24)
	b := "01234567" + strings.Repeat("bb", 24)
	if ShortNodeID(a) != ShortNodeID(b) {
		t.Fatalf("同前缀应同短串: %q vs %q", ShortNodeID(a), ShortNodeID(b))
	}
	if ShortNodeID("01234567") != ShortNodeID(a) {
		t.Fatalf("≤8位输入应与同前缀长输入同串")
	}
}
