package registry

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/oekit/pkg/encoding"
)

// TestCodeHashMatchesHandwrittenSha256 判据：CodeHash 的输出必须与手写口径
// 逐字节一致（不是"看着一样"）。
//
// 收编动因（2026-12-11）：本仓与 core 仓的 codeHash 是**同一 wire 契约**——
// code_hash 的取值口径必须逐字节一致，否则 announce/resolve 对不上。
// 两仓各自手写 sha256.Sum256 + hex.EncodeToString，口径一致这件事靠
// "两处手写恰好一样"维持 ⇒ 任何一侧改口径，另一侧静默漂移 ⇒ wire 层错配。
// 收编到同一个上游原语后，口径一致由**同一实现**保证。
//
// 负对照：把 CodeHash 改成 base64 或截断 ⇒ 本用例红。
func TestCodeHashMatchesHandwrittenSha256(t *testing.T) {
	cases := []string{
		"",
		"1234567890",
		"ping-config-code-12345",
		"中文口令",
	}
	for _, code := range cases {
		sum := sha256.Sum256([]byte(code))
		want := hex.EncodeToString(sum[:])
		got := CodeHash(code)
		if got != want {
			t.Fatalf("CodeHash 与手写口径不等价：code=%q want=%s got=%s", code, want, got)
		}
		// 同时钉住它就是上游原语的输出（收编没走样）。
		if upstream := encoding.Sha256Hex([]byte(code)); got != upstream {
			t.Fatalf("CodeHash 未落到上游原语口径：code=%q upstream=%s got=%s", code, upstream, got)
		}
	}
}

// TestCodeHashCrossRepoContractLocked 判据：code_hash 的**具体取值**钉死。
//
// 为什么钉死具体值而不只比"与手写一致"：本函数是跨仓 wire 契约——core 仓
// app/federation 的 codeHash 必须产出**同一个值**。上面那条只保证"本仓与
// 手写一致"，钉不出"与 core 一致"（两仓不同仓，比不过去）。所以这里把
// 已知口令的期望摘要写死：任何一侧改口径（哪怕两边同时改成 base64），
// 这条判据都会红 ⇒ 跨仓错配在合并前就被拦住。
//
// 期望值由仓外工具独立算出（printf '1234567890' | shasum -a 256 ⇒
// c775e7b7…），与本仓实现无关 ⇒ 换实现也换不掉它。
func TestCodeHashCrossRepoContractLocked(t *testing.T) {
	const want = "c775e7b757ede630cd0aa1113bd102661ab38829ca52a6422ab782862f268646"
	if got := CodeHash("1234567890"); got != want {
		t.Fatalf("code_hash 跨仓契约值变了：got=%s want=%s（core 仓 federation 的 codeHash 必须同值）", got, want)
	}
}
