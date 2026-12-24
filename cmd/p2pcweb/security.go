package main

// 网页模式统一安全响应头（学 Aellus middleware.go：CSP 纵深防御 + 禁嗅探 +
// 禁 iframe 嵌套 + 不泄漏 Referer）。内嵌页面使用内联脚本/样式（unsafe-inline），
// 但禁止外域脚本/图片/字体/连接；frame-src 'self' 供 PDF 预览 iframe。
import "net/http"

const webContentSecurityPolicy = "default-src 'self'; " +
	"script-src 'self' 'unsafe-inline'; " +
	"style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data: blob:; " +
	"media-src 'self' blob:; " +
	"font-src 'self'; " +
	"connect-src 'self'; " +
	"frame-src 'self'; " +
	"frame-ancestors 'none'; " +
	"base-uri 'self'; " +
	"form-action 'self'; " +
	"object-src 'none'"

func applyWebSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Content-Security-Policy", webContentSecurityPolicy)
}

func withWebSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		applyWebSecurityHeaders(w)
		next.ServeHTTP(w, r)
	})
}
