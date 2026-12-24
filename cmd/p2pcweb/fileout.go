package main

// 文件输出头统一判定（学 Aellus fileout.go）：浏览器直下的单文件默认强制
// 附件 + octet-stream；只有白名单媒体扩展名在显式 inline 预览时允许内联，
// 且按扩展名硬编码 MIME（不信任系统 mime 表/文件内容），HTML/SVG/XML/JS 等
// 可携带脚本的类型永不内联，防存储型 XSS。

import (
	"net/http"
	"path/filepath"
	"strings"

	"github.com/oekit/pkg/pathx"
)

// 浏览器可安全内联预览的媒体扩展名 → 固定 Content-Type。
// 刻意不含 .svg/.svgz/.html/.xhtml/.xml/.js/.txt 等可执行/可渲染标记类型。
var inlineMediaTypes = map[string]string{
	".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".jfif": "image/jpeg",
	".png": "image/png", ".gif": "image/gif", ".webp": "image/webp",
	".bmp": "image/bmp", ".ico": "image/x-icon",
	".heic": "image/heic", ".heif": "image/heif", ".avif": "image/avif",
	".tif": "image/tiff", ".tiff": "image/tiff",
	".mp4": "video/mp4", ".m4v": "video/x-m4v", ".mov": "video/quicktime",
	".webm": "video/webm", ".avi": "video/x-msvideo", ".mkv": "video/x-matroska",
	".mp3": "audio/mpeg", ".wav": "audio/wav", ".ogg": "audio/ogg",
	".flac": "audio/flac", ".aac": "audio/aac", ".m4a": "audio/mp4",
	".pdf": "application/pdf",
}

var inlineImageExts = map[string]bool{
	".jpg": true, ".jpeg": true, ".jfif": true, ".png": true, ".gif": true,
	".webp": true, ".bmp": true, ".ico": true, ".heic": true, ".heif": true,
	".avif": true, ".tif": true, ".tiff": true,
}

var thumbDecodeExts = map[string]bool{
	".jpg": true, ".jpeg": true, ".png": true, ".gif": true,
}

func isScriptableContentType(ctype string) bool {
	c := strings.ToLower(strings.TrimSpace(strings.Split(ctype, ";")[0]))
	switch c {
	case "text/html", "application/xhtml+xml", "text/xml", "application/xml",
		"image/svg+xml", "text/xsl", "application/xslt+xml", "application/xml-dtd",
		"application/javascript", "text/javascript", "application/ecmascript",
		"text/vtt", "application/x-shockwave-flash", "text/cache-manifest":
		return true
	}
	return strings.HasSuffix(c, "+xml")
}

func inlineMediaContentType(name string) string {
	ext := strings.ToLower(filepath.Ext(name))
	ctype := inlineMediaTypes[ext]
	if ctype == "" || isScriptableContentType(ctype) {
		return ""
	}
	return ctype
}

func isInlineImageName(name string) bool {
	return inlineImageExts[strings.ToLower(filepath.Ext(name))]
}

func isThumbDecodeName(name string) bool {
	return thumbDecodeExts[strings.ToLower(filepath.Ext(name))]
}

// setAttachmentHeaders 强制附件下载（octet-stream；不按扩展名给出可执行类型）。
func setAttachmentHeaders(w http.ResponseWriter, name string) {
	h := w.Header()
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Disposition", pathx.ContentDisposition("attachment", name))
}

// setInlineMediaHeaders 尝试设置白名单媒体内联头；非白名单返回 false。
func setInlineMediaHeaders(w http.ResponseWriter, name string) bool {
	ctype := inlineMediaContentType(name)
	if ctype == "" {
		return false
	}
	h := w.Header()
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Type", ctype)
	h.Set("Content-Disposition", pathx.ContentDisposition("inline", name))
	return true
}
