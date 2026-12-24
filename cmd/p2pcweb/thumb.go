package main

// 分享文件缩略图（学 Aellus thumb.go 的零依赖/预算/限流思路）：仅对标准库
// 可解码的 jpeg/png/gif 做服务端 box 缩小；只缩小不放大；像素预算 + 按文件
// 大小动态收紧防压缩炸弹；全局并发 2 路（超时回退原图）；其它白名单图片
// 类型（webp/bmp/heic 等）原样内联返回；非图片/可脚本类型绝不内联。

import (
	"bytes"
	"context"
	"image"
	"image/color"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/oekit/pkg/pathx"
)

const (
	maxThumbWidth   = 480
	maxThumbPixels  = 16_000_000
	thumbPixelFloor = 2_000_000
	thumbWait       = 5 * time.Second
	thumbDefaultW   = 240
)

var thumbSem = make(chan struct{}, 2)

func acquireThumbSlot(ctx context.Context) bool {
	select {
	case thumbSem <- struct{}{}:
		return true
	case <-time.After(thumbWait):
		return false
	case <-ctx.Done():
		return false
	}
}

// thumbTargetWidth 解析 ?w=：缺省/非法用默认；超过上限按上限；只缩小不放大。
func thumbTargetWidth(raw string, srcW int) int {
	w := thumbDefaultW
	if raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			w = n
		}
	}
	if w > maxThumbWidth {
		w = maxThumbWidth
	}
	if srcW > 0 && w > srcW {
		w = srcW
	}
	return w
}

// decodeThumbBytes 以预算内解码图片并输出 PNG 缩略图；超预算/解码失败返回 false
// （调用方回退原文件内联或下载）。
func decodeThumbBytes(f *os.File, wantWidth int) ([]byte, bool) {
	if fi, err := f.Stat(); err == nil {
		_ = fi
	} else {
		return nil, false
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, false
	}
	cfg, _, err := image.DecodeConfig(io.LimitReader(f, 1<<20))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
		return nil, false
	}
	pixels := int64(cfg.Width) * int64(cfg.Height)
	if pixels > maxThumbPixels {
		return nil, false
	}
	if fi, serr := f.Stat(); serr == nil && pixels > thumbPixelFloor && pixels > fi.Size()*8 {
		return nil, false // 高压缩大画布（压缩炸弹形态）拒绝解码
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, false
	}
	img, _, err := image.Decode(f)
	if err != nil {
		return nil, false
	}
	sw, sh := cfg.Width, cfg.Height
	dw := thumbTargetWidth(strconv.Itoa(wantWidth), sw)
	dh := int(int64(sh) * int64(dw) / int64(sw))
	if dh < 1 {
		dh = 1
	}
	if dh > sh {
		dh = sh
	}
	out := resizeBoxImage(img, dw, dh)
	var buf bytes.Buffer
	if err := png.Encode(&buf, out); err != nil {
		return nil, false
	}
	return buf.Bytes(), true
}

// resizeBoxImage 区域均值缩小（box downsampling，纯标准库）。
func resizeBoxImage(src image.Image, dw, dh int) *image.RGBA {
	sb := src.Bounds()
	sw, sh := sb.Dx(), sb.Dy()
	dst := image.NewRGBA(image.Rect(0, 0, dw, dh))
	if sw <= 0 || sh <= 0 || dw <= 0 || dh <= 0 {
		return dst
	}
	fx := float64(sw) / float64(dw)
	fy := float64(sh) / float64(dh)
	for y := 0; y < dh; y++ {
		y0 := int(float64(y) * fy)
		y1 := int(float64(y+1) * fy)
		if y1 <= y0 {
			y1 = y0 + 1
		}
		if y1 > sh {
			y1 = sh
		}
		for x := 0; x < dw; x++ {
			x0 := int(float64(x) * fx)
			x1 := int(float64(x+1) * fx)
			if x1 <= x0 {
				x1 = x0 + 1
			}
			if x1 > sw {
				x1 = sw
			}
			var r, g, b, a uint64
			var n uint64
			for sy := y0; sy < y1; sy++ {
				for sx := x0; sx < x1; sx++ {
					pr, pg, pb, pa := src.At(sb.Min.X+sx, sb.Min.Y+sy).RGBA()
					r += uint64(pr)
					g += uint64(pg)
					b += uint64(pb)
					a += uint64(pa)
					n++
				}
			}
			if n == 0 {
				n = 1
			}
			dst.SetRGBA(x, y, color.RGBA{
				R: uint8((r / n) >> 8),
				G: uint8((g / n) >> 8),
				B: uint8((b / n) >> 8),
				A: uint8((a / n) >> 8),
			})
		}
	}
	return dst
}

// serveShareThumb 处理 ?thumb=1：jpeg/png/gif 走限流解码缩略图（失败回退原图
// 内联）；其它白名单图片类型（webp/bmp/heic 等）原样内联；非图片返回 false
// 由调用方强制附件下载（HTML/SVG 等永不内联）。
func (s *Server) serveShareThumb(w http.ResponseWriter, r *http.Request, f *os.File, name string) bool {
	if !isInlineImageName(name) {
		return false
	}
	if isThumbDecodeName(name) && acquireThumbSlot(r.Context()) {
		defer func() { <-thumbSem }()
		want, _ := strconv.Atoi(r.URL.Query().Get("w"))
		if data, ok := decodeThumbBytes(f, want); ok {
			h := w.Header()
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Content-Type", "image/png")
			h.Set("Content-Disposition", pathx.ContentDisposition("inline", name))
			h.Set("Cache-Control", "private, max-age=0, must-revalidate")
			_, _ = w.Write(data)
			return true
		}
	}
	if setInlineMediaHeaders(w, name) {
		_, _ = f.Seek(0, io.SeekStart)
		w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
		http.ServeContent(w, r, name, time.Now(), f)
		return true
	}
	return false
}
