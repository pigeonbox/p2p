package main

// --json 模式的 slog 桥：把客户端的「传输进度」日志转成 stdout NDJSON
// progress 事件（AI/脚本可跟踪长传输），其余日志仍走 stderr 文本面。

import (
	"context"
	"log/slog"
)

type jsonProgressHandler struct {
	next slog.Handler
}

func (h *jsonProgressHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h *jsonProgressHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "传输进度" {
		var got, total int64
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "got":
				got = a.Value.Int64()
			case "total":
				total = a.Value.Int64()
			}
			return true
		})
		emitEvent("progress", map[string]any{"got": got, "total": total})
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h *jsonProgressHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &jsonProgressHandler{next: h.next.WithAttrs(attrs)}
}

func (h *jsonProgressHandler) WithGroup(name string) slog.Handler {
	return &jsonProgressHandler{next: h.next.WithGroup(name)}
}
