package web

import (
	"context"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel/trace"

	"hmdp/pkg/config"
)

// SetupLogging 统一 JSON 日志；LOG_LEVEL=debug 打开调试日志。
//
// 带 ctx 的调用（slog.InfoContext / WarnContext / ErrorContext）会自动带上当前 span 的 traceId / spanId，
// 日志平台（Loki）按 traceId 能串起一次请求的全部日志，并一键跳到 Jaeger 里的链路。
// ACCESS_LOG=true 时每个请求记一行访问日志（方法、路由、状态码、耗时、traceId）。
func SetupLogging(app string) {
	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	slog.SetDefault(slog.New(traceHandler{h}).With("app", app))
	accessLog = config.Bool("ACCESS_LOG", false)
	slowLog = config.Millis("SLOW_REQUEST_LOG_MS", 500)
}

// traceHandler 从 ctx 取出 span，自动给日志加 traceId / spanId。
type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("traceId", sc.TraceID().String()), slog.String("spanId", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(attrs)}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{h.Handler.WithGroup(name)}
}

var (
	accessLog bool
	slowLog   time.Duration
)

// logRequest 访问日志：ACCESS_LOG=true 时每个请求一行；关闭时只记慢请求（> SLOW_REQUEST_LOG_MS）与 5xx。
func logRequest(ctx context.Context, method, uri string, status int, d time.Duration) {
	slow := slowLog > 0 && d > slowLog
	if !accessLog && !slow && status < 500 {
		return
	}
	level, msg := slog.LevelInfo, "请求"
	if slow {
		level, msg = slog.LevelWarn, "慢请求"
	}
	slog.Log(ctx, level, msg, "method", method, "uri", uri, "status", status, "durationMs", d.Milliseconds())
}
