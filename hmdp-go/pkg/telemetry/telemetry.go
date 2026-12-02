// Package telemetry 初始化 OpenTelemetry 链路追踪（OTLP/HTTP 导出，Jaeger、SkyWalking、Tempo 等后端都能接收）。
//
// 只有设置了 OTEL_EXPORTER_OTLP_ENDPOINT（或 OTEL_EXPORTER_OTLP_TRACES_ENDPOINT）才启用；
// 未设置时全局 TracerProvider 是 no-op，各处埋点（HTTP、pgx、Redis、Kafka）几乎零开销。
//
// 采样率等按 OTel 标准环境变量配置，SDK 自动读取：
//
//	OTEL_EXPORTER_OTLP_ENDPOINT  例如 http://jaeger:4318
//	OTEL_TRACES_SAMPLER          默认 parentbased_always_on；压测时用 parentbased_traceidratio
//	OTEL_TRACES_SAMPLER_ARG      采样比例，例如 0.1
package telemetry

import (
	"context"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// TracerName 本项目手动埋点（Kafka 生产 / 消费）使用的 tracer 名。
const TracerName = "hmdp"

// Enabled 是否配置了 OTLP 导出地址。
func Enabled() bool {
	return os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" || os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") != ""
}

// Init 安装全局 TracerProvider 与 W3C traceparent 传播器，返回停机时调用的 flush 函数。
// 导出失败只打日志，不影响业务。
func Init(ctx context.Context, service string) (shutdown func()) {
	// 传播器始终安装：即使本服务不导出，也把上游的 traceparent 原样透传给下游
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if !Enabled() {
		return func() {}
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		slog.Warn("创建 OTLP 导出器失败，链路追踪关闭", "err", err)
		return func() {}
	}
	res, _ := resource.Merge(resource.Default(), resource.NewSchemaless(
		semconv.ServiceName(service),
		semconv.ServiceNamespace("sun_life"),
	))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp, sdktrace.WithBatchTimeout(2*time.Second)),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	slog.Info("OpenTelemetry 链路追踪已启用", "service", service)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tp.Shutdown(ctx); err != nil {
			slog.Warn("链路数据 flush 失败", "err", err)
		}
	}
}

// Tracer 本项目手动埋点用的 tracer。
func Tracer() trace.Tracer {
	return otel.Tracer(TracerName)
}
