package web

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestTraceHandlerAddsTraceID(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(traceHandler{slog.NewJSONHandler(&buf, nil)}).With("app", "test")
	tid, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	sid, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	ctx := trace.ContextWithSpanContext(context.Background(),
		trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled}))

	log.InfoContext(ctx, "带链路")
	var m map[string]any
	if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	if m["traceId"] != tid.String() || m["spanId"] != sid.String() || m["app"] != "test" {
		t.Fatalf("应自动带上 traceId / spanId：%v", m)
	}

	buf.Reset()
	log.Info("不带链路")
	m = nil
	_ = json.Unmarshal(buf.Bytes(), &m)
	if _, ok := m["traceId"]; ok {
		t.Fatalf("没有 span 时不应写 traceId：%v", m)
	}
}
