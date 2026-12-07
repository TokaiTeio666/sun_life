package kafkax

import (
	"context"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestTraceContextRoundTripThroughHeaders(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer tp.Shutdown(context.Background())

	msg := kafka.Message{Topic: "t", Key: []byte("1"), Headers: []kafka.Header{{Key: "exception", Value: []byte("x")}}}
	_, prod := StartProduce(context.Background(), "t", &msg)
	prod.End()

	if len(msg.Headers) != 2 {
		t.Fatalf("应保留原消息头并追加 traceparent，实际 %v", msg.Headers)
	}
	cctx, cons := StartConsume(context.Background(), &msg, "g")
	defer cons.End()
	got := trace.SpanContextFromContext(cctx)
	if got.TraceID() != prod.SpanContext().TraceID() {
		t.Fatalf("消费者 trace id = %s，期望与生产者一致 %s", got.TraceID(), prod.SpanContext().TraceID())
	}

	// 批量消费用 link 关联，不继承某一条消息的 trace
	_, batch := StartConsumeBatch(context.Background(), "t", "g", []kafka.Message{msg})
	defer batch.End()
	ro := batch.(sdktrace.ReadOnlySpan)
	if len(ro.Links()) != 1 || ro.Links()[0].SpanContext.TraceID() != prod.SpanContext().TraceID() {
		t.Fatalf("批量 span 应链接到生产者 span，links = %v", ro.Links())
	}
	if ro.Parent().IsValid() {
		t.Fatal("批量 span 不应有父 span")
	}
}

func TestCarrierSetOverwritesExistingKey(t *testing.T) {
	msg := kafka.Message{}
	c := headerCarrier{&msg}
	c.Set("traceparent", "a")
	c.Set("traceparent", "b")
	if len(msg.Headers) != 1 || c.Get("traceparent") != "b" {
		t.Fatalf("重复 Set 应覆盖，headers = %v", msg.Headers)
	}
}
