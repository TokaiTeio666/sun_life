// Package kafkax 封装 kafka-go：建主题、生产者、消费者。
package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"hmdp/pkg/config"
	"hmdp/pkg/telemetry"
)

// Brokers KAFKA_BROKERS（逗号分隔），默认 127.0.0.1:9092。
func Brokers() []string {
	return config.List("KAFKA_BROKERS", "127.0.0.1:9092")
}

// ReplicationFactor 新建主题的副本因子 KAFKA_REPLICATION_FACTOR（默认 1 = 单节点开发环境）。
// 高可用部署（3 broker）设为 3，并在 broker 上配 min.insync.replicas=2：
// 配合生产者 acks=all，一条消息至少写进 2 个副本才算成功，任意 1 个 broker 宕机既不丢消息也不停写。
func ReplicationFactor() int {
	return config.Int("KAFKA_REPLICATION_FACTOR", 1)
}

// Topic 按 KAFKA_REPLICATION_FACTOR 生成主题配置。
func Topic(name string, partitions int) kafka.TopicConfig {
	return kafka.TopicConfig{Topic: name, NumPartitions: partitions, ReplicationFactor: ReplicationFactor()}
}

// EnsureTopics 创建不存在的主题（已存在则忽略）。分区只能增不能减，已有主题不调整。
// 依次尝试每个 broker（某个 broker 宕机不影响启动）；Kafka 启动较慢时最多重试 30 秒。
func EnsureTopics(ctx context.Context, brokers []string, topics ...kafka.TopicConfig) error {
	var lastErr error
	for attempt := 0; attempt < 15; attempt++ {
		for _, b := range brokers {
			if lastErr = createTopics(b, topics); lastErr == nil {
				return nil
			}
		}
		slog.Warn("创建 Kafka 主题失败，稍后重试", "err", lastErr)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return lastErr
}

func createTopics(broker string, topics []kafka.TopicConfig) error {
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	cc, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer cc.Close()
	for _, t := range topics {
		if err := cc.CreateTopics(t); err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
			return fmt.Errorf("创建主题 %s: %w", t.Topic, err)
		}
	}
	return nil
}

// 发送重试：broker 宕机后，KRaft 要等 broker.session.timeout.ms（默认 9s）才判定下线并把分区 leader
// 切到其他副本，这期间发往该 leader 的请求都会失败。重试 10 次、退避 200ms→2s，总计约 15 秒，
// 覆盖一次 broker 故障切换，避免切换窗口内的消息被当作发送失败回滚。
const (
	writeMaxAttempts = 10
	writeBackoffMin  = 200 * time.Millisecond
	writeBackoffMax  = 2 * time.Second
)

// NewAsyncWriter 异步生产者：acks=all，按 key 哈希分区（同一 key 进同一分区），
// 5ms 攒批（对应 linger.ms=5）。发送结果通过 completion 回调返回（失败时由调用方补偿）。
func NewAsyncWriter(brokers []string, topic string, completion func(msgs []kafka.Message, err error)) *kafka.Writer {
	return &kafka.Writer{
		Addr:            kafka.TCP(brokers...),
		Topic:           topic,
		Balancer:        &kafka.Hash{},
		RequiredAcks:    kafka.RequireAll,
		Async:           true,
		BatchTimeout:    5 * time.Millisecond,
		BatchSize:       500,
		MaxAttempts:     writeMaxAttempts,
		WriteBackoffMin: writeBackoffMin,
		WriteBackoffMax: writeBackoffMax,
		WriteTimeout:    5 * time.Second,
		Completion:      completion,
	}
}

// NewSyncWriter 同步生产者（死信转发等低频场景）。
func NewSyncWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:            kafka.TCP(brokers...),
		Topic:           topic,
		Balancer:        &kafka.Hash{},
		RequiredAcks:    kafka.RequireAll,
		BatchTimeout:    time.Millisecond,
		MaxAttempts:     writeMaxAttempts,
		WriteBackoffMin: writeBackoffMin,
		WriteBackoffMax: writeBackoffMax,
		WriteTimeout:    5 * time.Second,
	}
}

// NewReader 消费组成员：手动提交位点（CommitMessages），从最早位点开始（auto-offset-reset=earliest）。
func NewReader(brokers []string, topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		StartOffset:    kafka.FirstOffset,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		MaxWait:        200 * time.Millisecond,
		CommitInterval: 0, // 同步提交
	})
}

// FetchBatch 阻塞等到第一条消息，然后在 linger 时间内尽量多取，最多 max 条。
// 返回的消息处理完后由调用方提交位点。
func FetchBatch(ctx context.Context, r *kafka.Reader, max int, linger time.Duration) ([]kafka.Message, error) {
	first, err := r.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}
	batch := []kafka.Message{first}
	deadline, cancel := context.WithTimeout(ctx, linger)
	defer cancel()
	for len(batch) < max {
		m, err := r.FetchMessage(deadline)
		if err != nil {
			break
		}
		batch = append(batch, m)
	}
	return batch, nil
}

// ---------------------------------------------------------------- 链路追踪

// headerCarrier 把 Kafka 消息头适配成 OTel 的 TextMapCarrier（traceparent 随消息传给消费者）。
type headerCarrier struct{ msg *kafka.Message }

func (c headerCarrier) Get(key string) string {
	for _, h := range c.msg.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, value string) {
	for i, h := range c.msg.Headers {
		if h.Key == key {
			c.msg.Headers[i].Value = []byte(value)
			return
		}
	}
	c.msg.Headers = append(c.msg.Headers, kafka.Header{Key: key, Value: []byte(value)})
}

func (c headerCarrier) Keys() []string {
	out := make([]string, len(c.msg.Headers))
	for i, h := range c.msg.Headers {
		out[i] = h.Key
	}
	return out
}

// StartProduce 开一个 producer span 并把 trace 上下文写进消息头。异步发送时调用方在 WriteMessages 返回后 End。
// 未启用追踪时 span 为 no-op，消息头里也不会写入任何东西。
func StartProduce(ctx context.Context, topic string, msg *kafka.Message) (context.Context, trace.Span) {
	ctx, span := telemetry.Tracer().Start(ctx, topic+" publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.kafka.message.key", string(msg.Key)),
		))
	otel.GetTextMapPropagator().Inject(ctx, headerCarrier{msg})
	return ctx, span
}

// MessageContext 从消息头取出生产者的 trace 上下文。
func MessageContext(ctx context.Context, msg *kafka.Message) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, headerCarrier{msg})
}

// TraceIDs 一批消息各自的生产者 trace id（去重，未带追踪上下文的消息跳过）。
// 批量消费的日志里带上它们：在日志平台按某个下单请求的 traceId 搜索，能找到处理这条消息的那一批。
func TraceIDs(ctx context.Context, msgs []kafka.Message) []string {
	seen := make(map[string]struct{}, len(msgs))
	out := make([]string, 0, len(msgs))
	for i := range msgs {
		sc := trace.SpanContextFromContext(MessageContext(ctx, &msgs[i]))
		if !sc.HasTraceID() {
			continue
		}
		id := sc.TraceID().String()
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

// StartConsume 单条消费：consumer span 作为生产者 span 的子 span，整条链路（HTTP → Kafka → 消费落库）在同一个 trace 里。
func StartConsume(ctx context.Context, msg *kafka.Message, group string) (context.Context, trace.Span) {
	return telemetry.Tracer().Start(MessageContext(ctx, msg), msg.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(consumeAttrs(msg.Topic, group,
			attribute.Int("messaging.kafka.destination.partition", msg.Partition),
			attribute.Int64("messaging.kafka.message.offset", msg.Offset))...))
}

// StartConsumeBatch 批量消费：一批一个 span，用 link 关联每条消息的生产者 span
// （一个批次对应多个上游请求，不能只挂在其中一个 trace 下）。
func StartConsumeBatch(ctx context.Context, topic, group string, msgs []kafka.Message) (context.Context, trace.Span) {
	links := make([]trace.Link, 0, len(msgs))
	for i := range msgs {
		if sc := trace.SpanContextFromContext(MessageContext(ctx, &msgs[i])); sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
		}
	}
	return telemetry.Tracer().Start(ctx, topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(links...),
		trace.WithAttributes(consumeAttrs(topic, group, attribute.Int("messaging.batch.message_count", len(msgs)))...))
}

func consumeAttrs(topic, group string, extra ...attribute.KeyValue) []attribute.KeyValue {
	return append([]attribute.KeyValue{
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", topic),
		attribute.String("messaging.consumer.group.name", group),
	}, extra...)
}

var _ propagation.TextMapCarrier = headerCarrier{}
