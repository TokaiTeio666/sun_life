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

	"hmdp/pkg/config"
)

// Brokers KAFKA_BROKERS（逗号分隔），默认 127.0.0.1:9092。
func Brokers() []string {
	return config.List("KAFKA_BROKERS", "127.0.0.1:9092")
}

// EnsureTopics 创建不存在的主题（已存在则忽略）。分区只能增不能减，已有主题不调整。
// Kafka 启动较慢时最多重试 30 秒。
func EnsureTopics(ctx context.Context, brokers []string, topics ...kafka.TopicConfig) error {
	var lastErr error
	for attempt := 0; attempt < 15; attempt++ {
		if lastErr = createTopics(brokers[0], topics); lastErr == nil {
			return nil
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

// NewAsyncWriter 异步生产者：acks=all，按 key 哈希分区（同一 key 进同一分区），
// 5ms 攒批（对应 linger.ms=5）。发送结果通过 completion 回调返回（失败时由调用方补偿）。
func NewAsyncWriter(brokers []string, topic string, completion func(msgs []kafka.Message, err error)) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        true,
		BatchTimeout: 5 * time.Millisecond,
		BatchSize:    500,
		MaxAttempts:  3,
		WriteTimeout: 5 * time.Second,
		Completion:   completion,
	}
}

// NewSyncWriter 同步生产者（死信转发等低频场景）。
func NewSyncWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  3,
		WriteTimeout: 5 * time.Second,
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
