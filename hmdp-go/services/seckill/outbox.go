package main

// 秒杀 outbox：用 Redis 做「本地消息表」。
//
// 秒杀的状态变更（扣库存、一人一单）发生在 Redis Lua 里，不在 PG 事务里，所以待发记录也放在 Redis：
// Lua 扣减成功时同一个脚本 ZADD seckill:outbox。之后的流程：
//
//	请求 ─▶ Lua：校验 → 扣库存 → SADD 一人一单 → ZADD outbox   （原子）
//	     ─▶ 异步发送 Kafka：成功回调 ZREM；失败什么都不做
//	relay（每 5s，分布式锁互斥，任一副本执行）：
//	     取 outbox 中超过 resendAfter 仍未确认的条目
//	     ├─ 年龄 < giveUp：同步重发，成功则 ZREM
//	     └─ 年龄 ≥ giveUp：作废 —— 在 PG 抢先插入一条 status=4 的订单占住订单号（DB 主键仲裁）
//	          ├─ 插入成功：之后迟到的同 id 消息撞主键被幂等跳过 → 安全回补 Redis 库存、移除一人一单标记
//	          └─ 冲突（订单已真实创建）：只 ZREM
//	consumer：不变，订单主键幂等（重发导致的重复投递已被覆盖）
//
// 作废订单不扣 DB 库存，DB 侧天然一致。PG 不可用时作废暂停、条目留在 outbox，恢复后继续，不会出错只会延迟。

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	"hmdp/pkg/keys"
)

var (
	outboxSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_seckill_outbox_size", Help: "outbox 中尚未确认投递的订单数",
	})
	outboxOldest = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_seckill_outbox_oldest_seconds", Help: "outbox 中最老条目的年龄（秒）；持续升高 = Kafka 不可写",
	})
	outboxResent = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_outbox_resent_total", Help: "relay 重发的订单消息数（result=ok / failed）",
	}, []string{"result"})
	outboxVoided = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_outbox_voided_total",
		Help: "超过放弃时间的 outbox 条目（result=voided 已作废并回补库存 / already_created 订单其实已创建）",
	}, []string{"result"})
)

func init() {
	outboxResent.WithLabelValues("ok")
	outboxResent.WithLabelValues("failed")
	outboxVoided.WithLabelValues("voided")
	outboxVoided.WithLabelValues("already_created")
}

type outboxConfig struct {
	ResendAfter time.Duration // 条目写入多久仍未确认才由 relay 重发（需大于异步发送自身的重试时间 ~15s）
	GiveUp      time.Duration // 超过多久放弃重发、作废订单
	Batch       int           // 每轮最多处理的条目数
}

func outboxMember(o order) string {
	return fmt.Sprintf("%d:%d:%d", o.ID, o.UserID, o.VoucherID)
}

func parseOutboxMember(m string) (order, error) {
	parts := strings.Split(m, ":")
	if len(parts) != 3 {
		return order{}, fmt.Errorf("非法 outbox 条目: %q", m)
	}
	var vals [3]int64
	for i, p := range parts {
		v, err := strconv.ParseInt(p, 10, 64)
		if err != nil || v <= 0 {
			return order{}, fmt.Errorf("非法 outbox 条目: %q", m)
		}
		vals[i] = v
	}
	return order{ID: vals[0], UserID: vals[1], VoucherID: vals[2]}, nil
}

// voidScript 作废订单后的 Redis 补偿。ZREM 返回 1 才回补，多个副本 / 多轮重入只回补一次。
// KEYS: outbox, stock, order(一人一单), status；ARGV: member, userId, statusTTLSeconds, 失败状态值
var voidScript = redis.NewScript(`
if redis.call('zrem', KEYS[1], ARGV[1]) == 0 then return 0 end
redis.call('incrby', KEYS[2], 1)
redis.call('srem', KEYS[3], ARGV[2])
redis.call('set', KEYS[4], ARGV[4], 'EX', ARGV[3])
return 1`)

// redisNow 用 Redis 的时钟计算条目年龄（outbox 的 score 由 Lua 里的 TIME 写入），避免副本间时钟偏差。
func redisNow(ctx context.Context, rdb *redis.Client) (time.Time, error) {
	return rdb.Time(ctx).Result()
}

// relayOutbox 一轮 relay：重发未确认条目、作废超时条目。由 redislock.RunEvery 保证同一时刻只有一个副本执行。
func (s *seckillService) relayOutbox(ctx context.Context, w *kafka.Writer) {
	now, err := redisNow(ctx, s.rdb)
	if err != nil {
		slog.Warn("outbox relay：读取 Redis 时间失败", "err", err)
		return
	}
	entries, err := s.rdb.ZRangeByScoreWithScores(ctx, keys.SeckillOutboxKey, &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(now.Add(-s.outbox.ResendAfter).UnixMilli(), 10),
		Count: int64(s.outbox.Batch),
	}).Result()
	if err != nil {
		slog.Warn("outbox relay：读取条目失败", "err", err)
		return
	}
	var resend []order
	for _, e := range entries {
		member, _ := e.Member.(string)
		o, err := parseOutboxMember(member)
		if err != nil {
			slog.Error("outbox 中有无法解析的条目，直接移除", "member", member)
			s.rdb.ZRem(ctx, keys.SeckillOutboxKey, member)
			continue
		}
		age := now.Sub(time.UnixMilli(int64(e.Score)))
		if age >= s.outbox.GiveUp {
			s.voidOrder(ctx, o, age)
			continue
		}
		resend = append(resend, o)
	}
	if len(resend) > 0 {
		s.resend(ctx, w, resend)
	}
}

// resend 同步重发；kafka.WriteErrors 给出逐条结果，只移除成功的条目。
func (s *seckillService) resend(ctx context.Context, w *kafka.Writer, orders []order) {
	msgs := make([]kafka.Message, len(orders))
	for i, o := range orders {
		msgs[i] = orderMessage(o)
	}
	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	err := w.WriteMessages(wctx, msgs...)
	var werrs kafka.WriteErrors
	done := make([]any, 0, len(orders))
	switch {
	case err == nil:
		for _, o := range orders {
			done = append(done, outboxMember(o))
		}
	case errors.As(err, &werrs) && len(werrs) == len(orders):
		for i, o := range orders {
			if werrs[i] == nil {
				done = append(done, outboxMember(o))
			}
		}
	}
	outboxResent.WithLabelValues("ok").Add(float64(len(done)))
	if failed := len(orders) - len(done); failed > 0 {
		outboxResent.WithLabelValues("failed").Add(float64(failed))
		slog.Warn("outbox relay：重发失败，下一轮继续", "failed", failed, "total", len(orders), "err", err)
	}
	if len(done) > 0 {
		if err := s.rdb.ZRem(ctx, keys.SeckillOutboxKey, done...).Err(); err != nil {
			slog.Warn("outbox relay：移除已重发条目失败（下一轮重复投递，消费端幂等）", "err", err)
		}
		slog.Info("outbox relay：已重发", "count", len(done))
	}
}

// voidOrder 放弃重发：在 PG 插入一条 status=4 的订单占住订单号，再回补 Redis。
//
// 判断「占位是不是我们插的」：作废订单插入后不会再被更新（超时关单与支付都只处理 status=1），
// 所以 status=4 且 update_time = create_time 的行就是作废占位；被超时关单的订单 update_time 会变。
// 这样「插入成功、回补 Redis 失败」的条目下一轮还能补上，而不会被误判为订单已存在。
func (s *seckillService) voidOrder(ctx context.Context, o order, age time.Duration) {
	if _, err := s.db.Exec(ctx,
		`INSERT INTO tb_voucher_order (id, user_id, voucher_id, status) VALUES ($1, $2, $3, 4) ON CONFLICT (id) DO NOTHING`,
		o.ID, o.UserID, o.VoucherID); err != nil {
		slog.Warn("outbox 作废：写占位订单失败，下一轮重试", "orderId", o.ID, "err", err)
		return
	}
	var status int16
	var placeholder bool
	if err := s.db.QueryRow(ctx,
		`SELECT status, update_time = create_time FROM tb_voucher_order WHERE id = $1`, o.ID).Scan(&status, &placeholder); err != nil {
		slog.Warn("outbox 作废：查询订单失败，下一轮重试", "orderId", o.ID, "err", err)
		return
	}
	member := outboxMember(o)
	if status != 4 || !placeholder {
		// 订单已经真实创建（消息其实投递成功了），只是确认丢了
		if err := s.rdb.ZRem(ctx, keys.SeckillOutboxKey, member).Err(); err != nil {
			slog.Warn("outbox 作废：移除条目失败", "orderId", o.ID, "err", err)
			return
		}
		outboxVoided.WithLabelValues("already_created").Inc()
		slog.Info("outbox 作废：订单已存在，只移除条目", "orderId", o.ID, "status", status)
		return
	}
	v := strconv.FormatInt(o.VoucherID, 10)
	n, err := voidScript.Run(ctx, s.rdb,
		[]string{keys.SeckillOutboxKey, keys.SeckillStockKey + v, keys.SeckillOrderKey + v, keys.OrderStatusKey + strconv.FormatInt(o.ID, 10)},
		member, o.UserID, int(keys.OrderStatusTTL.Seconds()), orderStatusFailed).Int()
	if err != nil {
		slog.Warn("outbox 作废：回补 Redis 失败，下一轮重试", "orderId", o.ID, "err", err)
		return
	}
	if n == 1 {
		outboxVoided.WithLabelValues("voided").Inc()
		s.clearSoldOut(ctx, o.VoucherID)
		slog.Warn("outbox 作废：订单消息长时间未能投递，已作废并回补库存",
			"orderId", o.ID, "userId", o.UserID, "voucherId", o.VoucherID, "age", age.Round(time.Second))
	}
}

// refreshOutboxMetrics 每个副本都更新 outbox 指标（不抢锁），任一副本挂掉看板也不会停在旧值。
func (s *seckillService) refreshOutboxMetrics(ctx context.Context) {
	n, err := s.rdb.ZCard(ctx, keys.SeckillOutboxKey).Result()
	if err != nil {
		return
	}
	outboxSize.Set(float64(n))
	if n == 0 {
		outboxOldest.Set(0)
		return
	}
	oldest, err := s.rdb.ZRangeWithScores(ctx, keys.SeckillOutboxKey, 0, 0).Result()
	if err != nil || len(oldest) == 0 {
		return
	}
	now, err := redisNow(ctx, s.rdb)
	if err != nil {
		return
	}
	outboxOldest.Set(max(0, now.Sub(time.UnixMilli(int64(oldest[0].Score))).Seconds()))
}
