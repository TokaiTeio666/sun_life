package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/segmentio/kafka-go"

	"hmdp/pkg/infra"
	"hmdp/pkg/kafkax"
	"hmdp/pkg/keys"
)

var (
	ordersCreated = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_orders_created_total", Help: "落库的秒杀订单数（path=batch / single）",
	}, []string{"path"})
	ordersDuplicate = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_orders_duplicate_total", Help: "重复投递被幂等跳过的订单消息数",
	})
	uniqueRejected = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_unique_rejected_total", Help: "数据库唯一索引兜底拦截的重复订单数（同一用户对同一张券已有有效订单）",
	})
	batchFallback = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_batch_fallback_total", Help: "批量落库失败、降级逐条处理的批次数",
	})
	dbStockShort = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_db_stock_short_total", Help: "DB 库存不足（与 Redis 不一致）跳过的订单数",
	})
	deadLetters = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_dead_letter_total", Help: "进入死信主题的订单消息数",
	})
	dbUnavailableWaits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_db_unavailable_waits_total", Help: "落库时数据库不可用（主从切换等）而等待重试的次数",
	})
	timeoutClosed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_order_timeout_closed_total", Help: "超时关闭的未支付订单数",
	})
	stockUpdateOrders = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "hmdp_seckill_stock_update_orders",
		Help:    "批量落库时每条库存 UPDATE 聚合的订单数（越大热点行写越少）",
		Buckets: []float64{1, 2, 5, 10, 25, 50, 100, 200},
	})
)

func init() {
	ordersCreated.WithLabelValues("batch")
	ordersCreated.WithLabelValues("single")
}

type order struct {
	ID, UserID, VoucherID int64
}

// orderConsumer 秒杀订单批量消费者。
//
//   - 快速路径：一次拉取的整批在一个事务里按券聚合扣库存（每券一条 UPDATE）+ 批量插入订单；
//   - 降级路径：快速路径失败时逐条处理，单条失败间隔 500ms 重试 3 次，仍失败投递 seckill.orders.DLT；
//   - 整批处理完才提交位点（至少一次）；重复投递靠订单 id 主键幂等。
type orderConsumer struct {
	svc *seckillService
	dlt *kafka.Writer
}

func (c *orderConsumer) run(ctx context.Context, r *kafka.Reader) {
	defer r.Close()
	for {
		msgs, err := kafkax.FetchBatch(ctx, r, 200, 20*time.Millisecond)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("拉取秒杀订单消息失败", "err", err)
			time.Sleep(time.Second)
			continue
		}
		bctx, span := kafkax.StartConsumeBatch(ctx, keys.SeckillOrderTopic, keys.SeckillOrderGroup, msgs)
		err = c.handle(bctx, msgs)
		span.End()
		if err != nil {
			// 停机打断了处理：不提交位点，重启后（或分区转给其他副本后）重新消费，主键保证幂等
			return
		}
		// 位点提交失败不丢数据：重启后重复消费，由主键幂等
		if err := r.CommitMessages(context.WithoutCancel(ctx), msgs...); err != nil {
			slog.Warn("提交秒杀订单位点失败", "err", err)
		}
	}
}

func parseOrder(m kafka.Message) (order, error) {
	var msg SeckillOrderMessage
	if err := json.Unmarshal(m.Value, &msg); err != nil || msg.ID == 0 || msg.UserID == 0 || msg.VoucherID == 0 {
		return order{}, fmt.Errorf("非法秒杀订单消息: %s", m.Value)
	}
	return order(msg), nil
}

// handle 处理一批消息；只有 ctx 被取消（停机）时返回错误，此时调用方不能提交位点。
func (c *orderConsumer) handle(ctx context.Context, msgs []kafka.Message) error {
	// 1. 快速路径
	orders := make([]order, 0, len(msgs))
	parseOK := true
	for _, m := range msgs {
		o, err := parseOrder(m)
		if err != nil {
			parseOK = false
			break
		}
		orders = append(orders, o)
	}
	if parseOK {
		wait := newUnavailableWait()
		for {
			created, err := c.createBatch(ctx, orders)
			if err == nil {
				ordersCreated.WithLabelValues("batch").Add(float64(len(created)))
				ordersDuplicate.Add(float64(len(orders) - len(created)))
				c.cacheStatus(ctx, created)
				slog.InfoContext(ctx, "秒杀订单批量落库", "messages", len(msgs), "created", len(created),
					"duplicate", len(orders)-len(created), "traceIds", kafkax.TraceIDs(ctx, msgs))
				return nil
			}
			if !infra.IsUnavailable(err) {
				slog.Warn("批量创建秒杀订单失败，降级为逐条处理", "size", len(msgs), "err", err)
				break
			}
			// 数据库暂不可用（主从切换中）：整批原地等待重试，不降级、不进死信
			if err := wait.sleep(ctx, len(msgs), err); err != nil {
				return err
			}
		}
	}
	batchFallback.Inc()
	// 2. 降级路径：逐条，数据错误重试 3 次后进死信，不阻塞后面的消息；数据库不可用时原地等待，不计入次数
	for _, m := range msgs {
		var err error
		wait := newUnavailableWait()
		for attempt := 0; ; {
			if err = c.handleOne(ctx, m); err == nil || isPermanent(err) {
				break
			}
			if infra.IsUnavailable(err) {
				if werr := wait.sleep(ctx, 1, err); werr != nil {
					return werr
				}
				continue
			}
			if attempt++; attempt > 3 {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
		}
		if err != nil {
			c.deadLetter(ctx, m, err)
		}
	}
	return nil
}

// unavailableWait 数据库不可用时的指数退避（200ms 起，最长 5s），无限等待直到恢复或停机。
type unavailableWait struct{ d time.Duration }

func newUnavailableWait() *unavailableWait { return &unavailableWait{d: 200 * time.Millisecond} }

func (w *unavailableWait) sleep(ctx context.Context, size int, cause error) error {
	dbUnavailableWaits.Inc()
	slog.Warn("数据库暂不可用，等待后重试（不进死信）", "size", size, "backoff", w.d, "err", cause)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(w.d):
	}
	w.d = min(w.d*2, 5*time.Second)
	return nil
}

var errBadMessage = errors.New("非法消息")

func isPermanent(err error) bool { return errors.Is(err, errBadMessage) }

func (c *orderConsumer) handleOne(ctx context.Context, m kafka.Message) error {
	o, err := parseOrder(m)
	if err != nil {
		return fmt.Errorf("%w: %w", errBadMessage, err)
	}
	// 逐条处理时的日志接在这条消息的生产者链路上（traceId 与下单请求相同）
	ctx = kafkax.MessageContext(ctx, &m)
	err = pgx.BeginFunc(ctx, c.svc.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE tb_seckill_voucher SET stock = stock - 1 WHERE voucher_id = $1 AND stock > 0`, o.VoucherID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errStockShort
		}
		_, err = tx.Exec(ctx, `INSERT INTO tb_voucher_order (id, user_id, voucher_id, status) VALUES ($1, $2, $3, 1)`,
			o.ID, o.UserID, o.VoucherID)
		return err
	})
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		ordersCreated.WithLabelValues("single").Inc()
		c.cacheStatus(ctx, []order{o})
		slog.InfoContext(ctx, "秒杀订单逐条落库", "orderId", o.ID)
		return nil
	case errors.Is(err, errStockShort):
		dbStockShort.Inc()
		slog.ErrorContext(ctx, "DB 库存不足，跳过下单（需对账）", "voucherId", o.VoucherID, "orderId", o.ID)
		return nil
	case errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_voucher_order_user_voucher":
		// 「一人一单」数据库唯一索引兜底：Redis 的 seckill:order Set 丢写 / 被清后同一用户可以绕过 Lua，
		// 这里拦住第二张有效订单（事务已回滚，库存扣减一并撤销）。Redis 多扣的 1 个库存由对账修正。
		uniqueRejected.Inc()
		slog.WarnContext(ctx, "数据库唯一索引拦截重复下单（Redis 一人一单失效），跳过该订单，Redis 库存由对账回补",
			"orderId", o.ID, "userId", o.UserID, "voucherId", o.VoucherID)
		return nil
	case errors.As(err, &pgErr) && pgErr.Code == "23505":
		// 主键冲突 = 重复投递，事务已回滚（库存扣减一并撤销）
		ordersDuplicate.Inc()
		slog.InfoContext(ctx, "订单已存在，跳过重复消费", "orderId", o.ID)
		return nil
	default:
		return err
	}
}

var errStockShort = errors.New("DB 库存不足")

// createBatch 批内去重、过滤已落库订单，按券聚合扣库存，批量插入。任一步失败整批回滚。返回本批实际新建的订单。
func (c *orderConsumer) createBatch(ctx context.Context, orders []order) ([]order, error) {
	byID := make(map[int64]order, len(orders))
	ids := make([]int64, 0, len(orders))
	for _, o := range orders {
		if _, ok := byID[o.ID]; !ok {
			byID[o.ID] = o
			ids = append(ids, o.ID)
		}
	}
	var created []order
	err := pgx.BeginFunc(ctx, c.svc.db, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id FROM tb_voucher_order WHERE id = ANY($1)`, ids)
		if err != nil {
			return err
		}
		existing, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		for _, id := range existing {
			delete(byID, id)
		}
		created = make([]order, 0, len(byID))
		countByVoucher := map[int64]int64{}
		for _, id := range ids {
			if o, ok := byID[id]; ok {
				created = append(created, o)
				countByVoucher[o.VoucherID]++
			}
		}
		if len(created) == 0 {
			return nil
		}
		for voucherID, n := range countByVoucher {
			tag, err := tx.Exec(ctx, `UPDATE tb_seckill_voucher SET stock = stock - $1 WHERE voucher_id = $2 AND stock >= $1`, n, voucherID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return fmt.Errorf("DB 库存不足以批量扣减 voucherId=%d n=%d", voucherID, n)
			}
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"tb_voucher_order"}, []string{"id", "user_id", "voucher_id", "status"},
			pgx.CopyFromSlice(len(created), func(i int) ([]any, error) {
				o := created[i]
				return []any{o.ID, o.UserID, o.VoucherID, int16(1)}, nil
			}))
		return err
	})
	if err != nil {
		return nil, err
	}
	// 只统计提交成功的批次：每张券一条 UPDATE，聚合了该券的 n 个订单
	perVoucher := map[int64]int{}
	for _, o := range created {
		perVoucher[o.VoucherID]++
	}
	for _, n := range perVoucher {
		stockUpdateOrders.Observe(float64(n))
	}
	return created, nil
}

// cacheStatus 订单创建后写状态短缓存，前端轮询直接命中 Redis。
func (c *orderConsumer) cacheStatus(ctx context.Context, orders []order) {
	if len(orders) == 0 {
		return
	}
	pipe := c.svc.rdb.Pipeline()
	for _, o := range orders {
		pipe.Set(ctx, keys.OrderStatusKey+strconv.FormatInt(o.ID, 10), "1", keys.OrderStatusTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		slog.Warn("写订单状态缓存失败", "err", err)
	}
}

func (c *orderConsumer) deadLetter(ctx context.Context, m kafka.Message, cause error) {
	slog.Error("秒杀订单消费失败，投递死信", "partition", m.Partition, "offset", m.Offset, "value", string(m.Value), "err", cause)
	// 保留原消息头（含 traceparent），死信也能追溯到最初的下单请求
	headers := append(append([]kafka.Header(nil), m.Headers...), kafka.Header{Key: "exception", Value: []byte(cause.Error())})
	err := c.dlt.WriteMessages(context.WithoutCancel(ctx), kafka.Message{Key: m.Key, Value: m.Value, Headers: headers})
	if err != nil {
		// 死信也发不出去：只能靠日志人工补偿
		slog.Error("死信投递失败，需人工补偿", "value", string(m.Value), "err", err)
	}
}

// consumeDLT 死信消费者：不重试业务，只记录告警，便于人工补偿。
func consumeDLT(ctx context.Context, r *kafka.Reader) {
	defer r.Close()
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(time.Second)
			continue
		}
		deadLetters.Inc()
		slog.Error("秒杀订单进入死信", "partition", m.Partition, "offset", m.Offset, "key", string(m.Key), "value", string(m.Value))
		_ = r.CommitMessages(ctx, m)
	}
}

// ---------------------------------------------------------------- 超时关单

const (
	closeBatchSize  = 500
	closeMaxBatches = 100
)

// closeTimeoutOrders 分批扫描超时未支付订单（走部分索引 idx_voucher_order_unpaid_ctime），每批一个短事务：
// 条件更新 status 1 → 4（与支付竞态安全）、按券聚合回补 DB 库存；提交后 pipeline 回补 Redis 库存与一人一单标记。
func (s *seckillService) closeTimeoutOrders(ctx context.Context, timeoutMinutes int) {
	total := 0
	for batch := 0; batch < closeMaxBatches; batch++ {
		var closed []order
		err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
			// status = 1 写成字面量，部分索引才能用上
			rows, err := tx.Query(ctx,
				`UPDATE tb_voucher_order SET status = 4
				 WHERE id IN (SELECT id FROM tb_voucher_order
				              WHERE status = 1 AND create_time < LOCALTIMESTAMP - make_interval(mins => $1)
				              ORDER BY create_time LIMIT $2 FOR UPDATE SKIP LOCKED)
				   AND status = 1
				 RETURNING id, user_id, voucher_id`, timeoutMinutes, closeBatchSize)
			if err != nil {
				return err
			}
			closed, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (order, error) {
				var o order
				err := row.Scan(&o.ID, &o.UserID, &o.VoucherID)
				return o, err
			})
			if err != nil {
				return err
			}
			countByVoucher := map[int64]int64{}
			for _, o := range closed {
				countByVoucher[o.VoucherID]++
			}
			for voucherID, n := range countByVoucher {
				if _, err := tx.Exec(ctx, `UPDATE tb_seckill_voucher SET stock = stock + $1 WHERE voucher_id = $2`, n, voucherID); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			slog.Error("超时关单任务执行失败", "err", err)
			break
		}
		if len(closed) == 0 {
			break
		}
		s.restoreRedisStock(ctx, closed)
		total += len(closed)
		if len(closed) < closeBatchSize {
			break
		}
	}
	timeoutClosed.Add(float64(total))
	if total > 0 {
		slog.Info("超时关单完成", "closed", total)
	}
}

func (s *seckillService) restoreRedisStock(ctx context.Context, closed []order) {
	pipe := s.rdb.Pipeline()
	vouchers := map[int64]struct{}{}
	for _, o := range closed {
		v := strconv.FormatInt(o.VoucherID, 10)
		pipe.Incr(ctx, keys.SeckillStockKey+v)
		pipe.SRem(ctx, keys.SeckillOrderKey+v, strconv.FormatInt(o.UserID, 10))
		pipe.Del(ctx, keys.OrderStatusKey+strconv.FormatInt(o.ID, 10))
		vouchers[o.VoucherID] = struct{}{}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		slog.Error("超时关单回补 Redis 库存失败，需对账", "err", err)
	}
	for v := range vouchers {
		s.clearSoldOut(ctx, v)
	}
}
