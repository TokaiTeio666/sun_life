package main

// 库存对账：以 DB 为准发现并（可选）修正 Redis 秒杀库存漂移。
//
// 不变量（对每张未结束的券 v）：
//
//	db_stock(v) − redis_stock(v) == outbox(v) + Kafka 中尚未消费的 v 的订单数
//
// Kafka 部分无法按券精确统计，所以用「静默窗口」判断：outbox 中没有 v 的条目、且消费组 lag 为 0 时，
// gap 必须为 0。导出的 hmdp_seckill_stock_gap = db − redis − outbox(v)，即扣除 outbox 后「解释不了」的差值：
//
//	gap > 0：Redis 扣了但 DB 没有订单（Lua 后崩溃且 outbox 条目丢失、消费端 DB 库存不足跳过等），少卖；
//	gap < 0：Redis 比 DB 多（哨兵切换丢写），存在超卖风险，靠 DB 的 stock >= n 条件兜底。
//
// 每个副本都计算并导出指标（不抢锁，任一副本挂掉指标也不会停在旧值）；修正需要抢锁，同一时刻只有一个副本执行。
//
// 读取顺序：DB → Redis 快照（库存 + outbox，一个 MULTI）→ Kafka lag。两次读取之间刚好有订单完成落库时，
// 只会读出 gap = +1 的瞬时误差（不会误报超卖），且下一轮即消失；修正要求连续 3 轮处于静默窗口且 gap ≠ 0。

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	"hmdp/pkg/keys"
	"hmdp/pkg/redislock"
)

var (
	stockGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hmdp_seckill_stock", Help: "秒杀券库存（source=db / redis），只含未结束或结束不足 1 小时的券",
	}, []string{"voucher", "source"})
	stockGap = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hmdp_seckill_stock_gap",
		Help: "DB 库存 − Redis 库存 − outbox 中该券条目数；Kafka 无积压时应为 0，<0 有超卖风险",
	}, []string{"voucher"})
	consumerLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_seckill_consumer_lag", Help: "seckill-order-group 在 seckill.orders 上的总积压（seckill 服务自己计算，不依赖 exporter）",
	})
	reconcileFixed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_reconcile_fixed_total", Help: "对账以 DB 为准修正 Redis 库存的次数（direction=up 调高 / down 调低）",
	}, []string{"direction"})
	reconcileErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_reconcile_errors_total", Help: "对账一轮执行失败的次数（DB / Redis / Kafka 读取失败）",
	})
)

func init() {
	reconcileFixed.WithLabelValues("up")
	reconcileFixed.WithLabelValues("down")
}

// fixStockScript CAS 修正：观测之后 Redis 库存没有变化才写入，期间有新扣减就放弃本轮。
// KEYS: stock；ARGV: 观测到的 redis 库存, db 库存
var fixStockScript = redis.NewScript(`
local cur = redis.call('get', KEYS[1])
if cur == ARGV[1] then redis.call('set', KEYS[1], ARGV[2]) return 1 end
return 0`)

// fixQuietRounds 连续多少轮静默窗口内 gap ≠ 0 才修正（15s 一轮 → 45s）。
const fixQuietRounds = 3

type reconciler struct {
	svc     *seckillService
	brokers []string
	fix     bool // SECKILL_RECONCILE_FIX：false 只导出指标与告警（默认），true 自动修正

	streak    map[int64]int // 券 → 连续处于「静默窗口且 gap ≠ 0」的轮数
	published map[int64]struct{}
}

func newReconciler(svc *seckillService, brokers []string, fix bool) *reconciler {
	return &reconciler{svc: svc, brokers: brokers, fix: fix, streak: map[int64]int{}, published: map[int64]struct{}{}}
}

type stockObservation struct {
	voucher       int64
	db, redis     int64
	redisMissing  bool
	outbox        int64
	gap           int64
	quiet         bool
	observedRedis string // 原始字符串，CAS 用
}

func (r *reconciler) round(ctx context.Context) {
	obs, err := r.observe(ctx)
	if err != nil {
		reconcileErrors.Inc()
		slog.Warn("库存对账：本轮读取失败", "err", err)
		return
	}
	var toFix []stockObservation
	seen := make(map[int64]struct{}, len(obs))
	for _, o := range obs {
		v := strconv.FormatInt(o.voucher, 10)
		seen[o.voucher] = struct{}{}
		stockGauge.WithLabelValues(v, "db").Set(float64(o.db))
		if o.redisMissing {
			stockGauge.DeleteLabelValues(v, "redis")
			stockGap.DeleteLabelValues(v)
			delete(r.streak, o.voucher)
			continue
		}
		stockGauge.WithLabelValues(v, "redis").Set(float64(o.redis))
		stockGap.WithLabelValues(v).Set(float64(o.gap))
		if o.quiet && o.gap != 0 {
			r.streak[o.voucher]++
			if r.streak[o.voucher] >= fixQuietRounds {
				toFix = append(toFix, o)
			}
		} else {
			delete(r.streak, o.voucher)
		}
	}
	// 已结束超过 1 小时的券：删掉时间序列，避免看板与告警停在最后一个值
	for v := range r.published {
		if _, ok := seen[v]; !ok {
			s := strconv.FormatInt(v, 10)
			stockGauge.DeleteLabelValues(s, "db")
			stockGauge.DeleteLabelValues(s, "redis")
			stockGap.DeleteLabelValues(s)
			delete(r.streak, v)
		}
	}
	r.published = seen

	if len(toFix) == 0 {
		return
	}
	for _, o := range toFix {
		slog.Warn("库存对账：静默窗口内库存不一致", "voucherId", o.voucher, "db", o.db, "redis", o.redis,
			"gap", o.gap, "rounds", r.streak[o.voucher], "autoFix", r.fix)
	}
	if !r.fix {
		return
	}
	unlock, ok := redislock.TryLock(ctx, r.svc.rdb, "lock:job:seckill-reconcile-fix", 30*time.Second)
	if !ok {
		return
	}
	defer unlock()
	for _, o := range toFix {
		r.fixOne(ctx, o)
	}
}

// observe 读取所有在对账范围内的券的 DB 库存、Redis 库存、outbox 条目数，以及消费组 lag。
func (r *reconciler) observe(ctx context.Context) ([]stockObservation, error) {
	s := r.svc
	rows, err := s.db.Query(ctx,
		`SELECT voucher_id, stock FROM tb_seckill_voucher WHERE end_time > LOCALTIMESTAMP - interval '1 hour'`)
	if err != nil {
		return nil, fmt.Errorf("读 DB 库存: %w", err)
	}
	type dbStock struct{ id, stock int64 }
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (dbStock, error) {
		var d dbStock
		var stock int32
		err := row.Scan(&d.id, &stock)
		d.stock = int64(stock)
		return d, err
	})
	if err != nil {
		return nil, fmt.Errorf("读 DB 库存: %w", err)
	}
	if len(list) == 0 {
		return nil, nil
	}

	// Redis 快照：所有券的库存 + 整个 outbox，放在一个 MULTI 里，保证二者是同一时刻的
	pipe := s.rdb.TxPipeline()
	gets := make([]*redis.StringCmd, len(list))
	for i, d := range list {
		gets[i] = pipe.Get(ctx, keys.SeckillStockKey+strconv.FormatInt(d.id, 10))
	}
	outboxCmd := pipe.ZRange(ctx, keys.SeckillOutboxKey, 0, -1)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("读 Redis 库存: %w", err)
	}
	inOutbox := map[int64]int64{}
	for _, m := range outboxCmd.Val() {
		if o, err := parseOutboxMember(m); err == nil {
			inOutbox[o.VoucherID]++
		}
	}

	lag, err := r.consumerLag(ctx)
	if err != nil {
		return nil, fmt.Errorf("计算消费 lag: %w", err)
	}
	consumerLag.Set(float64(lag))

	out := make([]stockObservation, 0, len(list))
	for i, d := range list {
		o := stockObservation{voucher: d.id, db: d.stock, outbox: inOutbox[d.id]}
		raw, err := gets[i].Result()
		if errors.Is(err, redis.Nil) {
			o.redisMissing = true // 券还没预热（或 Redis 数据整体丢失，那是另一类告警）
		} else if v, perr := strconv.ParseInt(raw, 10, 64); err == nil && perr == nil {
			o.redis, o.observedRedis = v, raw
		} else {
			return nil, fmt.Errorf("秒杀库存非法 voucherId=%d: %q %w", d.id, raw, errors.Join(err, perr))
		}
		o.gap = o.db - o.redis - o.outbox
		o.quiet = o.outbox == 0 && lag == 0
		out = append(out, o)
	}
	return out, nil
}

// consumerLag 秒杀订单消费组在全部分区上的积压之和。消费组还没提交过位点的分区按「从最早位点消费」计算。
func (r *reconciler) consumerLag(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client := &kafka.Client{Addr: kafka.TCP(r.brokers...), Timeout: 5 * time.Second}
	topic := keys.SeckillOrderTopic
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return 0, err
	}
	var partitions []int
	for _, t := range meta.Topics {
		if t.Name != topic {
			continue
		}
		if t.Error != nil {
			return 0, t.Error
		}
		for _, p := range t.Partitions {
			partitions = append(partitions, p.ID)
		}
	}
	if len(partitions) == 0 {
		return 0, fmt.Errorf("主题 %s 没有分区元数据", topic)
	}
	reqs := make([]kafka.OffsetRequest, 0, 2*len(partitions))
	for _, p := range partitions {
		reqs = append(reqs, kafka.FirstOffsetOf(p), kafka.LastOffsetOf(p))
	}
	ends, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{topic: reqs}})
	if err != nil {
		return 0, err
	}
	committed, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: keys.SeckillOrderGroup, Topics: map[string][]int{topic: partitions},
	})
	if err != nil {
		return 0, err
	}
	if committed.Error != nil {
		return 0, committed.Error
	}
	commit := map[int]int64{}
	for _, p := range committed.Topics[topic] {
		if p.Error != nil {
			return 0, p.Error
		}
		commit[p.Partition] = p.CommittedOffset
	}
	var lag int64
	for _, p := range ends.Topics[topic] {
		if p.Error != nil {
			return 0, p.Error
		}
		c, ok := commit[p.Partition]
		if !ok || c < 0 {
			c = p.FirstOffset
		}
		if d := p.LastOffset - c; d > 0 {
			lag += d
		}
	}
	return lag, nil
}

// fixOne 以 DB 为准修正 Redis 库存，并补齐一人一单集合。
//
// 一人一单集合只增不减：DB 中有有效订单但集合里没有的用户补进去（防重复购买）；
// 集合里有但 DB 无订单的用户不移除（宁可少卖，不可多卖），只记日志。
func (r *reconciler) fixOne(ctx context.Context, o stockObservation) {
	s := r.svc
	v := strconv.FormatInt(o.voucher, 10)
	n, err := fixStockScript.Run(ctx, s.rdb, []string{keys.SeckillStockKey + v}, o.observedRedis, o.db).Int()
	if err != nil {
		reconcileErrors.Inc()
		slog.Warn("库存对账：修正 Redis 库存失败", "voucherId", o.voucher, "err", err)
		return
	}
	if n == 0 {
		slog.Info("库存对账：观测后库存已变化，本轮放弃修正", "voucherId", o.voucher)
		return
	}
	direction := "up"
	if o.db < o.redis {
		direction = "down"
	}
	reconcileFixed.WithLabelValues(direction).Inc()
	delete(r.streak, o.voucher)
	slog.Warn("库存对账：已以 DB 为准修正 Redis 库存", "voucherId", o.voucher, "from", o.redis, "to", o.db, "direction", direction)
	if direction == "up" {
		s.clearSoldOut(ctx, o.voucher)
	}

	rows, err := s.db.Query(ctx,
		`SELECT DISTINCT user_id FROM tb_voucher_order WHERE voucher_id = $1 AND status IN (1, 2, 3, 5)`, o.voucher)
	if err != nil {
		slog.Warn("库存对账：读取有效订单用户失败", "voucherId", o.voucher, "err", err)
		return
	}
	users, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil || len(users) == 0 {
		return
	}
	members := make([]any, len(users))
	for i, u := range users {
		members[i] = u
	}
	added, err := s.rdb.SAdd(ctx, keys.SeckillOrderKey+v, members...).Result()
	if err != nil {
		slog.Warn("库存对账：补齐一人一单集合失败", "voucherId", o.voucher, "err", err)
		return
	}
	if added > 0 {
		slog.Warn("库存对账：一人一单集合缺失有效订单用户，已补齐", "voucherId", o.voucher, "added", added)
	}
}
