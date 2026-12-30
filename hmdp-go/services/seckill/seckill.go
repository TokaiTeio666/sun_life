package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	"hmdp/pkg/common"
	"hmdp/pkg/kafkax"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
	"hmdp/pkg/ratelimit"
	"hmdp/pkg/web"
)

var (
	seckillRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_requests_total", Help: "秒杀请求结果（success / sold_out / duplicate / not_started / ended / sold_out_flag / idempotent_replay / rate_limited）",
	}, []string{"result"})
	sendFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_seckill_send_failure_total", Help: "订单消息异步发送失败次数（不回滚，条目留在 outbox 由 relay 重发）",
	})
)

// 预热带 label 的指标：没出现过的结果也导出 0 值，告警规则与看板才查得到。
func init() {
	for _, r := range []string{"success", "sold_out", "duplicate", "not_started", "ended", "sold_out_flag", "idempotent_replay", "rate_limited"} {
		seckillRequests.WithLabelValues(r)
	}
}

// seckillScript 原子完成幂等键查重 + 活动时间校验 + 库存校验 + 一人一单 + 扣库存 + 写 outbox（+ 记录幂等键）。
// 返回：0 成功；1 库存不足；2 重复下单；3 未开始；4 已结束；5 幂等键重放（已成功过，直接返回当时的订单号）。
//
// 成功时在同一个脚本里把待发订单写入 seckill:outbox（ZSET，score = 写入时间 ms）：扣减与「待发记录」
// 要么都在、要么都不在。之后进程在发 Kafka 前崩溃，也会被 relay 从 outbox 里捞出来补发（见 outbox.go）。
// 带幂等键时，在同一个脚本里把 orderId 写入 seckill:idem:{userId}:{key}（EX 24h）：扣减与幂等记录要么都在、
// 要么都不在，不存在「扣了库存但重试查不到订单号」的中间态。
// ARGV：voucherId, userId, orderId[, idemRedisKey, idemTTLSeconds]（后两个可选，不传就不做幂等）
var seckillScript = redis.NewScript(`
local voucherId = ARGV[1]
local userId = ARGV[2]
local idemKey = ARGV[4]
if idemKey and idemKey ~= '' and redis.call('exists', idemKey) == 1 then return 5 end
local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId
local timeKey = 'seckill:time:' .. voucherId
local t = redis.call('time')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local times = redis.call('hmget', timeKey, 'begin', 'end')
if times[1] and times[2] then
    if now < tonumber(times[1]) then return 3 end
    if now > tonumber(times[2]) then return 4 end
end
local stock = tonumber(redis.call('get', stockKey))
if (not stock or stock <= 0) then return 1 end
if (redis.call('sismember', orderKey, userId) == 1) then return 2 end
redis.call('incrby', stockKey, -1)
redis.call('sadd', orderKey, userId)
redis.call('zadd', 'seckill:outbox', now, ARGV[3] .. ':' .. userId .. ':' .. voucherId)
if idemKey and idemKey ~= '' then
    redis.call('set', idemKey, ARGV[3], 'EX', ARGV[5])
end
return 0`)

// SeckillOrderMessage 主题 seckill.orders，key = userId（同一用户进同一分区、串行消费）。字段与 Java 版一致。
type SeckillOrderMessage struct {
	ID        int64 `json:"id"`
	UserID    int64 `json:"userId"`
	VoucherID int64 `json:"voucherId"`
}

const soldOutCacheName = "soldOut"

type seckillService struct {
	db      *pgxpool.Pool
	rdb     *redis.Client
	ids     *idWorker
	writer  *kafka.Writer
	soldOut *localcache.Cache[int64, struct{}]
	outbox  outboxConfig
	// limiter 秒杀下单令牌桶（按用户，多副本共享 Redis 桶）；nil = 关闭限流
	limiter *ratelimit.TokenBucket
	// faultExitBeforeSend 故障注入：Lua 成功后按该概率直接退出进程（只在 HMDP_ENV=drill 时非 0）
	faultExitBeforeSend float64
}

func (s *seckillService) routes(rt *web.Router) {
	rt.Public("POST /voucher", s.addVoucher)
	rt.Public("POST /voucher/seckill", s.addSeckillVoucher)
	rt.Public("GET /voucher/list/{shopId}", s.queryVoucherOfShop)
	rt.Login("POST /voucher-order/seckill/{id}", s.seckill)
	rt.Login("GET /voucher-order/status/{orderId}", s.queryOrderStatus)
	rt.Login("POST /voucher-order/pay/{orderId}", s.payOrder)
}

// clearSoldOut 库存回补后删本机售罄标记并通知其他副本，否则补回来的库存卖不出去。
func (s *seckillService) clearSoldOut(ctx context.Context, voucherID int64) {
	s.soldOut.Evict(ctx, voucherID, strconv.FormatInt(voucherID, 10))
}

// ---------------------------------------------------------------- 秒杀下单

func (s *seckillService) seckill(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	voucherID, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	userID := web.CurrentUser(r).ID
	// 令牌桶限流：每个用户一个桶（容量 / 每秒补充数见 SECKILL_RATE_LIMIT_*），挡连点与脚本刷单。
	// 放在最前面：被限流的请求不生成订单号、不查幂等键、不碰秒杀 Lua。限流器本身出错时放行，
	// 由后面的 Lua 暴露 Redis 故障（限流器与秒杀用同一个 Redis，不会出现限流挂了秒杀却能跑的情况）。
	if d, err := s.limiter.Allow(ctx, keys.SeckillRateLimitKey+strconv.FormatInt(userID, 10)); err != nil {
		slog.WarnContext(ctx, "秒杀令牌桶限流器异常，本次放行", "err", err)
	} else if !d.Allowed {
		seckillRequests.WithLabelValues("rate_limited").Inc()
		return nil, web.RateLimited(d.RetryAfter, "操作过于频繁，请稍后再试")
	}
	// 幂等键（可选）：秒杀页每次提交生成一个 UUID，超时重试 / 连点 / 换网络重发复用同一个，放在
	// Idempotency-Key（或 X-Idempotency-Key）请求头里。24h 内重放直接返回第一次成功时的订单号。
	idemValue := r.Header.Get("Idempotency-Key")
	if idemValue == "" {
		idemValue = r.Header.Get("X-Idempotency-Key")
	}
	idemRedisKey := ""
	if idemValue != "" {
		if !validIdemKey(idemValue) {
			return common.Fail("Idempotency-Key 只能是 1~64 位字母、数字、- 或 _"), nil
		}
		idemRedisKey = keys.SeckillIdemKey + strconv.FormatInt(userID, 10) + ":" + idemValue
		// 重放走这里：先查一次比进 Lua 便宜，售罄后的重放也能拿到原来的订单号
		if orderID, ok := s.lookupIdem(ctx, idemRedisKey); ok {
			seckillRequests.WithLabelValues("idempotent_replay").Inc()
			return common.OK(orderID), nil
		}
	}
	// 售罄本地标记：刚确认卖完的券直接返回，不生成订单号、不执行 Lua（单券的 Lua 是单 key 热点）
	if _, soldOut := s.soldOut.Get(voucherID); soldOut {
		seckillRequests.WithLabelValues("sold_out_flag").Inc()
		return common.Fail("库存不足"), nil
	}
	orderID, err := s.ids.NextID(ctx, "order")
	if err != nil {
		return nil, err
	}
	args := []any{voucherID, userID, orderID}
	if idemRedisKey != "" {
		args = append(args, idemRedisKey, int(keys.SeckillIdemTTL.Seconds()))
	}
	res, err := seckillScript.Run(ctx, s.rdb, nil, args...).Int64()
	if err != nil {
		return nil, err
	}
	switch res {
	case 0:
	case 5:
		// 并发的两个同 key 请求：另一个刚刚在 Lua 里成功并写入了订单号
		if id, ok := s.lookupIdem(ctx, idemRedisKey); ok {
			seckillRequests.WithLabelValues("idempotent_replay").Inc()
			return common.OK(id), nil
		}
		seckillRequests.WithLabelValues("duplicate").Inc()
		return common.Fail("请勿重复提交"), nil
	case 1:
		seckillRequests.WithLabelValues("sold_out").Inc()
		s.soldOut.Put(voucherID, struct{}{})
		return common.Fail("库存不足"), nil
	case 2:
		seckillRequests.WithLabelValues("duplicate").Inc()
		return common.Fail("不能重复下单"), nil
	case 3:
		seckillRequests.WithLabelValues("not_started").Inc()
		return common.Fail("秒杀尚未开始"), nil
	case 4:
		seckillRequests.WithLabelValues("ended").Inc()
		return common.Fail("秒杀已经结束"), nil
	default:
		return common.Fail("库存不足"), nil
	}
	seckillRequests.WithLabelValues("success").Inc()
	if s.faultExitBeforeSend > 0 && rand.Float64() < s.faultExitBeforeSend {
		slog.Error("故障注入：Lua 扣减成功后、发送 Kafka 前退出进程", "orderId", orderID)
		os.Exit(1)
	}
	// 异步发送订单消息（acks=all）；成功后在 completion 回调里移除 outbox 条目，失败留给 relay 重发
	msg := orderMessage(order{ID: orderID, UserID: userID, VoucherID: voucherID})
	pctx, span := kafkax.StartProduce(ctx, keys.SeckillOrderTopic, &msg)
	if err := s.writer.WriteMessages(context.WithoutCancel(pctx), msg); err != nil {
		s.onSendComplete([]kafka.Message{msg}, err)
	}
	span.End()
	// 立即返回订单 id，前端轮询 /voucher-order/status/{orderId}
	return common.OK(orderID), nil
}

// validIdemKey 幂等键只允许 1~64 位字母、数字、-、_：拼接进 Redis key 前必须校验，避免客户端塞任意字符串。
func validIdemKey(k string) bool {
	if len(k) == 0 || len(k) > 64 {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// lookupIdem 查幂等键对应的订单号；不存在 / 值不是数字 / Redis 出错都按未命中处理。
func (s *seckillService) lookupIdem(ctx context.Context, idemRedisKey string) (int64, bool) {
	v, err := s.rdb.Get(ctx, idemRedisKey).Result()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			slog.Warn("查询秒杀幂等键失败，按未命中处理", "err", err)
		}
		return 0, false
	}
	orderID, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		slog.Warn("秒杀幂等键的值不是订单号", "value", v, "err", err)
		return 0, false
	}
	return orderID, true
}

func orderMessage(o order) kafka.Message {
	payload, _ := json.Marshal(SeckillOrderMessage(o))
	return kafka.Message{Key: []byte(strconv.FormatInt(o.UserID, 10)), Value: payload}
}

// onSendComplete 异步发送结果回调：成功则批量移除 outbox 条目；失败什么都不回滚。
//
// 以前失败时立即回滚 Redis 库存，但「写超时」可能只是 ack 丢了、消息其实已经落盘：回滚 + 订单照常创建
// 会让 Redis 多出库存。现在失败的条目留在 outbox，由 relay 重发；重发多次仍失败时由 relay 以 DB 主键仲裁作废。
func (s *seckillService) onSendComplete(msgs []kafka.Message, sendErr error) {
	if sendErr != nil {
		sendFailures.Add(float64(len(msgs)))
		slog.Warn("秒杀订单消息发送失败，留在 outbox 等待重发", "count", len(msgs), "err", sendErr)
		return
	}
	members := make([]any, 0, len(msgs))
	for _, m := range msgs {
		o, err := parseOrder(m)
		if err != nil {
			continue
		}
		members = append(members, outboxMember(o))
	}
	if len(members) == 0 {
		return
	}
	// 移除失败也不要紧：relay 会重发一次，消费端主键幂等
	if err := s.rdb.ZRem(context.Background(), keys.SeckillOutboxKey, members...).Err(); err != nil {
		slog.Warn("移除 outbox 条目失败，relay 将重复投递（消费端幂等）", "count", len(members), "err", err)
	}
}

// orderStatusFailed 订单最终没有创建、库存已退回（只存在于 Redis 状态缓存；DB 中对应一条 status=4 的作废订单）。
const orderStatusFailed = -1

// queryOrderStatus -1 = 下单失败（库存已退回，可重新抢购）；0 = 订单尚未创建（消息排队中）；1 未支付；2 已支付；3 已核销；4 已取消；5 退款中；6 已退款。
func (s *seckillService) queryOrderStatus(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	orderID, err := web.PathInt64(r, "orderId")
	if err != nil {
		return nil, err
	}
	if v, err := s.rdb.Get(ctx, keys.OrderStatusKey+strconv.FormatInt(orderID, 10)).Int(); err == nil {
		return common.OK(v), nil
	}
	var status int16
	err = s.db.QueryRow(ctx, `SELECT status FROM tb_voucher_order WHERE id = $1`, orderID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		// 处理中不缓存
		return common.OK(0), nil
	}
	if err != nil {
		return nil, err
	}
	return common.OK(status), nil
}

// payOrder 学习 / 测试用：未支付 → 已支付（已支付的订单不会被超时关单）。
func (s *seckillService) payOrder(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	orderID, err := web.PathInt64(r, "orderId")
	if err != nil {
		return nil, err
	}
	tag, err := s.db.Exec(ctx, `UPDATE tb_voucher_order SET status = 2, pay_time = LOCALTIMESTAMP WHERE id = $1 AND status = 1`, orderID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return common.Fail("订单不存在或状态不允许支付"), nil
	}
	s.rdb.Del(ctx, keys.OrderStatusKey+strconv.FormatInt(orderID, 10))
	return common.OKEmpty(), nil
}

// ---------------------------------------------------------------- 优惠券

type Voucher struct {
	ID          int64             `json:"id"`
	ShopID      *int64            `json:"shopId,omitempty"`
	Title       string            `json:"title"`
	SubTitle    *string           `json:"subTitle,omitempty"`
	Rules       *string           `json:"rules,omitempty"`
	PayValue    int64             `json:"payValue"`
	ActualValue int64             `json:"actualValue"`
	Type        int16             `json:"type"`
	Status      *int16            `json:"status,omitempty"`
	Stock       *int32            `json:"stock,omitempty"`
	BeginTime   *common.LocalTime `json:"beginTime,omitempty"`
	EndTime     *common.LocalTime `json:"endTime,omitempty"`
}

func (s *seckillService) queryVoucherOfShop(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	shopID, err := web.PathInt64(r, "shopId")
	if err != nil {
		return nil, err
	}
	rows, err := s.db.Query(r.Context(),
		`SELECT v.id, v.shop_id, v.title, v.sub_title, v.rules, v.pay_value, v.actual_value, v.type,
		        sv.stock, sv.begin_time, sv.end_time
		 FROM tb_voucher v LEFT JOIN tb_seckill_voucher sv ON v.id = sv.voucher_id
		 WHERE v.shop_id = $1 AND v.status = 1 ORDER BY v.id`, shopID)
	if err != nil {
		return nil, err
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Voucher, error) {
		var v Voucher
		var begin, end common.LocalTime
		err := row.Scan(&v.ID, &v.ShopID, &v.Title, &v.SubTitle, &v.Rules, &v.PayValue, &v.ActualValue, &v.Type,
			&v.Stock, &begin, &end)
		if !begin.IsZero() {
			v.BeginTime = &begin
		}
		if !end.IsZero() {
			v.EndTime = &end
		}
		return v, err
	})
	if err != nil {
		return nil, err
	}
	return common.OK(list), nil
}

type voucherInput struct {
	ShopID      *int64            `json:"shopId"`
	Title       string            `json:"title"`
	SubTitle    *string           `json:"subTitle"`
	Rules       *string           `json:"rules"`
	PayValue    int64             `json:"payValue"`
	ActualValue int64             `json:"actualValue"`
	Type        int16             `json:"type"`
	Status      *int16            `json:"status"`
	Stock       *int32            `json:"stock"`
	BeginTime   *common.LocalTime `json:"beginTime"`
	EndTime     *common.LocalTime `json:"endTime"`
}

func insertVoucher(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, in *voucherInput) (int64, error) {
	status := int16(1)
	if in.Status != nil {
		status = *in.Status
	}
	var id int64
	err := q.QueryRow(ctx,
		`INSERT INTO tb_voucher (shop_id, title, sub_title, rules, pay_value, actual_value, type, status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
		in.ShopID, in.Title, in.SubTitle, in.Rules, in.PayValue, in.ActualValue, in.Type, status).Scan(&id)
	return id, err
}

func (s *seckillService) addVoucher(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	var in voucherInput
	if err := web.DecodeJSON(r, &in); err != nil {
		return nil, err
	}
	id, err := insertVoucher(r.Context(), s.db, &in)
	if err != nil {
		return nil, err
	}
	return common.OK(id), nil
}

// addSeckillVoucher 一个事务写 tb_voucher + tb_seckill_voucher，提交后预热 Redis 库存与活动时间。
func (s *seckillService) addSeckillVoucher(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	var in voucherInput
	if err := web.DecodeJSON(r, &in); err != nil {
		return nil, err
	}
	if in.Stock == nil || in.BeginTime == nil || in.EndTime == nil || in.BeginTime.IsZero() || in.EndTime.IsZero() {
		return common.Fail("秒杀券需要 stock、beginTime、endTime"), nil
	}
	in.Type = 1
	var id int64
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		if id, err = insertVoucher(ctx, tx, &in); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time) VALUES ($1, $2, $3, $4)`,
			id, *in.Stock, *in.BeginTime, *in.EndTime)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := s.rdb.Set(ctx, keys.SeckillStockKey+strconv.FormatInt(id, 10), *in.Stock, 0).Err(); err != nil {
		return nil, err
	}
	if err := cacheSeckillTime(ctx, s.rdb, id, *in.BeginTime, *in.EndTime); err != nil {
		return nil, err
	}
	// 这个 id 之前被请求过（当时券还不存在）的话，副本上可能留有售罄标记
	s.clearSoldOut(ctx, id)
	return common.OK(id), nil
}

// cacheSeckillTime 活动时间（epoch 毫秒）写入 seckill:time:{id}，供 Lua 校验。
func cacheSeckillTime(ctx context.Context, rdb *redis.Client, voucherID int64, begin, end common.LocalTime) error {
	return rdb.HSet(ctx, keys.SeckillTimeKey+strconv.FormatInt(voucherID, 10),
		"begin", strconv.FormatInt(begin.UnixMilli(), 10),
		"end", strconv.FormatInt(end.UnixMilli(), 10)).Err()
}

// warmUpStock 启动时把未过期秒杀券的库存写入 Redis（SETNX：不覆盖已扣减的库存，重启不会「回满」），活动时间每次都同步。
func (s *seckillService) warmUpStock(ctx context.Context) error {
	rows, err := s.db.Query(ctx, `SELECT voucher_id, stock, begin_time, end_time FROM tb_seckill_voucher WHERE end_time > LOCALTIMESTAMP`)
	if err != nil {
		return err
	}
	type sv struct {
		id         int64
		stock      int32
		begin, end common.LocalTime
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (sv, error) {
		var v sv
		err := row.Scan(&v.id, &v.stock, &v.begin, &v.end)
		return v, err
	})
	if err != nil {
		return err
	}
	initialized := 0
	for _, v := range list {
		ok, err := s.rdb.SetNX(ctx, keys.SeckillStockKey+strconv.FormatInt(v.id, 10), v.stock, 0).Result()
		if err != nil {
			return err
		}
		if ok {
			initialized++
		}
		if err := cacheSeckillTime(ctx, s.rdb, v.id, v.begin, v.end); err != nil {
			return err
		}
	}
	slog.Info("秒杀库存预热完成", "vouchers", len(list), "initialized", initialized)
	return nil
}
