package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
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
	"hmdp/pkg/web"
)

var (
	seckillRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_requests_total", Help: "秒杀请求结果（success / sold_out / duplicate / not_started / ended / sold_out_flag）",
	}, []string{"result"})
	sendFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_seckill_send_failure_total", Help: "订单消息发送失败（rollback=ok 表示库存已回滚）",
	}, []string{"rollback"})
)

// 预热带 label 的指标：没出现过的结果也导出 0 值，告警规则（如 rollback="failed"）与看板才查得到。
func init() {
	for _, r := range []string{"success", "sold_out", "duplicate", "not_started", "ended", "sold_out_flag"} {
		seckillRequests.WithLabelValues(r)
	}
	sendFailures.WithLabelValues("ok")
	sendFailures.WithLabelValues("failed")
}

// seckillScript 原子完成活动时间校验 + 库存校验 + 一人一单 + 扣库存。
// 返回：0 成功；1 库存不足；2 重复下单；3 未开始；4 已结束。与 Java 版 seckill.lua 相同。
var seckillScript = redis.NewScript(`
local voucherId = ARGV[1]
local userId = ARGV[2]
local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId
local timeKey = 'seckill:time:' .. voucherId
local times = redis.call('hmget', timeKey, 'begin', 'end')
if times[1] and times[2] then
    local t = redis.call('time')
    local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    if now < tonumber(times[1]) then return 3 end
    if now > tonumber(times[2]) then return 4 end
end
local stock = tonumber(redis.call('get', stockKey))
if (not stock or stock <= 0) then return 1 end
if (redis.call('sismember', orderKey, userId) == 1) then return 2 end
redis.call('incrby', stockKey, -1)
redis.call('sadd', orderKey, userId)
return 0`)

// rollbackScript 消息投递失败时的补偿：回滚库存、移除去重标记。
var rollbackScript = redis.NewScript(`
redis.call('incrby', 'seckill:stock:' .. ARGV[1], 1)
redis.call('srem', 'seckill:order:' .. ARGV[1], ARGV[2])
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
	// 售罄本地标记：刚确认卖完的券直接返回，不生成订单号、不执行 Lua（单券的 Lua 是单 key 热点）
	if _, soldOut := s.soldOut.Get(voucherID); soldOut {
		seckillRequests.WithLabelValues("sold_out_flag").Inc()
		return common.Fail("库存不足"), nil
	}
	orderID, err := s.ids.NextID(ctx, "order")
	if err != nil {
		return nil, err
	}
	res, err := seckillScript.Run(ctx, s.rdb, nil, voucherID, userID, orderID).Int64()
	if err != nil {
		return nil, err
	}
	switch res {
	case 0:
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
	// 异步发送订单消息（acks=all）；发送失败在 completion 回调里回滚 Lua 扣减
	payload, _ := json.Marshal(SeckillOrderMessage{ID: orderID, UserID: userID, VoucherID: voucherID})
	msg := kafka.Message{Key: []byte(strconv.FormatInt(userID, 10)), Value: payload}
	pctx, span := kafkax.StartProduce(ctx, keys.SeckillOrderTopic, &msg)
	if err := s.writer.WriteMessages(context.WithoutCancel(pctx), msg); err != nil {
		s.onSendFailure([]kafka.Message{msg}, err)
	}
	span.End()
	// 立即返回订单 id，前端轮询 /voucher-order/status/{orderId}
	return common.OK(orderID), nil
}

// onSendFailure 发送失败：回滚 Redis 库存与去重标记，避免「扣了库存却没有订单」。
func (s *seckillService) onSendFailure(msgs []kafka.Message, sendErr error) {
	if sendErr == nil {
		return
	}
	ctx := context.Background()
	for _, m := range msgs {
		var o SeckillOrderMessage
		if err := json.Unmarshal(m.Value, &o); err != nil {
			continue
		}
		slog.Error("秒杀订单消息发送失败，回滚库存", "voucherId", o.VoucherID, "userId", o.UserID, "orderId", o.ID, "err", sendErr)
		if err := rollbackScript.Run(ctx, s.rdb, nil, o.VoucherID, o.UserID).Err(); err != nil {
			sendFailures.WithLabelValues("failed").Inc()
			slog.Error("库存回滚失败，需人工核对", "voucherId", o.VoucherID, "userId", o.UserID, "orderId", o.ID, "err", err)
			continue
		}
		sendFailures.WithLabelValues("ok").Inc()
		s.clearSoldOut(ctx, o.VoucherID)
		// 接口已经把订单号返回给用户：标记下单失败，前端轮询拿到 -1 后提示「下单失败，请重试」，
		// 而不是一直显示排队中（库存与一人一单标记已退回，用户可以重新抢购）
		if err := s.rdb.Set(ctx, keys.OrderStatusKey+strconv.FormatInt(o.ID, 10), orderStatusFailed, keys.OrderStatusTTL).Err(); err != nil {
			slog.Warn("写下单失败状态失败", "orderId", o.ID, "err", err)
		}
	}
}

// orderStatusFailed 订单消息最终没发出去、已回滚库存（只存在于 Redis 状态缓存，不落库）。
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
