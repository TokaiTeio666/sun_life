// seckill-service：优惠券、秒杀下单（Lua 原子扣减 + Kafka 异步下单）、订单状态 / 支付、超时关单。
//
// 流量最集中的写热点，独立部署后可以单独扩容、单独限流，故障不影响浏览类接口。
// 拥有的表：tb_voucher、tb_seckill_voucher、tb_voucher_order。
package main

import (
	"context"
	"log/slog"
	"os"
	"strconv"

	"hmdp/pkg/config"
	"hmdp/pkg/infra"
	"hmdp/pkg/kafkax"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
	"hmdp/pkg/ratelimit"
	"hmdp/pkg/redislock"
	"hmdp/pkg/telemetry"
	"hmdp/pkg/web"
)

const app = "seckill-service"

func main() {
	web.SetupLogging(app)
	if err := run(); err != nil {
		slog.Error("启动失败", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := web.SignalContext()
	defer stop()
	defer telemetry.Init(ctx, app)()

	db, err := infra.NewPG(ctx, 20)
	if err != nil {
		return err
	}
	defer db.Close()
	rdb, err := infra.NewRedis(ctx)
	if err != nil {
		return err
	}
	defer rdb.Close()

	brokers := kafkax.Brokers()
	if err := kafkax.EnsureTopics(ctx, brokers,
		kafkax.Topic(keys.SeckillOrderTopic, config.Int("SECKILL_PARTITIONS", 12)),
		kafkax.Topic(keys.SeckillOrderDLTTopic, 1),
	); err != nil {
		return err
	}

	bc := localcache.NewBroadcaster(rdb)
	go bc.Run(ctx)
	auth := web.NewAuth(rdb, bc, config.Seconds("LOGIN_LOCAL_CACHE_SECONDS", 15), config.Int("LOGIN_LOCAL_CACHE_MAX_SIZE", 200000))

	soldOutTTL := config.Seconds("SECKILL_SOLDOUT_TTL_SECONDS", 5)
	if !config.Bool("SECKILL_SOLDOUT_FLAG", true) {
		soldOutTTL = 0
	}
	svc := &seckillService{
		db:      db,
		rdb:     rdb,
		ids:     newIDWorker(rdb, config.Str("ORDER_ID_MODE", "local")),
		soldOut: localcache.New[int64, struct{}](soldOutCacheName, 100000, soldOutTTL, bc, parseInt64),
		outbox: outboxConfig{
			ResendAfter: config.Seconds("SECKILL_OUTBOX_RESEND_AFTER_SECONDS", 20),
			GiveUp:      config.Seconds("SECKILL_OUTBOX_GIVEUP_SECONDS", 300),
			Batch:       config.Int("SECKILL_OUTBOX_BATCH", 500),
		},
		// 令牌桶限流：每个用户一个桶，容量 5（可连点 5 次）/ 每秒补 2 个；容量 <= 0 关闭（压测时用）
		limiter: ratelimit.NewTokenBucket(rdb,
			config.Int("SECKILL_RATE_LIMIT_CAPACITY", 5),
			config.Int("SECKILL_RATE_LIMIT_REFILL_PER_SECOND", 2),
		),
	}
	if svc.limiter != nil {
		slog.Info("秒杀令牌桶限流已开启",
			"capacity", config.Int("SECKILL_RATE_LIMIT_CAPACITY", 5),
			"refillPerSecond", config.Int("SECKILL_RATE_LIMIT_REFILL_PER_SECOND", 2))
	} else {
		slog.Warn("秒杀令牌桶限流已关闭（SECKILL_RATE_LIMIT_CAPACITY / SECKILL_RATE_LIMIT_REFILL_PER_SECOND <= 0）")
	}
	// 故障注入只在演练环境生效，避免误配到生产
	if config.Str("HMDP_ENV", "") == "drill" {
		svc.faultExitBeforeSend = config.Float("SECKILL_FAULT_EXIT_BEFORE_SEND", 0)
		if svc.faultExitBeforeSend > 0 {
			slog.Warn("故障注入已开启：Lua 成功后按概率退出进程", "probability", svc.faultExitBeforeSend)
		}
	}
	svc.writer = kafkax.NewAsyncWriter(brokers, keys.SeckillOrderTopic, svc.onSendComplete)
	defer svc.writer.Close()
	relayWriter := kafkax.NewSyncWriter(brokers, keys.SeckillOrderTopic)
	defer relayWriter.Close()
	dlt := kafkax.NewSyncWriter(brokers, keys.SeckillOrderDLTTopic)
	defer dlt.Close()

	idCtx, stopIDs := context.WithCancel(context.Background())
	idDone := make(chan struct{})
	go func() { svc.ids.Run(idCtx); close(idDone) }()
	defer func() { stopIDs(); <-idDone }() // 停机时最后释放机器号

	if err := svc.warmUpStock(ctx); err != nil {
		slog.Warn("秒杀库存预热失败", "err", err)
	}

	consumer := &orderConsumer{svc: svc, dlt: dlt}
	for i := 0; i < config.Int("SECKILL_CONSUMER_CONCURRENCY", 3); i++ {
		go consumer.run(ctx, kafkax.NewReader(brokers, keys.SeckillOrderTopic, keys.SeckillOrderGroup))
	}
	go consumeDLT(ctx, kafkax.NewReader(brokers, keys.SeckillOrderDLTTopic, keys.SeckillOrderDLTGroup))

	timeoutMinutes := config.Int("ORDER_TIMEOUT_MINUTES", 30)
	scan := config.Millis("ORDER_TIMEOUT_SCAN_MS", 60000)
	go redislock.RunEvery(ctx, rdb, "lock:job:order-timeout", scan, scan, func(ctx context.Context) {
		svc.closeTimeoutOrders(ctx, timeoutMinutes)
	})

	// outbox：每个副本更新指标；relay 抢锁，同一时刻只有一个副本重发 / 作废
	relayEvery := config.Seconds("SECKILL_OUTBOX_RELAY_SECONDS", 5)
	go redislock.RunEvery(ctx, rdb, "", relayEvery, relayEvery, svc.refreshOutboxMetrics)
	go redislock.RunEvery(ctx, rdb, "lock:job:seckill-outbox", relayEvery, relayEvery, func(ctx context.Context) {
		svc.relayOutbox(ctx, relayWriter)
	})

	// 库存对账：每个副本导出指标；SECKILL_RECONCILE_FIX=true 时抢锁修正（默认只告警）
	rec := newReconciler(svc, brokers, config.Bool("SECKILL_RECONCILE_FIX", false))
	reconcileEvery := config.Seconds("SECKILL_RECONCILE_SECONDS", 15)
	go redislock.RunEvery(ctx, rdb, "", reconcileEvery, reconcileEvery, rec.round)

	rt := web.NewRouter(auth)
	svc.routes(rt)
	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8094"), config.Str("MGMT_ADDR", ":9094"), rt.Handler(app))
}

func parseInt64(s string) (int64, bool) {
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil
}
