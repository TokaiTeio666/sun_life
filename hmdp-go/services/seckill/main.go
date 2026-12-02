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

	"github.com/segmentio/kafka-go"

	"hmdp/pkg/config"
	"hmdp/pkg/infra"
	"hmdp/pkg/kafkax"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
	"hmdp/pkg/redislock"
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
		kafka.TopicConfig{Topic: keys.SeckillOrderTopic, NumPartitions: config.Int("SECKILL_PARTITIONS", 12), ReplicationFactor: 1},
		kafka.TopicConfig{Topic: keys.SeckillOrderDLTTopic, NumPartitions: 1, ReplicationFactor: 1},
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
	}
	svc.writer = kafkax.NewAsyncWriter(brokers, keys.SeckillOrderTopic, svc.onSendFailure)
	defer svc.writer.Close()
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

	rt := web.NewRouter(auth)
	svc.routes(rt)
	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8094"), config.Str("MGMT_ADDR", ":9094"), rt.Handler(app))
}

func parseInt64(s string) (int64, bool) {
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil
}
