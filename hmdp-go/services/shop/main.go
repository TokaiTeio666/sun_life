// shop-service：商铺详情（本地缓存 → 布隆过滤器 → Redis 互斥重建 → DB 并发闸）、附近商铺（GEO）、商铺类型。
//
// 读多写少的最大热点：首页和详情页每次打开都会调。拥有的表：tb_shop、tb_shop_type。
package main

import (
	"log/slog"
	"os"
	"strconv"
	"time"

	"hmdp/pkg/config"
	"hmdp/pkg/infra"
	"hmdp/pkg/localcache"
	"hmdp/pkg/redislock"
	"hmdp/pkg/telemetry"
	"hmdp/pkg/web"
)

const app = "shop-service"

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

	poolMax := config.Int("DB_POOL_MAX", 20)
	db, err := infra.NewPG(ctx, poolMax)
	if err != nil {
		return err
	}
	defer db.Close()
	rdb, err := infra.NewRedis(ctx)
	if err != nil {
		return err
	}
	defer rdb.Close()

	bloom, err := NewBloomFilter(rdb, config.Int64("BLOOM_EXPECTED_INSERTIONS", 1_000_000), config.Float("BLOOM_FPP", 0.01))
	if err != nil {
		return err
	}

	bc := localcache.NewBroadcaster(rdb)
	go bc.Run(ctx)
	auth := web.NewAuth(rdb, bc, config.Seconds("LOGIN_LOCAL_CACHE_SECONDS", 15), config.Int("LOGIN_LOCAL_CACHE_MAX_SIZE", 200000))

	localTTL := time.Duration(0)
	if config.Bool("LOCAL_CACHE_ENABLED", true) {
		localTTL = config.Seconds("LOCAL_CACHE_TTL_SECONDS", 10)
	}
	localSize := config.Int("LOCAL_CACHE_MAX_SIZE", 10000)
	h := &handler{
		db:           db,
		rdb:          rdb,
		gate:         infra.NewDbGate(config.Int("DB_GATE_PERMITS", -1), poolMax),
		bloom:        bloom,
		cacheEnabled: config.Bool("HMDP_CACHE_ENABLED", true),
		// 本地缓存在更新店铺时通过 Redis 广播在所有副本上失效（广播 key 为店铺 id）
		shopLocal: localcache.New[int64, *Shop]("shop", localSize, localTTL, bc, parseInt64),
		typeLocal: localcache.New[string, []ShopType]("shopType", 1, localTTL, bc, localcache.StringKey),
	}

	// 布隆过滤器：启动时登记 key 并预热，之后定时增量同步（每个副本都同步，位图写入是幂等的）
	if err := bloom.RetireOtherKeys(ctx); err != nil {
		slog.Warn("布隆过滤器旧位图清理失败，不影响使用", "err", err)
	}
	syncer := &bloomSyncer{h: h}
	go redislock.RunEvery(ctx, rdb, "", 0, config.Millis("BLOOM_SYNC_INTERVAL_MS", 60000), syncer.sync)

	rt := web.NewRouter(auth)
	h.routes(rt)
	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8092"), config.Str("MGMT_ADDR", ":9092"), rt.Handler(app))
}

func parseInt64(s string) (int64, bool) {
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil
}
