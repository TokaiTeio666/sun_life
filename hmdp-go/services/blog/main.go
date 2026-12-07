// blog-service：探店笔记、点赞（Redis 位图 + 异步回写）、UV、关注、关注 Feed（推拉结合 + Kafka 分发）、图片上传。
//
// 拥有的表：tb_blog、tb_blog_comments、tb_follow。作者信息通过 user-service 内部接口批量获取。
package main

import (
	"log/slog"
	"os"
	"strconv"
	"time"

	"hmdp/pkg/config"
	"hmdp/pkg/infra"
	"hmdp/pkg/kafkax"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
	"hmdp/pkg/redislock"
	"hmdp/pkg/telemetry"
	"hmdp/pkg/web"
)

const app = "blog-service"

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
	if err := kafkax.EnsureTopics(ctx, brokers, kafkax.Topic(keys.BlogPublishedTopic, config.Int("FEED_PARTITIONS", 3))); err != nil {
		return err
	}
	writer := kafkax.NewAsyncWriter(brokers, keys.BlogPublishedTopic, feedWriteCompletion)
	defer writer.Close()

	bc := localcache.NewBroadcaster(rdb)
	go bc.Run(ctx)
	auth := web.NewAuth(rdb, bc, config.Seconds("LOGIN_LOCAL_CACHE_SECONDS", 15), config.Int("LOGIN_LOCAL_CACHE_MAX_SIZE", 200000))

	users := newUserClient(config.Str("USER_SERVICE_URL", "http://127.0.0.1:8091"), userClientConfig{
		Timeout:       config.Millis("USER_CLIENT_TIMEOUT_MS", 300),
		BreakerOpen:   config.Seconds("USER_CLIENT_BREAKER_OPEN_SECONDS", 30),
		FallbackTTL:   config.Seconds("USER_CLIENT_FALLBACK_TTL_SECONDS", 60),
		FallbackSize:  config.Int("USER_CLIENT_FALLBACK_MAX_SIZE", 100000),
		RetryRatio:    config.Float("USER_CLIENT_RETRY_RATIO", 0.1),
		RetryMaxBurst: 10,
	})
	go users.watchDegrade(ctx, rdb, bc)
	feed := &feedService{
		db:            db,
		rdb:           rdb,
		writer:        writer,
		asyncPush:     config.Bool("FEED_ASYNC_PUSH", true),
		bigvThreshold: config.Int("FEED_BIGV_THRESHOLD", 5000),
		pushBatchSize: config.Int("FEED_PUSH_BATCH_SIZE", 1000),
		followedBigVsC: localcache.New[int64, map[string]struct{}](bigvCacheName,
			config.Int("FEED_BIGV_LOCAL_CACHE_MAX_SIZE", 200000), config.Seconds("FEED_BIGV_LOCAL_CACHE_SECONDS", 5), bc, parseInt64),
	}

	localTTL := time.Duration(0)
	if config.Bool("LOCAL_CACHE_ENABLED", true) {
		localTTL = config.Seconds("LOCAL_CACHE_TTL_SECONDS", 10)
	}
	summaryTTL := config.Seconds("BLOG_SUMMARY_CACHE_SECONDS", 60)
	summaryLocalTTL := time.Duration(0)
	if summaryTTL > 0 {
		summaryLocalTTL = config.Seconds("BLOG_SUMMARY_LOCAL_TTL_SECONDS", 10)
	}
	blogs := &blogService{
		db:            db,
		rdb:           rdb,
		users:         users,
		feed:          feed,
		listContent:   config.Bool("BLOG_LIST_CONTENT", false),
		likeAsync:     config.Bool("LIKE_ASYNC_FLUSH", true),
		summaryTTL:    summaryTTL,
		hotLocal:      localcache.New[int, []Blog]("blogHot", 1000, localTTL, nil, nil),
		summaryLocal:  localcache.New[int64, Blog]("blogSummary", config.Int("BLOG_SUMMARY_LOCAL_MAX_SIZE", 50000), summaryLocalTTL, nil, nil),
		existingBlogs: localcache.New[int64, struct{}]("blogExists", 200000, 10*time.Minute, nil, nil),
	}
	follows := &followService{db: db, rdb: rdb, users: users, feed: feed}
	uploads := &uploadService{root: config.Str("HMDP_UPLOAD_DIR", "./upload")}

	// Feed 分发消费者（与开关无关、始终运行：开关关掉后之前发出的消息仍要消费完）
	for i := 0; i < config.Int("FEED_CONSUMER_CONCURRENCY", 2); i++ {
		go feed.consume(ctx, kafkax.NewReader(brokers, keys.BlogPublishedTopic, keys.FeedFanoutGroup))
	}
	// 点赞数回写：多副本只有一个执行
	flusher := &likeFlusher{db: db, rdb: rdb}
	interval := config.Millis("LIKE_FLUSH_INTERVAL_MS", 5000)
	go redislock.RunEvery(ctx, rdb, "lock:job:like-flush", interval, interval, flusher.flush)

	rt := web.NewRouter(auth)
	blogs.routes(rt)
	follows.routes(rt)
	uploads.routes(rt)
	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8093"), config.Str("MGMT_ADDR", ":9093"), rt.Handler(app))
}

func parseInt64(s string) (int64, bool) {
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil
}
