// Package keys 是 Redis key 约定，与 Java 版 RedisConstants 保持一致，
// 迁移期间新老实例可以共用同一个 Redis（登录态、库存、Feed 收件箱等）。
package keys

import "time"

const (
	LoginCodeKey         = "login:code:"
	LoginCodeTTL         = 2 * time.Minute
	LoginUserKey         = "login:token:"
	LoginUserTTL         = 36000 * time.Minute
	LoginRefreshAtField  = "refreshAt"
	LoginRefreshInterval = 30 * time.Minute
	LoginCodeLimitPhone  = "limit:code:phone:"
	LoginCodeLimitIP     = "limit:code:ip:"
	CacheNullTTL         = 2 * time.Minute
	CacheShopTTL         = 30 * time.Minute
	CacheShopKey         = "cache:shop:"
	ShopTypeListKey      = "shopTypeList"
	SeckillStockKey      = "seckill:stock:"
	SeckillOrderKey      = "seckill:order:"
	SeckillTimeKey       = "seckill:time:"
	// SeckillOutboxKey 秒杀待发订单（ZSET，member = "orderId:userId:voucherId"，score = 写入时间 ms）。
	// 名字写死在 seckill Lua 里，改名要同步改脚本。
	SeckillOutboxKey      = "seckill:outbox"
	BlogLikedBitKey       = "blog:liked:bit:"
	BlogLikedTopKey       = "blog:liked:top:"
	BlogLikedTopLimit     = 1000
	BlogLikeDeltaKey      = "blog:like:delta"
	BlogLikeDeltaFlushing = "blog:like:delta:flushing"
	BlogUVKey             = "uv:blog:"
	FeedKey               = "feed:"
	ShopGeoKey            = "shop:geo:"
	UserSignKey           = "sign:"
	FollowsKey            = "follows:"
	CacheHotBlogKey       = "cache:blog:hot:"
	CacheHotBlogTTL       = 60 * time.Second
	CacheBlogSummaryKey   = "cache:blog:summary:"
	FeedMaxSize           = 1000
	FeedOutboxKey         = "outbox:"
	FeedOutboxMaxSize     = 1000
	FeedBigVKey           = "feed:bigv"
	OrderStatusKey        = "order:status:"
	OrderStatusTTL        = 5 * time.Minute

	// SeckillRateLimitKey 秒杀下单令牌桶（按用户）：ratelimit:seckill:user:{userId}，桶状态是 HASH（tokens / ts）。
	SeckillRateLimitKey = "ratelimit:seckill:user:"

	// SeckillIdemKey 秒杀下单幂等键：seckill:idem:{userId}:{Idempotency-Key} → 成功下单返回的 orderId。
	// 客户端（秒杀页）每次提交生成一个 UUID，超时重试 / 连点复用同一个，24h 内重放都返回同一个订单号。
	SeckillIdemKey = "seckill:idem:"
	SeckillIdemTTL = 24 * time.Hour

	// LocalCacheChannel 本地缓存失效广播频道（Redis Pub/Sub），消息体 "缓存名|key"。
	LocalCacheChannel = "hmdp:local-cache:evict"
)

// Kafka 主题与消费者组，与 Java 版 KafkaConstants 一致。
const (
	SeckillOrderTopic    = "seckill.orders"
	SeckillOrderDLTTopic = "seckill.orders.DLT"
	SeckillOrderGroup    = "seckill-order-group"
	SeckillOrderDLTGroup = "seckill-order-dlt-group"
	BlogPublishedTopic   = "blog.published"
	FeedFanoutGroup      = "feed-fanout-group"
)
