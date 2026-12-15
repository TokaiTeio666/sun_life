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

	// LocalCacheChannel 本地缓存失效广播频道（Redis Pub/Sub），消息体 "缓存名|key"。
	LocalCacheChannel = "hmdp:local-cache:evict"

	// IMChannel 私信实时投递广播频道（Redis Pub/Sub）。
	// 每个 im-service 副本都订阅，收到后只投递给本机持有的 WebSocket 连接；
	// 消息本身已落库，广播丢失时接收方下次拉取历史 / 重连即可补上。
	IMChannel = "hmdp:im:deliver"

	// IMGroupChannel 群消息实时投递广播频道（Redis Pub/Sub）。
	// envelope 带 groupId、活跃成员 userIds 和要转发给客户端的帧；每个副本只投本机连接。
	IMGroupChannel = "hmdp:im:group:deliver"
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
