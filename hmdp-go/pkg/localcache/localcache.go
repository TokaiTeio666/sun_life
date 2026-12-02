// Package localcache 是多级缓存的第一级（进程内短 TTL 缓存）与跨副本失效广播。
//
// 与 Java 版 Caffeine + LocalCacheBroadcaster 的语义一致：写操作删除本地缓存后，通过 Redis Pub/Sub
// 频道 hmdp:local-cache:evict 通知其他副本（消息体 "缓存名|key"）；广播丢失时由短 TTL 兜底。
// 频道是所有服务共用的，所以 user-service 退出登录也能让其他服务里缓存的登录态失效。
package localcache

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/keys"
)

// Broadcaster 订阅失效频道，把消息分发给登记过的缓存。
type Broadcaster struct {
	rdb      *redis.Client
	mu       sync.RWMutex
	evictors map[string]func(key string)
}

func NewBroadcaster(rdb *redis.Client) *Broadcaster {
	return &Broadcaster{rdb: rdb, evictors: map[string]func(string){}}
}

func (b *Broadcaster) Register(name string, evict func(key string)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.evictors[name] = evict
}

// Broadcast 发送失效通知；失败只记日志，其他副本在 TTL 到期后自然失效。
func (b *Broadcaster) Broadcast(ctx context.Context, name, key string) {
	if err := b.rdb.Publish(ctx, keys.LocalCacheChannel, name+"|"+key).Err(); err != nil {
		slog.Warn("本地缓存失效广播发送失败，其他副本将在 TTL 到期后失效", "cache", name, "err", err)
	}
}

// Run 阻塞订阅频道，直到 ctx 结束。go-redis 的 PubSub 断线会自动重连。
func (b *Broadcaster) Run(ctx context.Context) {
	sub := b.rdb.Subscribe(ctx, keys.LocalCacheChannel)
	defer sub.Close()
	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			name, key, found := strings.Cut(msg.Payload, "|")
			if !found || name == "" {
				continue
			}
			b.mu.RLock()
			evict := b.evictors[name]
			b.mu.RUnlock()
			if evict != nil {
				evict(key)
			}
		}
	}
}

// Cache 带 TTL 与容量上限的 LRU；ttl 或 size <= 0 时关闭（所有操作都是空操作）。
type Cache[K comparable, V any] struct {
	name string
	lru  *expirable.LRU[K, V]
	bc   *Broadcaster
}

// New 创建缓存并登记到广播器。parseKey 把广播消息里的字符串 key 转回 K（失败返回 false）。
func New[K comparable, V any](name string, size int, ttl time.Duration, bc *Broadcaster, parseKey func(string) (K, bool)) *Cache[K, V] {
	c := &Cache[K, V]{name: name, bc: bc}
	if size > 0 && ttl > 0 {
		c.lru = expirable.NewLRU[K, V](size, nil, ttl)
	}
	if bc != nil && parseKey != nil {
		bc.Register(name, func(s string) {
			if k, ok := parseKey(s); ok {
				c.EvictLocal(k)
			}
		})
	}
	return c
}

func (c *Cache[K, V]) Enabled() bool { return c != nil && c.lru != nil }

func (c *Cache[K, V]) Get(k K) (V, bool) {
	if !c.Enabled() {
		var zero V
		return zero, false
	}
	return c.lru.Get(k)
}

func (c *Cache[K, V]) Put(k K, v V) {
	if c.Enabled() {
		c.lru.Add(k, v)
	}
}

func (c *Cache[K, V]) EvictLocal(k K) {
	if c.Enabled() {
		c.lru.Remove(k)
	}
}

// Evict 删除本机缓存并广播给其他副本（缓存关闭时也广播：其他副本可能开着）。
func (c *Cache[K, V]) Evict(ctx context.Context, k K, keyString string) {
	c.EvictLocal(k)
	if c.bc != nil {
		c.bc.Broadcast(ctx, c.name, keyString)
	}
}

// StringKey 用于 key 本身就是字符串的缓存。
func StringKey(s string) (string, bool) { return s, true }
