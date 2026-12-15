package main

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// rateLimiter 群聊发送/已读的令牌桶限流。
// 优先使用 Redis Lua 做跨副本共享限流；Redis 不可用时退回本副本内存令牌桶（fail-open，不阻断聊天）。
type rateLimiter struct {
	rdb   *redis.Client
	mu    sync.Mutex
	local map[string]*tokenBucket
	now   func() time.Time
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

const tokenBucketScript = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then tokens = burst end
if ts == nil then ts = now end
local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(burst, tokens + elapsed * rate)
if tokens < 1 then
  redis.call('HSET', key, 'tokens', tokens, 'ts', now)
  redis.call('PEXPIRE', key, ttl)
  return 0
end
tokens = tokens - 1
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, ttl)
return 1
`

func newRateLimiter(rdb *redis.Client) *rateLimiter {
	return &rateLimiter{rdb: rdb, local: make(map[string]*tokenBucket), now: time.Now}
}

// Allow 消耗 1 个令牌；返回 false 表示本次请求被限流。
func (l *rateLimiter) Allow(ctx context.Context, key string, rate float64, burst int) bool {
	if l == nil {
		return true
	}
	if rate <= 0 || burst <= 0 {
		rate, burst = 1, 1
	}
	if l.rdb != nil {
		now := l.now().UnixMilli()
		ttl := int64(10 * 60 * 1000)
		ok, err := l.rdb.Eval(ctx, tokenBucketScript, []string{key},
			rate, burst, now, ttl).Int()
		if err == nil {
			return ok == 1
		}
		rateLimitFallbacks.Inc()
		slog.Warn("Redis 限流失败，降级为本机限流", "key", key, "err", err)
	}
	return l.allowLocal(key, rate, burst)
}

func (l *rateLimiter) allowLocal(key string, rate float64, burst int) bool {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	// 简单清理，防止本地 map 无限增长
	if len(l.local) > 10000 {
		for k, b := range l.local {
			if now.Sub(b.last) > 10*time.Minute {
				delete(l.local, k)
			}
		}
	}
	b := l.local[key]
	if b == nil {
		b = &tokenBucket{tokens: float64(burst), last: now}
		l.local[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = minFloat(float64(burst), b.tokens+elapsed*rate)
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func minFloat(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
