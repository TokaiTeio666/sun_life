// Package ratelimit 基于 Redis 的令牌桶限流：多副本共享同一个桶，Lua 原子完成「补令牌 → 判断 → 扣令牌」。
//
// 算法：桶容量 capacity（允许的突发请求数），之后每秒匀速补 refillPerSec 个令牌；拿不到令牌的请求被拒绝，
// 并返回还需要等多久。桶状态存在一个 HASH 里（tokens = 毫令牌，ts = 上次补充时间 ms），时间取 Redis 的 TIME，
// 不受各副本本地时钟偏差影响。计算全部用整数（1 令牌 = 1000 毫令牌），没有浮点误差；
// key 带 TTL（= 从空桶补满所需秒数 + 1），空闲到令牌肯定补满之后自动消失，下次出现时就是满桶，结果等价。
package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Decision 一次限流判断的结果。
type Decision struct {
	Allowed    bool
	Remaining  int           // 本次扣减后的剩余令牌（向下取整，可用于响应头 / 调试）
	RetryAfter time.Duration // 被拒绝时：至少等多久才会有 1 个令牌；放行时为 0
}

// tokenBucketScript KEYS[1] = 桶 key；ARGV[1] = 容量（令牌），ARGV[2] = 每秒补充令牌数，ARGV[3] = TTL（秒），
// ARGV[4]（可选）= 当前毫秒时间戳，仅测试注入假时钟用（miniredis 的 Lua TIME 不随 FastForward 前进）；
// 不传时用 Redis 的 TIME，避免各副本本地时钟偏差。返回 {是否放行(1/0), 剩余整数令牌, 被拒时还需等待的毫秒数}。
var tokenBucketScript = redis.NewScript(`
local capacity = tonumber(ARGV[1]) * 1000   -- 桶容量，单位毫令牌
local refill = tonumber(ARGV[2])            -- 每毫秒补充的毫令牌数（数值上恰好 = 每秒令牌数）
local cost = 1000                           -- 每次请求消耗 1 个令牌
local key = KEYS[1]
local now
if ARGV[4] and ARGV[4] ~= '' then
    now = tonumber(ARGV[4])
else
    local t = redis.call('time')
    now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local buf = redis.call('hmget', key, 'tokens', 'ts')
local tokens = tonumber(buf[1])
local ts = tonumber(buf[2])
if tokens == nil or ts == nil then
    tokens = capacity
    ts = now
end
if now > ts then
    tokens = math.min(capacity, tokens + (now - ts) * refill)
    ts = now
end
local allowed = 0
local waitMs = 0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    waitMs = math.ceil((cost - tokens) / refill)
end
redis.call('hset', key, 'tokens', string.format('%d', tokens), 'ts', string.format('%d', ts))
redis.call('pexpire', key, tonumber(ARGV[3]) * 1000)
return {allowed, math.floor(tokens / 1000), waitMs}
`)

// TokenBucket 一个限流规则：所有 key 共用一个桶规格（容量 + 补充速率），不同 key 的桶互相独立。
type TokenBucket struct {
	rdb        *redis.Client
	capacity   int
	refill     int // 每秒补充的令牌数
	ttlSeconds int
	nowMs      func() int64 // 仅测试注入假时钟；nil = 用 Redis TIME
}

// NewTokenBucket capacity = 桶容量（突发上限），refillPerSec = 每秒补充的令牌数。
// 任一参数 <= 0 时返回 nil，表示关闭限流；nil 接收者的 Allow 永远放行。
func NewTokenBucket(rdb *redis.Client, capacity, refillPerSec int) *TokenBucket {
	if rdb == nil || capacity <= 0 || refillPerSec <= 0 {
		return nil
	}
	// 从空桶补满需要 ceil(capacity/refill) 秒，再多留 1 秒余量后 key 过期：过期即重置为满桶，结果等价
	ttl := (capacity+refillPerSec-1)/refillPerSec + 1
	return &TokenBucket{rdb: rdb, capacity: capacity, refill: refillPerSec, ttlSeconds: ttl}
}

// Allow 尝试从 key 对应的桶里取 1 个令牌。
func (b *TokenBucket) Allow(ctx context.Context, key string) (Decision, error) {
	if b == nil {
		return Decision{Allowed: true}, nil
	}
	args := []any{b.capacity, b.refill, b.ttlSeconds}
	if b.nowMs != nil {
		args = append(args, b.nowMs())
	}
	raw, err := tokenBucketScript.Run(ctx, b.rdb, []string{key}, args...).Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("令牌桶脚本执行失败: %w", err)
	}
	if len(raw) != 3 {
		return Decision{}, fmt.Errorf("令牌桶脚本返回值异常: %v", raw)
	}
	allowed, _ := raw[0].(int64)
	remaining, _ := raw[1].(int64)
	waitMs, _ := raw[2].(int64)
	d := Decision{Allowed: allowed == 1, Remaining: int(remaining)}
	if !d.Allowed {
		d.RetryAfter = time.Duration(waitMs) * time.Millisecond
	}
	return d, nil
}
