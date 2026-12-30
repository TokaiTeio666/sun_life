// Package redislock 是基于 Redis 的分布式锁（go-redis 实现），用于多副本下只允许一个实例执行的定时任务。
//
// 两套 API，共用同一套 key 结构（Redis Hash：owner + count，PEXPIRE 过期）：
//   - TryLock / RunEvery：一次性互斥锁，抢到返回 unlock 函数，释放时直接删 key；
//   - ReentrantLock（见 reentrant.go）：可重入锁，同一持有者重复加锁只把 count +1，释放 count 次才删 key。
//
// 两者都带看门狗续期：首次加锁成功后起一个后台协程，每 ttl/3 用 Lua 校验 owner 后 PEXPIRE 续期一次；
// 业务执行时间超过 TTL 时锁不会被别的实例抢走；续期发现 owner 不是自己（锁丢过）就停止续期。
package redislock

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// acquireScript 加锁 / 重入：key 不存在 → 写 owner、count=1；owner 是自己 → count +1；否则失败。
// KEYS[1] = 锁 key，ARGV[1] = owner，ARGV[2] = ttl 毫秒。返回 1 成功 / 0 被别人持有。
var acquireScript = redis.NewScript(`
local owner = redis.call('hget', KEYS[1], 'owner')
if not owner then
  redis.call('hset', KEYS[1], 'owner', ARGV[1])
  redis.call('hset', KEYS[1], 'count', 1)
  redis.call('pexpire', KEYS[1], ARGV[2])
  return 1
end
if owner == ARGV[1] then
  redis.call('hincrby', KEYS[1], 'count', 1)
  redis.call('pexpire', KEYS[1], ARGV[2])
  return 1
end
return 0`)

// releaseScript 释放 / 退出一层重入：owner 不是自己返回 -1（锁已丢）；
// 否则 count -1，减到 0 才删 key；返回剩余 count（0 = 已完全释放）。
var releaseScript = redis.NewScript(`
if redis.call('hget', KEYS[1], 'owner') ~= ARGV[1] then
  return -1
end
local c = redis.call('hincrby', KEYS[1], 'count', -1)
if c <= 0 then
  redis.call('del', KEYS[1])
  return 0
end
return c`)

// renewScript 看门狗续期：owner 是自己才 PEXPIRE；返回 1 续期成功 / 0 锁已经不属于自己。
var renewScript = redis.NewScript(`
if redis.call('hget', KEYS[1], 'owner') == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0`)

// TryLock 不等待地尝试加一把一次性互斥锁。成功时返回 unlock 函数；持有期间每 ttl/3 续期一次。
// 与 ReentrantLock 共用同一个 key 结构，所以同一把锁两种 API 可以互操作。
func TryLock(ctx context.Context, rdb *redis.Client, key string, ttl time.Duration) (unlock func(), ok bool) {
	l := NewReentrant(rdb, key, ttl)
	ok, err := l.TryLock(ctx)
	if err != nil || !ok {
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if err := l.Unlock(context.Background()); err != nil {
				slog.Warn("分布式锁释放失败，等待过期", "key", key, "err", err)
			}
		})
	}, true
}

// RunEvery 以固定延迟（上一次结束到下一次开始）循环执行 job，直到 ctx 结束；
// lockKey 非空时每轮先抢锁，抢不到本轮跳过（多副本只有一个执行）。
func RunEvery(ctx context.Context, rdb *redis.Client, lockKey string, initialDelay, interval time.Duration, job func(ctx context.Context)) {
	timer := time.NewTimer(initialDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					slog.Error("定时任务 panic", "lock", lockKey, "panic", r)
				}
			}()
			if lockKey == "" {
				job(ctx)
				return
			}
			unlock, ok := TryLock(ctx, rdb, lockKey, 30*time.Second)
			if !ok {
				return
			}
			defer unlock()
			job(ctx)
		}()
		timer.Reset(interval)
	}
}
