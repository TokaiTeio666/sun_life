// Package redislock 是基于 Redis 的简单分布式锁：SET NX PX + 唯一持有者标识 + 后台续期 + Lua 校验释放。
// 用于多副本下只允许一个实例执行的定时任务（替代 Java 版 Redisson 的 tryLock + 看门狗）。
package redislock

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var unlockScript = redis.NewScript(`
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0`)

var renewScript = redis.NewScript(`
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0`)

// TryLock 不等待地尝试加锁。成功时返回 unlock 函数；持有期间每 ttl/3 续期一次。
func TryLock(ctx context.Context, rdb *redis.Client, key string, ttl time.Duration) (unlock func(), ok bool) {
	owner := uuid.NewString()
	got, err := rdb.SetNX(ctx, key, owner, ttl).Result()
	if err != nil || !got {
		return nil, false
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(ttl / 3)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if err := renewScript.Run(context.Background(), rdb, []string{key}, owner, ttl.Milliseconds()).Err(); err != nil {
					slog.Warn("分布式锁续期失败", "key", key, "err", err)
				}
			}
		}
	}()
	return func() {
		close(stop)
		<-done
		if err := unlockScript.Run(context.Background(), rdb, []string{key}, owner).Err(); err != nil {
			slog.Warn("分布式锁释放失败，等待过期", "key", key, "err", err)
		}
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
