package redislock

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var (
	// ErrLockLost 释放 / 续期时发现锁已经不属于自己（过期被删或被别人拿到）。
	ErrLockLost = errors.New("redislock: 锁已丢失")
	// ErrNotHeld 对没有持有的锁调用 Unlock。
	ErrNotHeld = errors.New("redislock: 未持有锁")
)

// ReentrantLock 基于 go-redis 的可重入分布式锁 + 看门狗续期。
//
// 一个 ReentrantLock 实例代表一个「持有者」（owner = 实例创建时生成的 UUID）：
// 同一实例上重复 TryLock / Lock 是重入（Redis 里 count + 1），Unlock 一次 count - 1，
// 减到 0 才删除 key。Go 的 goroutine 没有线程 id，所以重入的粒度是「锁实例」而不是 goroutine：
// 同一实例可以在多层函数调用里重复加锁，用完各自 Unlock 一次即可。
//
// 首次加锁成功启动看门狗：每 ttl/3 用 Lua 校验 owner 后 PEXPIRE 续期，直到完全释放；
// 续期发现 owner 不是自己（锁已丢）时停表，之后的 Unlock 返回 ErrLockLost。
type ReentrantLock struct {
	rdb   *redis.Client
	key   string
	owner string
	ttl   time.Duration

	mu    sync.Mutex
	count int // 本实例当前持有的重入次数（0 = 未持有）
	stop  chan struct{}
	done  chan struct{}
	lost  bool
}

// NewReentrant 创建可重入锁对象。key 是锁名，ttl 是锁过期时间（看门狗每 ttl/3 续期一次）。
func NewReentrant(rdb *redis.Client, key string, ttl time.Duration) *ReentrantLock {
	return &ReentrantLock{rdb: rdb, key: key, owner: uuid.NewString(), ttl: ttl}
}

func (l *ReentrantLock) ttlMillis() int64 {
	if ms := l.ttl.Milliseconds(); ms > 0 {
		return ms
	}
	return 1
}

// TryLock 不等待地尝试加锁；已经由本实例持有时是重入：count + 1 并重新计时，返回 true。
func (l *ReentrantLock) TryLock(ctx context.Context) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n, err := acquireScript.Run(ctx, l.rdb, []string{l.key}, l.owner, l.ttlMillis()).Int()
	if err != nil {
		return false, err
	}
	if n != 1 {
		return false, nil
	}
	l.lost = false
	l.count++
	if l.count == 1 {
		l.startWatchdog()
	}
	return true, nil
}

// Lock 自旋重试直到抢到锁或 ctx 结束。重试间隔 50ms；本实例已持有时第一次就成功（重入）。
func (l *ReentrantLock) Lock(ctx context.Context) error {
	for {
		ok, err := l.TryLock(ctx)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// Unlock 释放一层：本实例未持有返回 ErrNotHeld；锁已不属于自己（过期 / 被别人拿走）返回 ErrLockLost；
// 重入次数减到 0 时停止看门狗并删除 key。
func (l *ReentrantLock) Unlock(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.count == 0 {
		if l.lost {
			return ErrLockLost
		}
		return ErrNotHeld
	}
	n, err := releaseScript.Run(ctx, l.rdb, []string{l.key}, l.owner).Int()
	if err != nil {
		return err
	}
	if n < 0 {
		l.stopWatchdogLocked()
		l.count = 0
		l.lost = true
		return ErrLockLost
	}
	l.count--
	if n == 0 {
		l.stopWatchdogLocked()
	}
	return nil
}

// Held 本实例当前是否持有锁（重入次数 > 0 且锁未丢）。
func (l *ReentrantLock) Held() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count > 0 && !l.lost
}

// startWatchdog 启动看门狗：每 ttl/3 续期一次，续期返回 0（owner 不是自己）就退出。调用方持有 l.mu。
func (l *ReentrantLock) startWatchdog() {
	stop := make(chan struct{})
	done := make(chan struct{})
	l.stop, l.done = stop, done
	interval := l.ttl / 3
	if interval <= 0 {
		interval = time.Millisecond
	}
	go func(rdb *redis.Client, key, owner string, ttlMillis int64) {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				n, err := renewScript.Run(context.Background(), rdb, []string{key}, owner, ttlMillis).Int()
				if err != nil {
					slog.Warn("分布式锁续期失败，下一轮重试", "key", key, "err", err)
					continue
				}
				if n == 0 {
					slog.Warn("分布式锁续期发现锁已不属于自己，停止续期", "key", key)
					return
				}
			}
		}
	}(l.rdb, l.key, l.owner, l.ttlMillis())
}

// stopWatchdogLocked 停看门狗并等它退出。调用方持有 l.mu。
func (l *ReentrantLock) stopWatchdogLocked() {
	if l.stop != nil {
		close(l.stop)
		<-l.done
		l.stop, l.done = nil, nil
	}
}
