package redislock

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestReentrantLock_ReenterAndRelease(t *testing.T) {
	_, rdb := newRedis(t)
	ctx := context.Background()
	a := NewReentrant(rdb, "lock:test", time.Second)
	b := NewReentrant(rdb, "lock:test", time.Second)

	for i := 0; i < 3; i++ {
		ok, err := a.TryLock(ctx)
		if err != nil || !ok {
			t.Fatalf("第 %d 次加锁应成功: ok=%v err=%v", i+1, ok, err)
		}
	}
	// 同一个 key，别的持有者抢不到
	if ok, err := b.TryLock(ctx); err != nil || ok {
		t.Fatalf("别的持有者不应抢到: ok=%v err=%v", ok, err)
	}
	// 释放两次仍剩一层重入，key 还在
	for i := 0; i < 2; i++ {
		if err := a.Unlock(ctx); err != nil {
			t.Fatalf("第 %d 次释放失败: %v", i+1, err)
		}
	}
	if ok, _ := b.TryLock(ctx); ok {
		t.Fatal("还有一层重入没释放，别人就抢到了")
	}
	// 第三次释放才真正删除 key
	if err := a.Unlock(ctx); err != nil {
		t.Fatalf("最后一次释放失败: %v", err)
	}
	if ok, err := b.TryLock(ctx); err != nil || !ok {
		t.Fatalf("完全释放后应能被别人拿到: ok=%v err=%v", ok, err)
	}
	if err := b.Unlock(ctx); err != nil {
		t.Fatalf("释放失败: %v", err)
	}
	// 未持有 / 已释放再释放
	if err := a.Unlock(ctx); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("未持有应返回 ErrNotHeld，得到 %v", err)
	}
}

func TestReentrantLock_WatchdogRenews(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	const ttl = 90 * time.Millisecond
	l := NewReentrant(rdb, "lock:watchdog", ttl)
	ok, err := l.TryLock(ctx)
	if err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}
	defer l.Unlock(ctx) //nolint:errcheck

	// 看门狗每 ttl/3 = 30ms 续期一次。miniredis 的时钟只能靠 FastForward 推进：
	// 先快进到只剩 10ms，真实等 50ms（看门狗至少 tick 一次把 TTL 续回满值），再快进 ttl-10ms。
	// 两次快进合计约 2×ttl > ttl：没有续期的话锁早过期了，续期过则 key 还在。
	mr.FastForward(ttl - 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	mr.FastForward(ttl - 10*time.Millisecond)
	if !mr.Exists("lock:watchdog") {
		t.Fatal("看门狗没有续期，锁过期被删了")
	}
	if left := mr.TTL("lock:watchdog"); left <= 0 {
		t.Fatalf("续期后 TTL 应大于 0，实际 %v", left)
	}
}

func TestReentrantLock_LostLock(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	a := NewReentrant(rdb, "lock:lost", time.Second)
	b := NewReentrant(rdb, "lock:lost", time.Second)
	if ok, err := a.TryLock(ctx); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}
	// 模拟锁过期后被别人拿到：key 被删，b 抢到
	mr.FastForward(2 * time.Second)
	if mr.Exists("lock:lost") {
		t.Fatal("miniredis 快进后 key 应已过期")
	}
	if ok, err := b.TryLock(ctx); err != nil || !ok {
		t.Fatalf("b 应能拿到锁: ok=%v err=%v", ok, err)
	}
	defer b.Unlock(ctx) //nolint:errcheck
	// a 的 Unlock 不能删掉 b 的锁，且返回 ErrLockLost
	if err := a.Unlock(ctx); !errors.Is(err, ErrLockLost) {
		t.Fatalf("a 应返回 ErrLockLost，得到 %v", err)
	}
	if err := a.Unlock(ctx); !errors.Is(err, ErrLockLost) {
		t.Fatalf("再次释放应仍返回 ErrLockLost，得到 %v", err)
	}
	if ok, _ := b.TryLock(ctx); !ok {
		t.Fatal("a 的释放把 b 的锁删掉了")
	}
}

func TestReentrantLock_LockWaits(t *testing.T) {
	_, rdb := newRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	a := NewReentrant(rdb, "lock:wait", time.Second)
	b := NewReentrant(rdb, "lock:wait", time.Second)
	if ok, _ := a.TryLock(ctx); !ok {
		t.Fatal("a 加锁失败")
	}
	go func() {
		time.Sleep(120 * time.Millisecond)
		_ = a.Unlock(context.Background())
	}()
	start := time.Now()
	if err := b.Lock(ctx); err != nil {
		t.Fatalf("b 等待加锁失败: %v", err)
	}
	defer b.Unlock(ctx) //nolint:errcheck
	if waited := time.Since(start); waited < 100*time.Millisecond {
		t.Fatalf("b 应该等到 a 释放才拿到锁，实际只等了 %v", waited)
	}

	// ctx 取消时 Lock 返回 ctx 的错误
	c := NewReentrant(rdb, "lock:wait", time.Second)
	short, cancelShort := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancelShort()
	if err := c.Lock(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ctx 超时应返回 DeadlineExceeded，得到 %v", err)
	}
}

func TestTryLock_Compat(t *testing.T) {
	_, rdb := newRedis(t)
	ctx := context.Background()
	unlock, ok := TryLock(ctx, rdb, "lock:compat", time.Second)
	if !ok {
		t.Fatal("第一次 TryLock 应成功")
	}
	if _, ok := TryLock(ctx, rdb, "lock:compat", time.Second); ok {
		t.Fatal("持有期间第二次 TryLock 不应成功")
	}
	// TryLock 与 ReentrantLock 共用 key 结构：同一个锁对象的另一实例也抢不到
	r := NewReentrant(rdb, "lock:compat", time.Second)
	if ok, _ := r.TryLock(ctx); ok {
		t.Fatal("TryLock 持有的锁不应被 ReentrantLock 抢到")
	}
	unlock()
	unlock() // 幂等
	if ok, err := r.TryLock(ctx); err != nil || !ok {
		t.Fatalf("释放后 ReentrantLock 应能拿到: ok=%v err=%v", ok, err)
	}
	_ = r.Unlock(ctx)
}
