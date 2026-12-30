package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

// newTestBucket 注入和 miniredis FastForward 同步的假时钟：miniredis 的 Lua TIME 不走 FastForward。
func newTestBucket(t *testing.T, mr *miniredis.Miniredis, rdb *redis.Client, capacity, refill int) (*TokenBucket, func(time.Duration)) {
	t.Helper()
	b := NewTokenBucket(rdb, capacity, refill)
	if b == nil {
		t.Fatalf("NewTokenBucket(%d, %d) 不应返回 nil", capacity, refill)
	}
	now := time.Unix(1_800_000_000, 0)
	b.nowMs = func() int64 { return now.UnixMilli() }
	advance := func(d time.Duration) {
		now = now.Add(d)
		mr.FastForward(d)
	}
	return b, advance
}

func TestTokenBucketBurstThenRefill(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	b, advance := newTestBucket(t, mr, rdb, 3, 2) // 容量 3，每秒补 2 个

	for i := 0; i < 3; i++ {
		d, err := b.Allow(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if !d.Allowed || d.Remaining != 2-i || d.RetryAfter != 0 {
			t.Fatalf("第 %d 次应放行且剩余 %d，got %+v", i+1, 2-i, d)
		}
	}
	d, err := b.Allow(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("第 4 次应被拒绝")
	}
	if d.RetryAfter != 500*time.Millisecond {
		t.Fatalf("空桶时每秒补 2 个，应等 500ms，got %v", d.RetryAfter)
	}

	// 补 1 个令牌（500ms × 2/s）后放行一次，桶又空
	advance(500 * time.Millisecond)
	if d, _ := b.Allow(ctx, "k"); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("补 1 个令牌后应放行，got %+v", d)
	}
	if d, _ := b.Allow(ctx, "k"); d.Allowed {
		t.Fatal("令牌已用完，应再次被拒绝")
	}
}

func TestTokenBucketPartialRefillWait(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	b, advance := newTestBucket(t, mr, rdb, 1, 1) // 容量 1，每秒补 1 个

	if d, _ := b.Allow(ctx, "k"); !d.Allowed {
		t.Fatal("满桶应放行")
	}
	advance(400 * time.Millisecond)
	d, err := b.Allow(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("只补了 0.4 个令牌，应被拒绝")
	}
	if d.RetryAfter != 600*time.Millisecond {
		t.Fatalf("还差 0.6 个令牌，应等 600ms，got %v", d.RetryAfter)
	}
	advance(600 * time.Millisecond)
	if d, _ := b.Allow(ctx, "k"); !d.Allowed {
		t.Fatal("补满后应放行")
	}
}

func TestTokenBucketDoesNotExceedCapacity(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	b, advance := newTestBucket(t, mr, rdb, 5, 2)

	for i := 0; i < 5; i++ {
		if d, _ := b.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("容量内的第 %d 次应放行", i+1)
		}
	}
	// 空闲很久后也只能攒到容量 5，不能无限累积
	advance(10 * time.Second)
	for i := 0; i < 5; i++ {
		if d, _ := b.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("补满后第 %d 次应放行", i+1)
		}
	}
	if d, _ := b.Allow(ctx, "k"); d.Allowed {
		t.Fatal("补满后也只能突发 5 次")
	}
}

func TestTokenBucketKeyIsolation(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	b, _ := newTestBucket(t, mr, rdb, 1, 1)

	if d, _ := b.Allow(ctx, "user:1"); !d.Allowed {
		t.Fatal("user:1 第一次应放行")
	}
	if d, _ := b.Allow(ctx, "user:1"); d.Allowed {
		t.Fatal("user:1 桶已空，应被拒绝")
	}
	if d, _ := b.Allow(ctx, "user:2"); !d.Allowed {
		t.Fatal("user:2 的桶独立，应放行")
	}
}

func TestTokenBucketExpiresAfterRefillWindow(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	b, advance := newTestBucket(t, mr, rdb, 5, 2) // 补满需 2.5s → TTL = 3 + 1 = 4s

	if _, err := b.Allow(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if ttl := mr.TTL("k"); ttl != 4*time.Second {
		t.Fatalf("TTL 应为 4s，got %v", ttl)
	}
	advance(4 * time.Second)
	if mr.Exists("k") {
		t.Fatal("空闲超过补满时间后桶应已过期")
	}
	// 过期后重新出现即是满桶
	for i := 0; i < 5; i++ {
		if d, _ := b.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("重建后的第 %d 次应放行", i+1)
		}
	}
}

func TestTokenBucketDisabled(t *testing.T) {
	_, rdb := newTestRedis(t)
	ctx := context.Background()
	for _, b := range []*TokenBucket{
		NewTokenBucket(rdb, 0, 1),
		NewTokenBucket(rdb, 5, 0),
		NewTokenBucket(rdb, -1, -1),
		NewTokenBucket(nil, 5, 1),
	} {
		if b != nil {
			t.Fatalf("非法参数应返回 nil（关闭限流），got %+v", b)
		}
		for i := 0; i < 100; i++ {
			if d, err := b.Allow(ctx, "k"); err != nil || !d.Allowed {
				t.Fatalf("nil 桶应永远放行，got %+v %v", d, err)
			}
		}
	}
}
