package main

import (
	"context"
	"testing"

	"hmdp/pkg/keys"
)

func TestSeckillScriptIdempotencyKey(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	mr.Set(keys.SeckillStockKey+"7", "5")
	idem := keys.SeckillIdemKey + "100:k1"

	run := func(user, orderID int64, idemKey string) int64 {
		t.Helper()
		n, err := seckillScript.Run(ctx, rdb, nil, 7, user, orderID, idemKey, int(keys.SeckillIdemTTL.Seconds())).Int64()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	if got := run(100, 9001, idem); got != 0 {
		t.Fatalf("首次下单应成功，got %d", got)
	}
	if v, _ := mr.Get(idem); v != "9001" {
		t.Fatalf("幂等键应记录订单号 9001，got %q", v)
	}
	if ttl := mr.TTL(idem); ttl < keys.SeckillIdemTTL {
		t.Fatalf("幂等键 TTL 应接近 24h，got %v", ttl)
	}
	// 同一个幂等键重放（即使换了订单号）：返回 5，不扣库存、不写 outbox
	if got := run(100, 9002, idem); got != 5 {
		t.Fatalf("同幂等键重放应返回 5，got %d", got)
	}
	if s, _ := mr.Get(keys.SeckillStockKey + "7"); s != "4" {
		t.Fatalf("重放不能扣库存，got %s", s)
	}
	if n, _ := rdb.ZCard(ctx, keys.SeckillOutboxKey).Result(); n != 1 {
		t.Fatalf("重放不能写 outbox，got %d 条", n)
	}
	// 同一用户换了幂等键：仍然是一人一单拦下（返回 2），且新幂等键不写入
	other := keys.SeckillIdemKey + "100:k2"
	if got := run(100, 9003, other); got != 2 {
		t.Fatalf("同用户不同幂等键应返回 2，got %d", got)
	}
	if mr.Exists(other) {
		t.Fatal("失败请求不能写幂等键")
	}
	// 幂等检查在活动时间校验之前：活动结束后重放仍返回 5（拿到原来的订单号）
	mr.HSet(keys.SeckillTimeKey+"7", "begin", "1", "end", "2")
	if got := run(100, 9004, idem); got != 5 {
		t.Fatalf("活动结束后重放应返回 5，got %d", got)
	}
	// 不带幂等键（老客户端 / 老测试的 3 参数调用）行为不变
	mr.Del(keys.SeckillTimeKey + "7")
	if got, err := seckillScript.Run(ctx, rdb, nil, 7, 101, 9005).Int64(); err != nil || got != 0 {
		t.Fatalf("不带幂等键应正常下单，got %d %v", got, err)
	}
}

func TestValidIdemKey(t *testing.T) {
	for _, k := range []string{"a", "550e8400-e29b-41d4-a716-446655440000", "A_b-9", "0123456789012345678901234567890123456789012345678901234567890123"} {
		if !validIdemKey(k) {
			t.Errorf("%q 应合法", k)
		}
	}
	for _, k := range []string{"", "a b", "a:b", "中文", "k*", "01234567890123456789012345678901234567890123456789012345678901234"} {
		if validIdemKey(k) {
			t.Errorf("%q 应不合法", k)
		}
	}
}
