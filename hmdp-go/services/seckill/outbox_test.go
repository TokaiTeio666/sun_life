package main

import (
	"context"
	"strconv"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/keys"
)

func newTestRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestSeckillScriptWritesOutboxAtomically(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	mr.Set(keys.SeckillStockKey+"7", "2")

	run := func(user, orderID int64) int64 {
		t.Helper()
		n, err := seckillScript.Run(ctx, rdb, nil, 7, user, orderID).Int64()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if got := run(100, 9001); got != 0 {
		t.Fatalf("首次下单应成功，got %d", got)
	}
	if got := run(100, 9002); got != 2 {
		t.Fatalf("重复下单应返回 2，got %d", got)
	}
	if got := run(101, 9003); got != 0 {
		t.Fatalf("第二个用户应成功，got %d", got)
	}
	if got := run(102, 9004); got != 1 {
		t.Fatalf("库存耗尽应返回 1，got %d", got)
	}

	members, err := rdb.ZRange(ctx, keys.SeckillOutboxKey, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"9001:100:7": true, "9003:101:7": true}
	if len(members) != len(want) {
		t.Fatalf("outbox 应只含成功的 2 笔订单，got %v", members)
	}
	for _, m := range members {
		if !want[m] {
			t.Fatalf("outbox 出现非预期条目 %q（失败的请求不能写 outbox）", m)
		}
		if _, err := parseOutboxMember(m); err != nil {
			t.Fatal(err)
		}
	}
	if s, _ := mr.Get(keys.SeckillStockKey + "7"); s != "0" {
		t.Fatalf("库存应为 0，got %s", s)
	}
}

func TestSeckillScriptTimeWindow(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	mr.Set(keys.SeckillStockKey+"8", "10")
	// 活动未开始：不扣库存、不写 outbox
	mr.HSet(keys.SeckillTimeKey+"8", "begin", "99999999999999", "end", "99999999999999")
	n, err := seckillScript.Run(ctx, rdb, nil, 8, 1, 1).Int64()
	if err != nil || n != 3 {
		t.Fatalf("未开始应返回 3，got %d %v", n, err)
	}
	if mr.Exists(keys.SeckillOutboxKey) {
		t.Fatal("未开始的请求不能写 outbox")
	}
}

func TestVoidScriptRestoresOnlyOnce(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	o := order{ID: 555, UserID: 42, VoucherID: 9}
	member := outboxMember(o)
	v := strconv.FormatInt(o.VoucherID, 10)
	mr.Set(keys.SeckillStockKey+v, "3")
	if _, err := mr.SAdd(keys.SeckillOrderKey+v, "42"); err != nil {
		t.Fatal(err)
	}
	if _, err := mr.ZAdd(keys.SeckillOutboxKey, 1, member); err != nil {
		t.Fatal(err)
	}
	ks := []string{keys.SeckillOutboxKey, keys.SeckillStockKey + v, keys.SeckillOrderKey + v, keys.OrderStatusKey + "555"}

	for i, want := range []int{1, 0, 0} { // 模拟多个副本 / 多轮重入
		n, err := voidScript.Run(ctx, rdb, ks, member, o.UserID, 300, orderStatusFailed).Int()
		if err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Fatalf("第 %d 次执行应返回 %d，got %d", i+1, want, n)
		}
	}
	if s, _ := mr.Get(keys.SeckillStockKey + v); s != "4" {
		t.Fatalf("库存应只回补 1，got %s", s)
	}
	if ok, _ := mr.SIsMember(keys.SeckillOrderKey+v, "42"); ok {
		t.Fatal("一人一单标记应被移除（用户可重新抢购）")
	}
	if s, _ := mr.Get(keys.OrderStatusKey + "555"); s != "-1" {
		t.Fatalf("订单状态应为 -1（下单失败），got %q", s)
	}
}

func TestFixStockScriptCAS(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ctx := context.Background()
	key := keys.SeckillStockKey + "1"
	mr.Set(key, "10")
	// 观测值与当前值一致：修正
	if n, _ := fixStockScript.Run(ctx, rdb, []string{key}, "10", 7).Int(); n != 1 {
		t.Fatal("观测值未变时应修正")
	}
	if s, _ := mr.Get(key); s != "7" {
		t.Fatalf("got %s", s)
	}
	// 观测后又有扣减：放弃
	if n, _ := fixStockScript.Run(ctx, rdb, []string{key}, "10", 3).Int(); n != 0 {
		t.Fatal("观测后库存变化应放弃修正")
	}
	if s, _ := mr.Get(key); s != "7" {
		t.Fatalf("got %s", s)
	}
}

func TestParseOutboxMember(t *testing.T) {
	o, err := parseOutboxMember("1:2:3")
	if err != nil || o != (order{ID: 1, UserID: 2, VoucherID: 3}) {
		t.Fatalf("got %+v %v", o, err)
	}
	for _, bad := range []string{"", "1:2", "1:2:3:4", "a:2:3", "0:2:3", "1:-2:3"} {
		if _, err := parseOutboxMember(bad); err == nil {
			t.Fatalf("%q 应解析失败", bad)
		}
	}
	if outboxMember(o) != "1:2:3" {
		t.Fatal("outboxMember 与解析不对称")
	}
}
