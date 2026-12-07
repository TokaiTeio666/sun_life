package main

import (
	"math"
	"reflect"
	"testing"

	"hmdp/pkg/keys"
)

// 期望值由 Java 版 RedisBloomFilter 的同一算法（jshell）算出：Go 版必须与之位级一致，
// 迁移时才能直接沿用 Java 版已经预热好的 Redis 位图。
func TestBloomOffsetsMatchJava(t *testing.T) {
	b, err := NewBloomFilter(nil, 1_000_000, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	if b.numBits != 9585058 || b.numHashFunctions != 7 {
		t.Fatalf("参数与 Java 不一致: m=%d k=%d", b.numBits, b.numHashFunctions)
	}
	if b.Key() != "bloom:shop:9585058:7" {
		t.Fatalf("key 与 Java 不一致: %s", b.Key())
	}
	want := map[int64][]int64{
		1:             {2491203, 7962654, 221729, 5693180, 1579573, 3423706, 8895157},
		14:            {3010852, 7882708, 9127246, 4414044, 9285900, 945380, 5817236},
		123456789:     {9575614, 9582920, 5168, 12474, 19780, 27086, 34392},
		-5:            {3141554, 3940182, 8366128, 9164756, 4005644, 4804272, 5602900},
		math.MaxInt64: {2956860, 6616006, 6647834, 721922, 753750, 4412896, 4444724},
	}
	for id, w := range want {
		if got := b.offsets(id); !reflect.DeepEqual(got, w) {
			t.Errorf("id=%d offsets=%v, Java=%v", id, got, w)
		}
	}
}

func TestBloomRejectsBadParams(t *testing.T) {
	for _, c := range []struct {
		n int64
		p float64
	}{{0, 0.01}, {100, 0}, {100, 1}} {
		if _, err := NewBloomFilter(nil, c.n, c.p); err == nil {
			t.Errorf("n=%d p=%v 应当报错", c.n, c.p)
		}
	}
}

func TestJitterRange(t *testing.T) {
	for i := 0; i < 1000; i++ {
		d := jitter(keys.CacheShopTTL)
		if d < 27*60e9 || d > 33*60e9 {
			t.Fatalf("jitter 超出 ±10%%: %v", d)
		}
	}
}
