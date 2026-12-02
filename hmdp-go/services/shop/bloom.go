package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// BloomFilter 基于 Redis BitMap 的商铺布隆过滤器，与 Java 版 RedisBloomFilter 位级兼容：
// 相同的参数计算、相同的双哈希（FNV-1a + 两个种子）、相同的 key（bloom:shop:{m}:{k}），
// 迁移时 Go 服务直接沿用 Java 版已经预热好的位图。
//
// 一个 id 的 k 个位用一条 BITFIELD 读写；预热完成（ready）前 MightContain 一律放行，由空值缓存兜底。
type BloomFilter struct {
	rdb                *redis.Client
	expectedInsertions int64
	numBits            int64
	numHashFunctions   int
	key                string
	ready              atomic.Bool
}

const (
	bloomLegacyKey   = "bloom:shop"
	bloomKeyPrefix   = "bloom:shop:"
	bloomRegistryKey = "bloom:shop:keys"
	bloomRetiredTTL  = 24 * time.Hour
	bloomMaxBits     = int64(1) << 32
)

func NewBloomFilter(rdb *redis.Client, expectedInsertions int64, fpp float64) (*BloomFilter, error) {
	if expectedInsertions <= 0 || fpp <= 0 || fpp >= 1 {
		return nil, fmt.Errorf("BLOOM_EXPECTED_INSERTIONS 必须为正数，BLOOM_FPP 必须在 (0, 1) 之间")
	}
	m := optimalNumOfBits(expectedInsertions, fpp)
	if m >= bloomMaxBits {
		return nil, fmt.Errorf("布隆过滤器位图需要 %d 位，超过 Redis 单个字符串 512MB 的上限", m)
	}
	k := optimalNumOfHashFunctions(expectedInsertions, m)
	return &BloomFilter{
		rdb:                rdb,
		expectedInsertions: expectedInsertions,
		numBits:            m,
		numHashFunctions:   k,
		key:                fmt.Sprintf("%s%d:%d", bloomKeyPrefix, m, k),
	}, nil
}

// m = -n*ln(p) / (ln2)^2，与 Java 的 (long) 截断一致
func optimalNumOfBits(n int64, p float64) int64 {
	return max(64, int64(-float64(n)*math.Log(p)/(math.Ln2*math.Ln2)))
}

// k = m/n * ln2，与 Java 的 Math.round 一致
func optimalNumOfHashFunctions(n, m int64) int {
	return max(1, int(math.Floor(float64(m)/float64(n)*math.Ln2+0.5)))
}

func (b *BloomFilter) Key() string { return b.key }

func (b *BloomFilter) Add(ctx context.Context, id int64) error {
	return b.rdb.BitField(ctx, b.key, b.setArgs(id)...).Err()
}

// AddAll 一批 id 一个 pipeline。
func (b *BloomFilter) AddAll(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	pipe := b.rdb.Pipeline()
	for _, id := range ids {
		pipe.BitField(ctx, b.key, b.setArgs(id)...)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// MightContain false = 一定不存在；true = 可能存在（含误判、未预热、Redis 异常）。
func (b *BloomFilter) MightContain(ctx context.Context, id int64) bool {
	if !b.ready.Load() {
		return true
	}
	offsets := b.offsets(id)
	args := make([]any, 0, len(offsets)*3)
	for _, o := range offsets {
		args = append(args, "GET", "u1", o)
	}
	bits, err := b.rdb.BitField(ctx, b.key, args...).Result()
	// 异常时宁可放行，避免把存在的商铺挡掉
	if err != nil || len(bits) != len(offsets) {
		return true
	}
	for _, bit := range bits {
		if bit != 1 {
			return false
		}
	}
	return true
}

func (b *BloomFilter) setArgs(id int64) []any {
	offsets := b.offsets(id)
	args := make([]any, 0, len(offsets)*4)
	for _, o := range offsets {
		args = append(args, "SET", "u1", o, 1)
	}
	return args
}

// offsets 双哈希：第 i 个位置为 floorMod(h1 + i*h2, m)。int64 溢出回绕与 Java long 相同。
func (b *BloomFilter) offsets(value int64) []int64 {
	var data [8]byte
	v := uint64(value)
	for i := 7; i >= 0; i-- {
		data[i] = byte(v)
		v >>= 8
	}
	h1 := int64(fnv1a(data[:], 0x9E3779B97F4A7C15))
	h2 := int64(fnv1a(data[:], 0xC2B2AE3D27D4EB4F))
	if h2 == 0 {
		h2 = 0x165667B19E3779F9
	}
	out := make([]int64, b.numHashFunctions)
	for i := range out {
		x := h1 + int64(i)*h2
		r := x % b.numBits
		if r < 0 {
			r += b.numBits
		}
		out[i] = r
	}
	return out
}

func fnv1a(data []byte, seed uint64) uint64 {
	hash := uint64(0xcbf29ce484222325) ^ seed
	for _, c := range data {
		hash ^= uint64(c)
		hash *= 0x100000001b3
	}
	return hash
}

func (b *BloomFilter) Exists(ctx context.Context) (bool, error) {
	n, err := b.rdb.Exists(ctx, b.key).Result()
	return n == 1, err
}

func (b *BloomFilter) FillRatio(ctx context.Context) float64 {
	ones, err := b.rdb.BitCount(ctx, b.key, nil).Result()
	if err != nil {
		return 0
	}
	return float64(ones) / float64(b.numBits)
}

// RetireOtherKeys 登记当前 key，其他参数的旧位图 1 天后过期（滚动发布期间旧副本还要用）。
func (b *BloomFilter) RetireOtherKeys(ctx context.Context) error {
	if err := b.rdb.SAdd(ctx, bloomRegistryKey, b.key).Err(); err != nil {
		return err
	}
	b.rdb.Persist(ctx, b.key)
	registered, err := b.rdb.SMembers(ctx, bloomRegistryKey).Result()
	if err != nil {
		return err
	}
	others := map[string]struct{}{bloomLegacyKey: {}}
	for _, k := range registered {
		others[k] = struct{}{}
	}
	delete(others, b.key)
	for other := range others {
		ttl, err := b.rdb.TTL(ctx, other).Result()
		if err != nil {
			continue
		}
		switch ttl {
		case -2: // 不存在
			b.rdb.SRem(ctx, bloomRegistryKey, other)
		case -1: // 无过期时间
			b.rdb.Expire(ctx, other, bloomRetiredTTL)
			slog.Info("布隆过滤器参数已变化，旧位图将在 24 小时后过期", "key", other)
		}
	}
	return nil
}
