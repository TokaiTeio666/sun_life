package main

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// idWorker 全局唯一订单号，与 Java 版 RedisIdWorker 的位布局一致（两种实现发出的 id 不会重复）：
//
//	高 31 位：相对 beginTimestamp 的秒数
//	Redis 模式：低 32 位 = 当天的 INCR 计数（每个 id 一次 Redis 往返）
//	本地模式  ：低 32 位 = 0 | 1 | 机器号 10 位 | 序列 20 位（不访问 Redis）
//
// 机器号：启动时在 Redis 抢占 idworker:lease:{n}（60s 过期），每 20s 续约；续约失败或租约将到期时
// 自动退回 Redis 模式，重新抢到后恢复。时钟回拨：序列时间只增不减，并通过 idworker:floor:{n} 跨重启保持单调。
type idWorker struct {
	rdb       *redis.Client
	localMode bool
	owner     string

	workerID   atomic.Int32 // -1 = 没有机器号
	validUntil atomic.Int64 // 本地认定的租约有效期（毫秒）

	mu         sync.Mutex
	lastSecond int64
	seq        int64
}

const (
	beginTimestamp = 1788307200
	countBits      = 32
	localFlag      = int64(1) << 30
	workerBits     = 10
	seqBits        = 20
	maxWorkers     = 1 << workerBits
	maxSeq         = int64(1)<<seqBits - 1
	leaseKey       = "idworker:lease:"
	floorKey       = "idworker:floor:"
	leaseTTL       = 60 * time.Second
	leaseSafety    = 10 * time.Second
	floorMargin    = 30
)

var renewLeaseScript = redis.NewScript(`
if redis.call('get', KEYS[1]) == ARGV[1] then
  redis.call('pexpire', KEYS[1], ARGV[2])
  redis.call('set', KEYS[2], ARGV[3], 'EX', 86400)
  return 1
end
return 0`)

var releaseLeaseScript = redis.NewScript(`
if redis.call('get', KEYS[1]) == ARGV[1] then
  redis.call('set', KEYS[2], ARGV[2], 'EX', 86400)
  return redis.call('del', KEYS[1])
end
return 0`)

func newIDWorker(rdb *redis.Client, mode string) *idWorker {
	w := &idWorker{rdb: rdb, localMode: mode != "redis", owner: uuid.NewString()}
	w.workerID.Store(-1)
	return w
}

// currentSecond 与 Java 的 LocalDateTime.now().toEpochSecond(UTC) 一致：本地墙上时间当作 UTC 解释。
func currentSecond() int64 {
	now := time.Now()
	_, offset := now.Zone()
	return now.Unix() + int64(offset)
}

func (w *idWorker) NextID(ctx context.Context, prefix string) (int64, error) {
	if w.localMode {
		if id := w.nextLocal(); id >= 0 {
			return id, nil
		}
	}
	return w.nextRedis(ctx, prefix)
}

func (w *idWorker) nextRedis(ctx context.Context, prefix string) (int64, error) {
	now := time.Now()
	ts := currentSecond() - beginTimestamp
	count, err := w.rdb.Incr(ctx, "icr:"+prefix+":"+now.Format("2006:01:02")).Result()
	if err != nil {
		return 0, err
	}
	return ts<<countBits | count, nil
}

func (w *idWorker) nextLocal() int64 {
	worker := w.workerID.Load()
	if worker < 0 || time.Now().UnixMilli() >= w.validUntil.Load() {
		return -1
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := currentSecond()
	if now > w.lastSecond {
		w.lastSecond = now
		w.seq = 0
	} else {
		w.seq++
		if w.seq > maxSeq {
			// 这一秒的序列用完（或时钟回拨）：借用下一秒
			w.lastSecond++
			w.seq = 0
		}
	}
	return (w.lastSecond-beginTimestamp)<<countBits | localFlag | int64(worker)<<seqBits | w.seq
}

func (w *idWorker) lastSecondUsed() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastSecond
}

func (w *idWorker) raiseFloor(second int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if second > w.lastSecond {
		w.lastSecond = second
		w.seq = 0
	}
}

// acquire 从随机位置开始逐个尝试 SET NX 抢占机器号。
func (w *idWorker) acquire(ctx context.Context) {
	start := rand.IntN(maxWorkers)
	for i := 0; i < maxWorkers; i++ {
		candidate := (start + i) % maxWorkers
		before := time.Now()
		ok, err := w.rdb.SetNX(ctx, leaseKey+strconv.Itoa(candidate), w.owner, leaseTTL).Result()
		if err != nil {
			slog.Warn("订单号机器号抢占失败，暂时退回 Redis 模式", "err", err)
			return
		}
		if !ok {
			continue
		}
		if floor, err := w.rdb.Get(ctx, floorKey+strconv.Itoa(candidate)).Int64(); err == nil {
			w.raiseFloor(floor + floorMargin)
		}
		w.validUntil.Store(before.Add(leaseTTL - leaseSafety).UnixMilli())
		w.workerID.Store(int32(candidate))
		slog.Info("订单号生成：本地模式", "worker", candidate)
		return
	}
	slog.Error("订单号机器号已全部被占用，退回 Redis 模式")
}

// Run 启动时抢号，之后每 20s 续约，ctx 结束时释放。
func (w *idWorker) Run(ctx context.Context) {
	if !w.localMode {
		slog.Info("订单号生成：Redis 模式（每个 id 一次 INCR）")
		return
	}
	w.acquire(ctx)
	t := time.NewTicker(20 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			w.release()
			return
		case <-t.C:
			w.renew(ctx)
		}
	}
}

func (w *idWorker) renew(ctx context.Context) {
	worker := w.workerID.Load()
	if worker < 0 {
		w.acquire(ctx)
		return
	}
	before := time.Now()
	n := strconv.Itoa(int(worker))
	ok, err := renewLeaseScript.Run(ctx, w.rdb, []string{leaseKey + n, floorKey + n},
		w.owner, leaseTTL.Milliseconds(), w.lastSecondUsed()).Int64()
	if err != nil {
		// Redis 不可用：不动 validUntil，到期后自动停用本地模式
		slog.Warn("订单号机器号续约失败，租约到期前恢复则不受影响", "err", err)
		return
	}
	if ok == 1 {
		w.validUntil.Store(before.Add(leaseTTL - leaseSafety).UnixMilli())
		return
	}
	slog.Warn("订单号机器号的租约已丢失，退回 Redis 模式并重新抢占", "worker", worker)
	w.workerID.Store(-1)
	w.acquire(ctx)
}

func (w *idWorker) release() {
	worker := w.workerID.Swap(-1)
	if worker < 0 {
		return
	}
	n := strconv.Itoa(int(worker))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := releaseLeaseScript.Run(ctx, w.rdb, []string{leaseKey + n, floorKey + n}, w.owner, w.lastSecondUsed()).Err(); err != nil {
		slog.Warn("订单号机器号释放失败，60s 后自动过期", "worker", worker, "err", err)
	}
}
