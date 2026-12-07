package main

import (
	"context"
	"log/slog"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/keys"
)

var (
	likeFlushed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_like_flushed_total", Help: "点赞数回写更新的笔记数",
	})
	likeFlushFailed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_like_flush_failed_total", Help: "点赞数回写失败次数",
	})
)

// takeScript 有上一轮没写完的批次就继续用它；否则把增量 hash 改名成待回写批次。返回 0 = 没有要回写的数据。
var takeScript = redis.NewScript(`
if redis.call('exists', KEYS[2]) == 1 then return 1 end
if redis.call('exists', KEYS[1]) == 0 then return 0 end
redis.call('rename', KEYS[1], KEYS[2])
return 1`)

// likeFlusher 把 Redis 里累积的点赞数增量批量写回 tb_blog.liked（定时任务，多副本只有一个执行）。
//
// 不丢增量：先原子改名为 flushing，写库成功后才删除；写库失败保留，下一轮重试。
// 可能重复：事务已提交、DEL 之前进程被杀，下一轮会再加一遍（至少一次；点赞数不是账，接受）。
type likeFlusher struct {
	db  *pgxpool.Pool
	rdb *redis.Client
}

func (f *likeFlusher) flush(ctx context.Context) {
	taken, err := takeScript.Run(ctx, f.rdb, []string{keys.BlogLikeDeltaKey, keys.BlogLikeDeltaFlushing}).Int64()
	if err != nil {
		likeFlushFailed.Inc()
		slog.Error("点赞数回写失败", "err", err)
		return
	}
	if taken == 0 {
		return
	}
	deltas, err := f.rdb.HGetAll(ctx, keys.BlogLikeDeltaFlushing).Result()
	if err != nil {
		likeFlushFailed.Inc()
		slog.Error("点赞数回写失败", "err", err)
		return
	}
	batch := &pgx.Batch{}
	for field, v := range deltas {
		id, err1 := strconv.ParseInt(field, 10, 64)
		delta, err2 := strconv.ParseInt(v, 10, 64)
		if err1 != nil || err2 != nil || delta == 0 {
			continue
		}
		batch.Queue(`UPDATE tb_blog SET liked = GREATEST(COALESCE(liked, 0) + $1, 0) WHERE id = $2`, delta, id)
	}
	if batch.Len() > 0 {
		// 整批一个事务：要么全部写入后删除 flushing，要么全部回滚、下一轮重试
		err = pgx.BeginFunc(ctx, f.db, func(tx pgx.Tx) error {
			return tx.SendBatch(ctx, batch).Close()
		})
		if err != nil {
			likeFlushFailed.Inc()
			slog.Error("点赞数回写失败，增量保留在 flushing，下一轮重试", "err", err)
			return
		}
	}
	f.rdb.Del(ctx, keys.BlogLikeDeltaFlushing)
	likeFlushed.Add(float64(batch.Len()))
	slog.Debug("点赞数回写完成", "blogs", batch.Len())
}
