package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	"hmdp/pkg/infra"
	"hmdp/pkg/kafkax"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
)

var (
	feedFanout = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_feed_fanout_total", Help: "Feed 分发次数（bigv=true 表示大 V 不推送）",
	}, []string{"bigv"})
	feedPushed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_feed_pushed_total", Help: "推送到粉丝收件箱的条数",
	})
	feedFailure = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_feed_failure_total", Help: "Feed 发布消息发送失败 / 分发重试耗尽",
	}, []string{"stage"})
)

// 预热带 label 的指标：没失败过也导出 0 值，看板与告警才查得到。
func init() {
	feedFanout.WithLabelValues("true")
	feedFanout.WithLabelValues("false")
	feedFailure.WithLabelValues("publish")
	feedFailure.WithLabelValues("fanout")
}

// BlogPublishedMessage 主题 blog.published，key = 作者 id。字段与 Java 版一致。
type BlogPublishedMessage struct {
	BlogID      int64 `json:"blogId"`
	UserID      int64 `json:"userId"`
	PublishedAt int64 `json:"publishedAt"`
}

// feedService 关注 Feed（推拉结合）：
//
//   - 发布：只写作者发件箱 outbox:{作者} 并发一条 Kafka 消息，耗时与粉丝数无关；
//   - 分发（消费者）：普通作者按 tb_follow 游标分页推送到粉丝收件箱 feed:{粉丝}；
//     粉丝数超过阈值的大 V 不推送，只记入 feed:bigv；
//   - 读取：收件箱 + 所关注大 V 的发件箱，按时间合并、按笔记 id 去重。
type feedService struct {
	db             *pgxpool.Pool
	rdb            *redis.Client
	writer         *kafka.Writer
	asyncPush      bool
	bigvThreshold  int
	pushBatchSize  int
	followedBigVsC *localcache.Cache[int64, map[string]struct{}]
}

const bigvCacheName = "feed-bigv"

// OnFollowChanged 关注 / 取关后删本机「我关注的大 V」缓存并广播。
func (f *feedService) OnFollowChanged(ctx context.Context, userID int64) {
	f.followedBigVsC.Evict(ctx, userID, strconv.FormatInt(userID, 10))
}

// ---------------------------------------------------------------- 发布

func (f *feedService) Publish(ctx context.Context, blogID, authorID int64) error {
	publishedAt := time.Now().UnixMilli()
	if !f.asyncPush {
		_, err := f.pushToFollowers(ctx, authorID, blogID, publishedAt)
		return err
	}
	outbox := keys.FeedOutboxKey + strconv.FormatInt(authorID, 10)
	pipe := f.rdb.Pipeline()
	pipe.ZAdd(ctx, outbox, redis.Z{Score: float64(publishedAt), Member: strconv.FormatInt(blogID, 10)})
	pipe.ZRemRangeByRank(ctx, outbox, 0, -(keys.FeedOutboxMaxSize + 1))
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	payload, _ := json.Marshal(BlogPublishedMessage{BlogID: blogID, UserID: authorID, PublishedAt: publishedAt})
	// 异步发送：失败在 completion 回调里记录（大 V 的笔记仍能被拉取到，普通作者的粉丝收不到这一条）
	msg := kafka.Message{Key: []byte(strconv.FormatInt(authorID, 10)), Value: payload}
	pctx, span := kafkax.StartProduce(ctx, keys.BlogPublishedTopic, &msg)
	defer span.End()
	return f.writer.WriteMessages(context.WithoutCancel(pctx), msg)
}

func feedWriteCompletion(msgs []kafka.Message, err error) {
	if err == nil {
		return
	}
	for _, m := range msgs {
		feedFailure.WithLabelValues("publish").Inc()
		slog.Error("笔记发布消息发送失败，该笔记不会推送给粉丝", "payload", string(m.Value), "err", err)
	}
}

// ---------------------------------------------------------------- 分发（消费者）

func (f *feedService) FanOut(ctx context.Context, m BlogPublishedMessage) error {
	bigV, err := f.isBigV(ctx, m.UserID)
	if err != nil {
		return err
	}
	if bigV {
		feedFanout.WithLabelValues("true").Inc()
		return nil
	}
	n, err := f.pushToFollowers(ctx, m.UserID, m.BlogID, m.PublishedAt)
	if err != nil {
		return err
	}
	feedFanout.WithLabelValues("false").Inc()
	feedPushed.Add(float64(n))
	return nil
}

// isBigV 已标记的大 V，或粉丝数刚越过阈值（顺便标记）。只看第「阈值 + 1」个粉丝是否存在，不 COUNT 全部。
func (f *feedService) isBigV(ctx context.Context, authorID int64) (bool, error) {
	if f.bigvThreshold <= 0 {
		return false, nil
	}
	author := strconv.FormatInt(authorID, 10)
	marked, err := f.rdb.SIsMember(ctx, keys.FeedBigVKey, author).Result()
	if err != nil {
		return false, err
	}
	if marked {
		return true, nil
	}
	var one int
	err = f.db.QueryRow(ctx, `SELECT 1 FROM tb_follow WHERE follow_user_id = $1 LIMIT 1 OFFSET $2`,
		authorID, f.bigvThreshold).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := f.rdb.SAdd(ctx, keys.FeedBigVKey, author).Err(); err != nil {
		return false, err
	}
	slog.Info("作者粉丝数超过阈值，标记为大 V：之后的笔记由粉丝读取时拉取", "author", authorID, "threshold", f.bigvThreshold)
	return true, nil
}

// pushToFollowers 按 tb_follow.id 游标分页读粉丝（走 idx_follow_user），每页一个 pipeline 推送。
func (f *feedService) pushToFollowers(ctx context.Context, authorID, blogID int64, publishedAt int64) (int64, error) {
	member := strconv.FormatInt(blogID, 10)
	var cursor, pushed int64
	for {
		rows, err := f.db.Query(ctx,
			`SELECT id, user_id FROM tb_follow WHERE follow_user_id = $1 AND id > $2 ORDER BY id LIMIT $3`,
			authorID, cursor, f.pushBatchSize)
		if err != nil {
			return pushed, err
		}
		type row struct{ id, userID int64 }
		page, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
			var x row
			err := r.Scan(&x.id, &x.userID)
			return x, err
		})
		if err != nil {
			return pushed, err
		}
		if len(page) == 0 {
			break
		}
		pipe := f.rdb.Pipeline()
		for _, p := range page {
			key := keys.FeedKey + strconv.FormatInt(p.userID, 10)
			pipe.ZAdd(ctx, key, redis.Z{Score: float64(publishedAt), Member: member})
			pipe.ZRemRangeByRank(ctx, key, 0, -(keys.FeedMaxSize + 1))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return pushed, err
		}
		pushed += int64(len(page))
		cursor = page[len(page)-1].id
		if len(page) < f.pushBatchSize {
			break
		}
	}
	return pushed, nil
}

// consume Feed 分发消费者：单条处理，失败间隔 1s 重试 3 次，仍失败记日志和指标后跳过（不阻塞后面的消息）；
// 格式错误的消息不重试。分发是幂等的（ZADD 同 member 同 score），重复消费无害。
func (f *feedService) consume(ctx context.Context, r *kafka.Reader) {
	defer r.Close()
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("拉取 Feed 消息失败", "err", err)
			time.Sleep(time.Second)
			continue
		}
		var msg BlogPublishedMessage
		if err := json.Unmarshal(m.Value, &msg); err != nil || msg.BlogID == 0 || msg.UserID == 0 || msg.PublishedAt == 0 {
			slog.Error("非法笔记发布消息，跳过", "value", string(m.Value))
		} else {
			mctx, span := kafkax.StartConsume(ctx, &m, keys.FeedFanoutGroup)
			f.fanOutWithRetry(mctx, m, msg)
			span.End()
		}
		if err := r.CommitMessages(ctx, m); err != nil && ctx.Err() == nil {
			slog.Warn("提交 Feed 消息位点失败", "err", err)
		}
	}
}

func (f *feedService) fanOutWithRetry(ctx context.Context, m kafka.Message, msg BlogPublishedMessage) {
	var err error
	backoff := 200 * time.Millisecond
	for attempt := 0; ; {
		if err = f.FanOut(ctx, msg); err == nil {
			return
		}
		wait := time.Second
		if infra.IsUnavailable(err) {
			// PG / Redis 主从切换中：原地等待，不计入重试次数，避免切换期间发的笔记被跳过
			slog.Warn("Feed 分发时存储暂不可用，等待后重试", "backoff", backoff, "err", err)
			wait, backoff = backoff, min(backoff*2, 5*time.Second)
		} else if attempt++; attempt > 3 {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
	feedFailure.WithLabelValues("fanout").Inc()
	slog.Error("笔记 Feed 分发失败，已跳过", "partition", m.Partition, "offset", m.Offset, "value", string(m.Value), "err", err)
}

// ---------------------------------------------------------------- 读取

// FeedPage 一页 Feed 及下一页的滚动参数。
type FeedPage struct {
	BlogIDs []int64
	MinTime int64
	Offset  int
}

// Read 滚动读取一页。max = 上一页最后一条的时间（第一页传当前时间），offset = 上一页里时间等于 max 的条数。
// 没有更多数据时返回 nil。
func (f *feedService) Read(ctx context.Context, userID, max int64, offset, pageSize int) (*FeedPage, error) {
	sources := []string{keys.FeedKey + strconv.FormatInt(userID, 10)}
	bigVs, err := f.cachedFollowedBigVs(ctx, userID)
	if err != nil {
		return nil, err
	}
	for v := range bigVs {
		sources = append(sources, keys.FeedOutboxKey+v)
	}
	// 每个数据源取 score <= max 的前 offset + pageSize 条，一次往返
	fetch := int64(offset + pageSize)
	pipe := f.rdb.Pipeline()
	cmds := make([]*redis.ZSliceCmd, len(sources))
	for i, k := range sources {
		cmds[i] = pipe.ZRevRangeByScoreWithScores(ctx, k, &redis.ZRangeBy{
			Min: "0", Max: strconv.FormatInt(max, 10), Offset: 0, Count: fetch,
		})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	timeByBlog := map[int64]int64{}
	for _, c := range cmds {
		for _, z := range c.Val() {
			s, ok := z.Member.(string)
			if !ok {
				continue
			}
			if id, err := strconv.ParseInt(s, 10, 64); err == nil {
				timeByBlog[id] = int64(z.Score)
			}
		}
	}
	return paginate(timeByBlog, max, offset, pageSize), nil
}

type feedEntry struct{ blogID, ts int64 }

// paginate 合并后的条目按时间倒序（同一毫秒按 id 倒序，保证翻页顺序固定），跳过上一页已返回的、时间等于 max 的条目。
func paginate(timeByBlog map[int64]int64, max int64, offset, pageSize int) *FeedPage {
	merged := make([]feedEntry, 0, len(timeByBlog))
	for id, ts := range timeByBlog {
		merged = append(merged, feedEntry{id, ts})
	}
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].ts != merged[j].ts {
			return merged[i].ts > merged[j].ts
		}
		return merged[i].blogID > merged[j].blogID
	})
	sameAsMax := 0
	for sameAsMax < len(merged) && merged[sameAsMax].ts == max {
		sameAsMax++
	}
	skip := min(offset, sameAsMax)
	page := merged[skip:min(len(merged), skip+pageSize)]
	if len(page) == 0 {
		return nil
	}
	minTime := page[len(page)-1].ts
	nextOffset := 0
	ids := make([]int64, 0, len(page))
	for _, e := range page {
		ids = append(ids, e.blogID)
		if e.ts == minTime {
			nextOffset++
		}
	}
	if minTime == max {
		// 整页都与 max 同一毫秒：之前跳过的也要算上
		nextOffset += skip
	}
	return &FeedPage{BlogIDs: ids, MinTime: minTime, Offset: nextOffset}
}

// cachedFollowedBigVs 「我关注的大 V」本地缓存 5s；关注 / 取关时广播失效。
func (f *feedService) cachedFollowedBigVs(ctx context.Context, userID int64) (map[string]struct{}, error) {
	if f.bigvThreshold <= 0 {
		return nil, nil
	}
	if v, ok := f.followedBigVsC.Get(userID); ok {
		return v, nil
	}
	v, err := f.followedBigVs(ctx, userID)
	if err != nil {
		return nil, err
	}
	f.followedBigVsC.Put(userID, v)
	return v, nil
}

// followedBigVs follows:{userId} ∩ feed:bigv；关注集合不在 Redis 时先从 DB 重建。
func (f *feedService) followedBigVs(ctx context.Context, userID int64) (map[string]struct{}, error) {
	followsKey := keys.FollowsKey + strconv.FormatInt(userID, 10)
	pipe := f.rdb.Pipeline()
	existsCmd := pipe.Exists(ctx, followsKey)
	interCmd := pipe.SInter(ctx, followsKey, keys.FeedBigVKey)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	if existsCmd.Val() == 0 {
		follows, err := reloadFollows(ctx, f.db, f.rdb, userID)
		if err != nil {
			return nil, err
		}
		if len(follows) == 0 {
			return map[string]struct{}{}, nil
		}
		members, err := f.rdb.SInter(ctx, followsKey, keys.FeedBigVKey).Result()
		if err != nil {
			return nil, err
		}
		return toSet(members), nil
	}
	return toSet(interCmd.Val()), nil
}

func toSet(members []string) map[string]struct{} {
	set := make(map[string]struct{}, len(members))
	for _, m := range members {
		set[m] = struct{}{}
	}
	return set
}

// reloadFollows 从 DB 重建 follows:{userId} 并返回关注列表；没有关注任何人时不建 key。
func reloadFollows(ctx context.Context, db *pgxpool.Pool, rdb *redis.Client, userID int64) ([]int64, error) {
	rows, err := db.Query(ctx, `SELECT follow_user_id FROM tb_follow WHERE user_id = $1`, userID)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		members := make([]any, len(ids))
		for i, id := range ids {
			members[i] = strconv.FormatInt(id, 10)
		}
		if err := rdb.SAdd(ctx, keys.FollowsKey+strconv.FormatInt(userID, 10), members...).Err(); err != nil {
			return nil, fmt.Errorf("重建关注集合失败: %w", err)
		}
	}
	return ids, nil
}
