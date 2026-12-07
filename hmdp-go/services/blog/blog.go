package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/common"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
	"hmdp/pkg/web"
)

// Blog 探店笔记。icon / name 是作者信息，isLike 是当前用户是否点赞（未登录时不输出）。
type Blog struct {
	ID         int64            `json:"id"`
	ShopID     int64            `json:"shopId"`
	UserID     int64            `json:"userId"`
	Icon       *string          `json:"icon,omitempty"`
	Name       *string          `json:"name,omitempty"`
	IsLike     *bool            `json:"isLike,omitempty"`
	Title      string           `json:"title"`
	Images     string           `json:"images"`
	Content    *string          `json:"content,omitempty"`
	Liked      int32            `json:"liked"`
	Comments   *int32           `json:"comments,omitempty"`
	CreateTime common.LocalTime `json:"createTime"`
	UpdateTime common.LocalTime `json:"updateTime"`
}

const (
	blogFullColumns = `id, shop_id, user_id, title, images, content, liked, comments, create_time, update_time`
	// 列表页不显示正文：不查 content，响应体小一半以上（BLOG_LIST_CONTENT=true 回到带正文）
	blogListColumns = `id, shop_id, user_id, title, images, NULL::varchar, liked, comments, create_time, update_time`
)

func scanBlog(row pgx.Row) (Blog, error) {
	var b Blog
	err := row.Scan(&b.ID, &b.ShopID, &b.UserID, &b.Title, &b.Images, &b.Content, &b.Liked, &b.Comments, &b.CreateTime, &b.UpdateTime)
	return b, err
}

// toggleLikeScript 原子切换点赞状态，返回切换前的状态（0 = 原来未点赞）。
// KEYS: 位图、TopN ZSet、增量 hash；ARGV: userId、毫秒时间、TopN 上限、blogId、是否记录增量
var toggleLikeScript = redis.NewScript(`
local old = redis.call('getbit', KEYS[1], ARGV[1])
local delta
if old == 0 then
  redis.call('setbit', KEYS[1], ARGV[1], 1)
  redis.call('zadd', KEYS[2], ARGV[2], ARGV[1])
  redis.call('zremrangebyrank', KEYS[2], tonumber(ARGV[3]), -1)
  delta = 1
else
  redis.call('setbit', KEYS[1], ARGV[1], 0)
  redis.call('zrem', KEYS[2], ARGV[1])
  delta = -1
end
if ARGV[5] == '1' then
  if redis.call('hincrby', KEYS[3], ARGV[4], delta) == 0 then
    redis.call('hdel', KEYS[3], ARGV[4])
  end
end
return old`)

type blogService struct {
	db            *pgxpool.Pool
	rdb           *redis.Client
	users         *userClient
	feed          *feedService
	listContent   bool
	likeAsync     bool
	summaryTTL    time.Duration
	hotLocal      *localcache.Cache[int, []Blog]
	summaryLocal  *localcache.Cache[int64, Blog]
	existingBlogs *localcache.Cache[int64, struct{}]
}

func (s *blogService) listCols() string {
	if s.listContent {
		return blogFullColumns
	}
	return blogListColumns
}

func (s *blogService) routes(rt *web.Router) {
	rt.Login("POST /blog", s.saveBlog)
	rt.Login("PUT /blog/like/{id}", s.likeBlog)
	rt.Login("GET /blog/of/me", s.queryMyBlog)
	rt.Public("GET /blog/hot", s.queryHotBlog)
	rt.Login("GET /blog/{id}", s.queryBlogByID)
	rt.Login("GET /blog/likes/{id}", s.queryBlogLikes)
	rt.Login("GET /blog/uv/{id}", s.queryBlogUV)
	rt.Login("GET /blog/of/user", s.queryBlogByUserID)
	rt.Login("GET /blog/of/follow", s.queryBlogOfFollow)
}

// ---------------------------------------------------------------- 发布 / 详情

type blogInput struct {
	ShopID  int64  `json:"shopId"`
	Title   string `json:"title"`
	Images  string `json:"images"`
	Content string `json:"content"`
}

func (s *blogService) saveBlog(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	user := web.CurrentUser(r)
	var in blogInput
	if err := web.DecodeJSON(r, &in); err != nil {
		return nil, err
	}
	var id int64
	err := s.db.QueryRow(ctx,
		`INSERT INTO tb_blog (shop_id, user_id, title, images, content) VALUES ($1, $2, $3, $4, $5) RETURNING id`,
		in.ShopID, user.ID, in.Title, in.Images, in.Content).Scan(&id)
	if err != nil {
		return nil, err
	}
	// 分发到粉丝 Feed：只写发件箱 + 发一条消息，耗时与粉丝数无关；笔记已落库，分发出错不影响发布结果
	if err := s.feed.Publish(ctx, id, user.ID); err != nil {
		slog.Error("笔记 Feed 分发失败", "blogId", id, "userId", user.ID, "err", err)
	}
	return common.OK(id), nil
}

func (s *blogService) queryBlogByID(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	b, err := scanBlog(s.db.QueryRow(ctx, `SELECT `+blogFullColumns+` FROM tb_blog WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return common.Fail("笔记不存在！"), nil
	}
	if err != nil {
		return nil, err
	}
	blogs := []Blog{b}
	if err := s.fillUsers(ctx, blogs); err != nil {
		return nil, err
	}
	if err := s.fillLiked(ctx, web.CurrentUser(r), blogs); err != nil {
		return nil, err
	}
	s.recordUV(ctx, web.CurrentUser(r), id)
	return common.OK(blogs[0]), nil
}

// ---------------------------------------------------------------- 热门笔记

// queryHotBlog 按页缓存「笔记 + 作者」：本地 10s → Redis 60s（±10%）→ DB；是否点赞因人而异，取出后再批量判断。
func (s *blogService) queryHotBlog(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	current, err := web.QueryInt(r, "current", 1)
	if err != nil {
		return nil, err
	}
	page := web.Page(current)
	key := keys.CacheHotBlogKey + strconv.Itoa(page)

	records, ok := s.hotLocal.Get(page)
	if !ok {
		records, ok = s.readJSONCache(ctx, key)
		if !ok {
			// 点赞数相同的顺序不固定，用 id 兜底保证翻页稳定
			records, err = s.listBlogs(ctx, `SELECT `+s.listCols()+` FROM tb_blog ORDER BY liked DESC, id DESC LIMIT $1 OFFSET $2`,
				common.MaxPageSize, (page-1)*common.MaxPageSize)
			if err != nil {
				return nil, err
			}
			if err := s.fillUsers(ctx, records); err != nil {
				return nil, err
			}
			s.writeJSONCache(ctx, key, records, keys.CacheHotBlogTTL)
		}
		s.hotLocal.Put(page, records)
	}
	// 缓存里的切片在请求之间共享：复制一份再填 isLike
	out := append([]Blog(nil), records...)
	if err := s.fillLiked(ctx, web.CurrentUser(r), out); err != nil {
		return nil, err
	}
	return common.OK(out), nil
}

func (s *blogService) readJSONCache(ctx context.Context, key string) ([]Blog, bool) {
	val, err := s.rdb.Get(ctx, key).Result()
	if err != nil {
		return nil, false
	}
	var blogs []Blog
	if err := json.Unmarshal([]byte(val), &blogs); err != nil {
		slog.Warn("热门笔记缓存反序列化失败，回源 DB", "key", key, "err", err)
		return nil, false
	}
	return blogs, true
}

func (s *blogService) writeJSONCache(ctx context.Context, key string, blogs []Blog, ttl time.Duration) {
	b, err := json.Marshal(blogs)
	if err != nil {
		return
	}
	if err := s.rdb.Set(ctx, key, b, jitter(ttl)).Err(); err != nil {
		slog.Warn("热门笔记缓存写入失败", "key", key, "err", err)
	}
}

func jitter(d time.Duration) time.Duration {
	base := int64(d / time.Second)
	delta := base / 10
	if delta <= 0 {
		return d
	}
	return time.Duration(base-delta+rand.Int64N(2*delta+1)) * time.Second
}

// ---------------------------------------------------------------- 个人 / 他人笔记

func (s *blogService) queryMyBlog(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	return s.blogsOfUser(r, web.CurrentUser(r).ID)
}

func (s *blogService) queryBlogByUserID(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	id, err := web.QueryInt64Required(r, "id")
	if err != nil {
		return nil, err
	}
	return s.blogsOfUser(r, id)
}

func (s *blogService) blogsOfUser(r *http.Request, userID int64) (*common.Result, error) {
	current, err := web.QueryInt(r, "current", 1)
	if err != nil {
		return nil, err
	}
	blogs, err := s.listBlogs(r.Context(), `SELECT `+blogFullColumns+` FROM tb_blog WHERE user_id = $1 ORDER BY id LIMIT $2 OFFSET $3`,
		userID, common.MaxPageSize, (web.Page(current)-1)*common.MaxPageSize)
	if err != nil {
		return nil, err
	}
	return common.OK(blogs), nil
}

func (s *blogService) listBlogs(ctx context.Context, sql string, args ...any) ([]Blog, error) {
	rows, err := s.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Blog, error) { return scanBlog(row) })
}

// ---------------------------------------------------------------- 关注 Feed

func (s *blogService) queryBlogOfFollow(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	max, err := web.QueryInt64Required(r, "lastId")
	if err != nil {
		return nil, err
	}
	offset, err := web.QueryInt(r, "offset", 0)
	if err != nil {
		return nil, err
	}
	user := web.CurrentUser(r)
	page, err := s.feed.Read(ctx, user.ID, max, offset, common.DefaultPageSize)
	if err != nil {
		return nil, err
	}
	if page == nil {
		return common.OKEmpty(), nil
	}
	blogs, err := s.loadSummaries(ctx, page.BlogIDs)
	if err != nil {
		return nil, err
	}
	if err := s.fillLiked(ctx, user, blogs); err != nil {
		return nil, err
	}
	return common.OK(common.ScrollResult{List: blogs, MinTime: page.MinTime, Offset: page.Offset}), nil
}

// loadSummaries 按 id 批量取笔记摘要（含作者，不含 isLike），按 ids 顺序返回，不存在的跳过。
// 本地缓存 → Redis MGET → 只查缺的那几篇（tb_blog 一次 IN + user-service 一次批量），回填两级缓存。
func (s *blogService) loadSummaries(ctx context.Context, ids []int64) ([]Blog, error) {
	found := make(map[int64]Blog, len(ids))
	var missing []int64
	for _, id := range ids {
		if b, ok := s.summaryLocal.Get(id); ok {
			found[id] = b
		} else {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 && s.summaryTTL > 0 {
		missing = s.readSummaryCache(ctx, missing, found)
	}
	if len(missing) > 0 {
		fromDB, err := s.listBlogs(ctx, `SELECT `+s.listCols()+` FROM tb_blog WHERE id = ANY($1)`, missing)
		if err != nil {
			return nil, err
		}
		if err := s.fillUsers(ctx, fromDB); err != nil {
			return nil, err
		}
		for _, b := range fromDB {
			found[b.ID] = b
		}
		if s.summaryTTL > 0 {
			s.writeSummaryCache(ctx, fromDB)
		}
	}
	out := make([]Blog, 0, len(ids))
	for _, id := range ids {
		if b, ok := found[id]; ok {
			out = append(out, b)
		}
	}
	return out, nil
}

func (s *blogService) readSummaryCache(ctx context.Context, ids []int64, found map[int64]Blog) []int64 {
	ks := make([]string, len(ids))
	for i, id := range ids {
		ks[i] = keys.CacheBlogSummaryKey + strconv.FormatInt(id, 10)
	}
	vals, err := s.rdb.MGet(ctx, ks...).Result()
	if err != nil {
		slog.Warn("笔记摘要缓存读取失败，回源 DB", "err", err)
		return ids
	}
	var missing []int64
	for i, v := range vals {
		str, ok := v.(string)
		var b Blog
		if ok && json.Unmarshal([]byte(str), &b) == nil && b.ID == ids[i] {
			found[ids[i]] = b
			s.summaryLocal.Put(ids[i], b)
		} else {
			missing = append(missing, ids[i])
		}
	}
	return missing
}

func (s *blogService) writeSummaryCache(ctx context.Context, blogs []Blog) {
	if len(blogs) == 0 {
		return
	}
	pipe := s.rdb.Pipeline()
	for _, b := range blogs {
		s.summaryLocal.Put(b.ID, b)
		data, err := json.Marshal(b)
		if err != nil {
			continue
		}
		pipe.Set(ctx, keys.CacheBlogSummaryKey+strconv.FormatInt(b.ID, 10), data, jitter(s.summaryTTL))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		slog.Warn("笔记摘要缓存写入失败", "err", err)
	}
}

// ---------------------------------------------------------------- 点赞

func (s *blogService) likeBlog(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	userID := web.CurrentUser(r).ID
	idStr := strconv.FormatInt(id, 10)
	ks := []string{keys.BlogLikedBitKey + idStr, keys.BlogLikedTopKey + idStr, keys.BlogLikeDeltaKey}
	args := func(record string) []any {
		return []any{userID, time.Now().UnixMilli(), keys.BlogLikedTopLimit, idStr, record}
	}
	if s.likeAsync {
		// 只写 Redis，点赞数由 likeFlusher 定时批量写回 tb_blog.liked
		exists, err := s.blogExists(ctx, id)
		if err != nil {
			return nil, err
		}
		if !exists {
			return common.Fail("笔记不存在！"), nil
		}
		if err := toggleLikeScript.Run(ctx, s.rdb, ks, args("1")...).Err(); err != nil {
			return nil, err
		}
		return common.OKEmpty(), nil
	}
	old, err := toggleLikeScript.Run(ctx, s.rdb, ks, args("0")...).Int64()
	if err != nil {
		return nil, err
	}
	sql := `UPDATE tb_blog SET liked = GREATEST(liked - 1, 0) WHERE id = $1`
	if old == 0 {
		sql = `UPDATE tb_blog SET liked = liked + 1 WHERE id = $1`
	}
	tag, err := s.db.Exec(ctx, sql, id)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		// 笔记不存在：把 Redis 状态切回去
		toggleLikeScript.Run(context.WithoutCancel(ctx), s.rdb, ks, args("0")...)
		return common.Fail("笔记不存在！"), nil
	}
	return common.OKEmpty(), nil
}

// blogExists 已确认存在的 id 本地缓存 10 分钟（笔记没有删除接口）；不存在的不缓存，防止随机 id 把缓存挤满。
func (s *blogService) blogExists(ctx context.Context, id int64) (bool, error) {
	if _, ok := s.existingBlogs.Get(id); ok {
		return true, nil
	}
	var exists bool
	if err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tb_blog WHERE id = $1)`, id).Scan(&exists); err != nil {
		return false, err
	}
	if exists {
		s.existingBlogs.Put(id, struct{}{})
	}
	return exists, nil
}

// queryBlogLikes 最早点赞的 5 个用户（ZSet 按点赞时间升序）。
func (s *blogService) queryBlogLikes(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	members, err := s.rdb.ZRange(ctx, keys.BlogLikedTopKey+strconv.FormatInt(id, 10), 0, 4).Result()
	if err != nil {
		return nil, err
	}
	ids := parseIDs(members)
	if len(ids) == 0 {
		return common.OK([]common.UserDTO{}), nil
	}
	users, err := s.users.OrderedUsers(ctx, ids)
	if err != nil {
		return nil, err
	}
	return common.OK(users), nil
}

// ---------------------------------------------------------------- UV（HyperLogLog）

var dateRegex = regexp.MustCompile(`^\d{8}$`)

func (s *blogService) recordUV(ctx context.Context, user *common.UserDTO, id int64) {
	if user == nil {
		return
	}
	key := keys.BlogUVKey + strconv.FormatInt(id, 10) + ":" + time.Now().Format("20060102")
	pipe := s.rdb.Pipeline()
	pipe.PFAdd(ctx, key, strconv.FormatInt(user.ID, 10))
	pipe.Expire(ctx, key, 35*24*time.Hour)
	if _, err := pipe.Exec(ctx); err != nil {
		slog.Warn("记录笔记 UV 失败", "blogId", id, "err", err)
	}
}

func (s *blogService) queryBlogUV(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	day := r.URL.Query().Get("date")
	if day == "" {
		day = time.Now().Format("20060102")
	}
	if !dateRegex.MatchString(day) {
		return common.Fail("日期格式应为 yyyyMMdd"), nil
	}
	uv, err := s.rdb.PFCount(r.Context(), keys.BlogUVKey+strconv.FormatInt(id, 10)+":"+day).Result()
	if err != nil {
		return nil, err
	}
	return common.OK(uv), nil
}

// ---------------------------------------------------------------- 批量填充

// fillUsers 批量补充作者昵称与头像：一次调用 user-service。
func (s *blogService) fillUsers(ctx context.Context, blogs []Blog) error {
	if len(blogs) == 0 {
		return nil
	}
	ids := make([]int64, len(blogs))
	for i, b := range blogs {
		ids[i] = b.UserID
	}
	users, err := s.users.Users(ctx, ids)
	if err != nil {
		return err
	}
	for i := range blogs {
		if u, ok := users[blogs[i].UserID]; ok {
			name, icon := u.NickName, u.Icon
			blogs[i].Name, blogs[i].Icon = &name, &icon
		}
	}
	return nil
}

// fillLiked 批量判断当前用户是否点赞：pipeline 一次往返完成 N 个 GETBIT。未登录不填。
func (s *blogService) fillLiked(ctx context.Context, user *common.UserDTO, blogs []Blog) error {
	if user == nil || len(blogs) == 0 {
		return nil
	}
	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.IntCmd, len(blogs))
	for i, b := range blogs {
		cmds[i] = pipe.GetBit(ctx, keys.BlogLikedBitKey+strconv.FormatInt(b.ID, 10), user.ID)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	for i, c := range cmds {
		liked := c.Val() == 1
		blogs[i].IsLike = &liked
	}
	return nil
}

func parseIDs(members []string) []int64 {
	ids := make([]int64, 0, len(members))
	for _, m := range members {
		if id, err := strconv.ParseInt(m, 10, 64); err == nil {
			ids = append(ids, id)
		}
	}
	return ids
}
