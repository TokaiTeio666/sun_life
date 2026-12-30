package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/common"
	"hmdp/pkg/infra"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
	"hmdp/pkg/web"
)

type Shop struct {
	ID         int64            `json:"id"`
	Name       string           `json:"name"`
	TypeID     int64            `json:"typeId"`
	Images     string           `json:"images"`
	Area       *string          `json:"area,omitempty"`
	Address    string           `json:"address"`
	X          float64          `json:"x"`
	Y          float64          `json:"y"`
	AvgPrice   *int64           `json:"avgPrice,omitempty"`
	Sold       int32            `json:"sold"`
	Comments   int32            `json:"comments"`
	Score      int16            `json:"score"`
	OpenHours  *string          `json:"openHours,omitempty"`
	CreateTime common.LocalTime `json:"createTime"`
	UpdateTime common.LocalTime `json:"updateTime"`
	Distance   *float64         `json:"distance,omitempty"`
}

const shopColumns = `id, name, type_id, images, area, address, x, y, avg_price, sold, comments, score, open_hours,
	COALESCE(create_time, LOCALTIMESTAMP), COALESCE(update_time, LOCALTIMESTAMP)`

func scanShop(row pgx.Row) (*Shop, error) {
	var s Shop
	err := row.Scan(&s.ID, &s.Name, &s.TypeID, &s.Images, &s.Area, &s.Address, &s.X, &s.Y, &s.AvgPrice,
		&s.Sold, &s.Comments, &s.Score, &s.OpenHours, &s.CreateTime, &s.UpdateTime)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

type ShopType struct {
	ID   int64   `json:"id"`
	Name *string `json:"name,omitempty"`
	Icon *string `json:"icon,omitempty"`
	Sort *int32  `json:"sort,omitempty"`
}

type handler struct {
	db           *pgxpool.Pool
	rdb          *redis.Client
	gate         *infra.DbGate
	bloom        *BloomFilter
	cacheEnabled bool
	shopLocal    *localcache.Cache[int64, *Shop]
	typeLocal    *localcache.Cache[string, []ShopType]
}

func (h *handler) routes(rt *web.Router) {
	rt.Public("GET /shop/{id}", h.queryShopByID)
	rt.Public("POST /shop", h.saveShop)
	rt.Public("PUT /shop", h.updateShop)
	rt.Public("GET /shop/of/name", h.queryShopByName)
	rt.Public("GET /shop/of/type", h.queryShopByType)
	rt.Public("GET /shop-type/list", h.queryTypeList)
}

// ---------------------------------------------------------------- 商铺详情：多级缓存

// getShopFromDB 回源 PostgreSQL：等连接 + 查询一共最多 800ms（DB_CONN_TIMEOUT_MS），
// 超时按过载处理（503 + Retry-After，reason=db_conn_timeout）。
func (h *handler) getShopFromDB(ctx context.Context, id int64) (*Shop, error) {
	qctx, cancel := infra.DBTimeout(ctx)
	defer cancel()
	s, err := scanShop(h.db.QueryRow(qctx, `SELECT `+shopColumns+` FROM tb_shop WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return s, err
}

func (h *handler) queryShopByID(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	if !h.cacheEnabled {
		// 压测开关：直查 DB（同样经过并发闸）
		shop, err := infra.Do(h.gate, func() (*Shop, error) { return h.getShopFromDB(ctx, id) })
		if err != nil {
			return nil, err
		}
		if shop == nil {
			return common.Fail("店铺不存在！"), nil
		}
		return common.OK(shop), nil
	}
	// 第一级：本地短缓存（只缓存存在的店铺）
	if shop, ok := h.shopLocal.Get(id); ok {
		return common.OK(shop), nil
	}
	// 布隆过滤器：不存在的 id 不查 Redis、不打 DB
	if !h.bloom.MightContain(ctx, id) {
		return common.Fail("店铺不存在！"), nil
	}
	// 第二级：Redis，互斥锁防击穿 + 空值缓存防穿透
	shop, err := h.queryWithMutex(ctx, id)
	if err != nil {
		return nil, err
	}
	if shop == nil {
		return common.Fail("店铺不存在！"), nil
	}
	h.shopLocal.Put(id, shop)
	return common.OK(shop), nil
}

const (
	mutexMaxRetries = 20
	mutexRetrySleep = 50 * time.Millisecond
)

var unlockScript = redis.NewScript(`
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0`)

// queryWithMutex 缓存未命中时只有拿到锁的一个请求回源 DB，其余请求每 50ms 重查缓存，最多等约 1s，超时直接回源。
func (h *handler) queryWithMutex(ctx context.Context, id int64) (*Shop, error) {
	key := keys.CacheShopKey + strconv.FormatInt(id, 10)
	lockKey := "lock:" + key
	for attempt := 0; attempt <= mutexMaxRetries; attempt++ {
		shop, hit, err := h.readShopCache(ctx, key)
		if err != nil {
			return nil, err
		}
		if hit {
			return shop, nil
		}
		owner := uuid.NewString()
		locked, err := h.rdb.SetNX(ctx, lockKey, owner, 10*time.Second).Result()
		if err != nil {
			return nil, err
		}
		if !locked {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(mutexRetrySleep):
			}
			continue
		}
		shop, err = func() (*Shop, error) {
			defer unlockScript.Run(context.WithoutCancel(ctx), h.rdb, []string{lockKey}, owner)
			// 双重检查：等锁期间别人可能已经重建
			if s, hit, err := h.readShopCache(ctx, key); err != nil || hit {
				return s, err
			}
			return h.loadAndCache(ctx, key, id)
		}()
		return shop, err
	}
	slog.Warn("互斥锁等待超时，直接回源", "key", key)
	return infra.Do(h.gate, func() (*Shop, error) { return h.getShopFromDB(ctx, id) })
}

// readShopCache hit=true 表示缓存有结论：shop 非 nil 为真实值，nil 为空值（不存在）。
// 缓存内容无法解析（例如 Java 版写入的旧格式）按未命中处理，回源后覆盖。
func (h *handler) readShopCache(ctx context.Context, key string) (*Shop, bool, error) {
	val, err := h.rdb.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if val == "" {
		return nil, true, nil
	}
	var s Shop
	if err := json.Unmarshal([]byte(val), &s); err != nil {
		return nil, false, nil
	}
	return &s, true, nil
}

func (h *handler) loadAndCache(ctx context.Context, key string, id int64) (*Shop, error) {
	shop, err := infra.Do(h.gate, func() (*Shop, error) { return h.getShopFromDB(ctx, id) })
	if err != nil {
		return nil, err
	}
	if shop == nil {
		h.rdb.Set(ctx, key, "", jitter(keys.CacheNullTTL))
		return nil, nil
	}
	// 布隆过滤器不支持删除；不经过本服务写入的新店铺在这里补写
	_ = h.bloom.Add(ctx, id)
	b, _ := json.Marshal(shop)
	h.rdb.Set(ctx, key, b, jitter(keys.CacheShopTTL))
	return shop, nil
}

// jitter TTL ±10%（至少 ±1s），避免同一批 key 同时过期造成雪崩。
func jitter(d time.Duration) time.Duration {
	sec := max(int64(1), int64(d/time.Second))
	delta := max(int64(1), sec/10)
	return time.Duration(sec-delta+rand.Int64N(delta*2+1)) * time.Second
}

// ---------------------------------------------------------------- 新增 / 更新

type shopInput struct {
	ID        *int64   `json:"id"`
	Name      *string  `json:"name"`
	TypeID    *int64   `json:"typeId"`
	Images    *string  `json:"images"`
	Area      *string  `json:"area"`
	Address   *string  `json:"address"`
	X         *float64 `json:"x"`
	Y         *float64 `json:"y"`
	AvgPrice  *int64   `json:"avgPrice"`
	Sold      *int32   `json:"sold"`
	Comments  *int32   `json:"comments"`
	Score     *int16   `json:"score"`
	OpenHours *string  `json:"openHours"`
}

// fields 只返回请求里出现的字段（与 MyBatis-Plus 忽略 null 字段的行为一致）。
func (in *shopInput) fields() ([]string, []any) {
	var cols []string
	var args []any
	add := func(col string, v any, present bool) {
		if present {
			cols = append(cols, col)
			args = append(args, v)
		}
	}
	add("name", in.Name, in.Name != nil)
	add("type_id", in.TypeID, in.TypeID != nil)
	add("images", in.Images, in.Images != nil)
	add("area", in.Area, in.Area != nil)
	add("address", in.Address, in.Address != nil)
	add("x", in.X, in.X != nil)
	add("y", in.Y, in.Y != nil)
	add("avg_price", in.AvgPrice, in.AvgPrice != nil)
	add("sold", in.Sold, in.Sold != nil)
	add("comments", in.Comments, in.Comments != nil)
	add("score", in.Score, in.Score != nil)
	add("open_hours", in.OpenHours, in.OpenHours != nil)
	return cols, args
}

func (h *handler) saveShop(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	var in shopInput
	if err := web.DecodeJSON(r, &in); err != nil {
		return nil, err
	}
	cols, args := in.fields()
	if len(cols) == 0 {
		return nil, web.BadRequest("店铺信息不能为空")
	}
	ph := make([]string, len(cols))
	for i := range cols {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	var id int64
	err := h.db.QueryRow(ctx, fmt.Sprintf(`INSERT INTO tb_shop (%s) VALUES (%s) RETURNING id`,
		strings.Join(cols, ", "), strings.Join(ph, ", ")), args...).Scan(&id)
	if err != nil {
		return nil, err
	}
	if err := h.bloom.Add(ctx, id); err != nil {
		slog.Warn("新店铺写入布隆过滤器失败，等待定时同步补上", "id", id, "err", err)
	}
	return common.OK(id), nil
}

// updateShop 先写库，再删 Redis 与各副本的本地缓存（Cache Aside）。
func (h *handler) updateShop(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	var in shopInput
	if err := web.DecodeJSON(r, &in); err != nil {
		return nil, err
	}
	if in.ID == nil {
		return common.Fail("店铺id不能为空"), nil
	}
	cols, args := in.fields()
	if len(cols) > 0 {
		sets := make([]string, len(cols))
		for i, c := range cols {
			sets[i] = fmt.Sprintf("%s = $%d", c, i+1)
		}
		args = append(args, *in.ID)
		if _, err := h.db.Exec(ctx, fmt.Sprintf(`UPDATE tb_shop SET %s WHERE id = $%d`,
			strings.Join(sets, ", "), len(args)), args...); err != nil {
			return nil, err
		}
	}
	key := keys.CacheShopKey + strconv.FormatInt(*in.ID, 10)
	if err := h.rdb.Del(ctx, key).Err(); err != nil {
		return nil, err
	}
	h.shopLocal.Evict(ctx, *in.ID, strconv.FormatInt(*in.ID, 10))
	return common.OK(in), nil
}

// ---------------------------------------------------------------- 列表

func (h *handler) listShops(ctx context.Context, sql string, args ...any) ([]*Shop, error) {
	rows, err := h.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	shops := make([]*Shop, 0)
	for rows.Next() {
		s, err := scanShop(rows)
		if err != nil {
			return nil, err
		}
		shops = append(shops, s)
	}
	return shops, rows.Err()
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

func (h *handler) queryShopByName(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	current, err := web.QueryInt(r, "current", 1)
	if err != nil {
		return nil, err
	}
	offset := (web.Page(current) - 1) * common.MaxPageSize
	name := r.URL.Query().Get("name")
	var shops []*Shop
	if strings.TrimSpace(name) == "" {
		shops, err = h.listShops(r.Context(), `SELECT `+shopColumns+` FROM tb_shop ORDER BY id LIMIT $1 OFFSET $2`,
			common.MaxPageSize, offset)
	} else {
		// ILIKE：沿用原 MySQL 不区分大小写的搜索；关键字里的 \ % _ 按字面匹配
		shops, err = h.listShops(r.Context(), `SELECT `+shopColumns+` FROM tb_shop WHERE name ILIKE $1 ORDER BY id LIMIT $2 OFFSET $3`,
			"%"+likeEscaper.Replace(name)+"%", common.MaxPageSize, offset)
	}
	if err != nil {
		return nil, err
	}
	return common.OK(shops), nil
}

// queryShopByType 有坐标时按 Redis GEO 距离排序分页（5km 内），否则按类型分页查库。
func (h *handler) queryShopByType(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	typeID, err := web.QueryInt64Required(r, "typeId")
	if err != nil {
		return nil, err
	}
	current, err := web.QueryInt(r, "current", 1)
	if err != nil {
		return nil, err
	}
	current = web.Page(current)
	x, err := web.QueryFloatOpt(r, "x")
	if err != nil {
		return nil, err
	}
	y, err := web.QueryFloatOpt(r, "y")
	if err != nil {
		return nil, err
	}
	if x == nil || y == nil {
		shops, err := h.listShops(ctx, `SELECT `+shopColumns+` FROM tb_shop WHERE type_id = $1 ORDER BY id LIMIT $2 OFFSET $3`,
			typeID, common.DefaultPageSize, (current-1)*common.DefaultPageSize)
		if err != nil {
			return nil, err
		}
		return common.OK(shops), nil
	}
	from := (current - 1) * common.DefaultPageSize
	end := current * common.DefaultPageSize
	locs, err := h.rdb.GeoRadius(ctx, keys.ShopGeoKey+strconv.FormatInt(typeID, 10), *x, *y, &redis.GeoRadiusQuery{
		Radius: 5000, Unit: "m", WithDist: true, Count: end, Sort: "ASC",
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	if len(locs) <= from {
		return common.OK([]*Shop{}), nil
	}
	locs = locs[from:]
	ids := make([]int64, 0, len(locs))
	dist := make(map[int64]float64, len(locs))
	for _, l := range locs {
		id, err := strconv.ParseInt(l.Name, 10, 64)
		if err != nil {
			continue
		}
		ids = append(ids, id)
		dist[id] = l.Dist
	}
	found, err := h.listShops(ctx, `SELECT `+shopColumns+` FROM tb_shop WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]*Shop, len(found))
	for _, s := range found {
		byID[s.ID] = s
	}
	// 按 GEO 返回的距离顺序排列
	shops := make([]*Shop, 0, len(ids))
	for _, id := range ids {
		if s, ok := byID[id]; ok {
			d := dist[id]
			s.Distance = &d
			shops = append(shops, s)
		}
	}
	return common.OK(shops), nil
}

// ---------------------------------------------------------------- 商铺类型

func (h *handler) queryTypeList(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	if list, ok := h.typeLocal.Get(keys.ShopTypeListKey); ok {
		return common.OK(list), nil
	}
	if val, err := h.rdb.Get(ctx, keys.ShopTypeListKey).Result(); err == nil && val != "" {
		var list []ShopType
		if json.Unmarshal([]byte(val), &list) == nil && len(list) > 0 {
			h.typeLocal.Put(keys.ShopTypeListKey, list)
			return common.OK(list), nil
		}
	}
	rows, err := h.db.Query(ctx, `SELECT id, name, icon, sort FROM tb_shop_type ORDER BY sort, id`)
	if err != nil {
		return nil, err
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ShopType, error) {
		var t ShopType
		err := row.Scan(&t.ID, &t.Name, &t.Icon, &t.Sort)
		return t, err
	})
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return common.Fail("暂无商铺类型数据!"), nil
	}
	b, _ := json.Marshal(list)
	h.rdb.Set(ctx, keys.ShopTypeListKey, b, 12*time.Hour)
	h.typeLocal.Put(keys.ShopTypeListKey, list)
	return common.OK(list), nil
}

// ---------------------------------------------------------------- 布隆过滤器同步

// bloomSyncer 启动时预热，之后定时增量同步（按 id 游标），并在位图丢失时整体重建。
type bloomSyncer struct {
	h      *handler
	cursor int64
	synced int64
}

func (s *bloomSyncer) sync(ctx context.Context) {
	b := s.h.bloom
	if s.cursor > 0 {
		if ok, err := b.Exists(ctx); err == nil && !ok {
			slog.Warn("布隆过滤器位图不存在（被淘汰、过期或清库），开始整体重建", "key", b.Key())
			b.ready.Store(false)
			s.cursor, s.synced = 0, 0
		}
	}
	var added int64
	for {
		rows, err := s.h.db.Query(ctx, `SELECT id FROM tb_shop WHERE id > $1 ORDER BY id LIMIT 1000`, s.cursor)
		if err != nil {
			slog.Warn("布隆过滤器同步失败，下一轮重试", "err", err)
			return
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			slog.Warn("布隆过滤器同步失败，下一轮重试", "err", err)
			return
		}
		if len(ids) == 0 {
			break
		}
		if err := b.AddAll(ctx, ids); err != nil {
			slog.Warn("布隆过滤器同步失败，下一轮重试", "err", err)
			return
		}
		s.cursor = ids[len(ids)-1]
		added += int64(len(ids))
		if len(ids) < 1000 {
			break
		}
	}
	s.synced += added
	if !b.ready.Load() {
		b.ready.Store(true)
		s.report(ctx, "预热完成")
	} else if added > 0 {
		s.report(ctx, fmt.Sprintf("增量同步 %d 家", added))
	}
}

func (s *bloomSyncer) report(ctx context.Context, what string) {
	b := s.h.bloom
	fill := b.FillRatio(ctx)
	slog.Info("布隆过滤器"+what, "key", b.Key(), "shops", s.synced, "capacity", b.expectedInsertions,
		"hashes", b.numHashFunctions, "fillRatio", fill)
	if s.synced > b.expectedInsertions {
		slog.Warn("布隆过滤器已超过设计容量，误判率会快速上升，请调大 BLOOM_EXPECTED_INSERTIONS",
			"shops", s.synced, "capacity", b.expectedInsertions)
	}
}
