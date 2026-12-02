package main

import (
	"context"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/common"
	"hmdp/pkg/keys"
	"hmdp/pkg/web"
)

// updateIfExistsScript 关注集合只在已存在时增量修改（不存在时 SADD 会建出一个不完整的集合）。返回 1 已修改，0 集合不存在。
var updateIfExistsScript = redis.NewScript(`
if redis.call('exists', KEYS[1]) == 1 then
  redis.call(ARGV[1], KEYS[1], ARGV[2])
  return 1
end
return 0`)

type followService struct {
	db    *pgxpool.Pool
	rdb   *redis.Client
	users *userClient
	feed  *feedService
}

func (s *followService) routes(rt *web.Router) {
	rt.Login("PUT /follow/{id}/{isFollow}", s.follow)
	// 前端用 GET，Java 版映射成了 PUT：两种都支持
	rt.Login("GET /follow/or/not/{id}", s.isFollow)
	rt.Login("PUT /follow/or/not/{id}", s.isFollow)
	rt.Login("GET /follow", s.followCommonsQuery)
	rt.Login("GET /follow/common/{id}", s.followCommonsPath)
}

func (s *followService) follow(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	followID, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	isFollow, err := strconv.ParseBool(r.PathValue("isFollow"))
	if err != nil {
		return nil, web.BadRequest("参数 isFollow 格式错误")
	}
	userID := web.CurrentUser(r).ID
	if isFollow {
		// uk_user_follow 唯一索引：重复关注视为成功（幂等）
		if _, err := s.db.Exec(ctx,
			`INSERT INTO tb_follow (user_id, follow_user_id) VALUES ($1, $2) ON CONFLICT (user_id, follow_user_id) DO NOTHING`,
			userID, followID); err != nil {
			return nil, err
		}
		return common.OKEmpty(), s.syncAfterChange(ctx, userID, followID, true)
	}
	tag, err := s.db.Exec(ctx, `DELETE FROM tb_follow WHERE user_id = $1 AND follow_user_id = $2`, userID, followID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() > 0 {
		return common.OKEmpty(), s.syncAfterChange(ctx, userID, followID, false)
	}
	return common.OKEmpty(), nil
}

// syncAfterChange 关注关系写入 DB 后同步 Redis 关注集合，并让「我关注的大 V」缓存失效。
func (s *followService) syncAfterChange(ctx context.Context, userID, followID int64, added bool) error {
	op := "srem"
	if added {
		op = "sadd"
	}
	updated, err := updateIfExistsScript.Run(ctx, s.rdb, []string{keys.FollowsKey + strconv.FormatInt(userID, 10)},
		op, strconv.FormatInt(followID, 10)).Int64()
	if err != nil {
		return err
	}
	if updated == 0 {
		// 集合不存在：DB 已是变更后的状态，整体重建
		if _, err := reloadFollows(ctx, s.db, s.rdb, userID); err != nil {
			return err
		}
	}
	s.feed.OnFollowChanged(ctx, userID)
	return nil
}

func (s *followService) ensureLoaded(ctx context.Context, userID int64) error {
	n, err := s.rdb.Exists(ctx, keys.FollowsKey+strconv.FormatInt(userID, 10)).Result()
	if err != nil {
		return err
	}
	if n == 0 {
		_, err = reloadFollows(ctx, s.db, s.rdb, userID)
	}
	return err
}

func (s *followService) isFollow(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	followID, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	userID := web.CurrentUser(r).ID
	key := keys.FollowsKey + strconv.FormatInt(userID, 10)
	member, err := s.rdb.SIsMember(ctx, key, strconv.FormatInt(followID, 10)).Result()
	if err != nil {
		return nil, err
	}
	if member {
		return common.OK(true), nil
	}
	n, err := s.rdb.Exists(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if n == 1 {
		return common.OK(false), nil
	}
	// 集合不在 Redis：回源 DB 并重建
	follows, err := reloadFollows(ctx, s.db, s.rdb, userID)
	if err != nil {
		return nil, err
	}
	for _, id := range follows {
		if id == followID {
			return common.OK(true), nil
		}
	}
	return common.OK(false), nil
}

func (s *followService) followCommonsQuery(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	id, err := web.QueryInt64Required(r, "id")
	if err != nil {
		return nil, err
	}
	return s.followCommons(r, id)
}

func (s *followService) followCommonsPath(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	return s.followCommons(r, id)
}

// followCommons 共同关注：两个关注集合求交集（先确保两边都在 Redis 里，否则交集会少）。
func (s *followService) followCommons(r *http.Request, otherID int64) (*common.Result, error) {
	ctx := r.Context()
	userID := web.CurrentUser(r).ID
	if err := s.ensureLoaded(ctx, userID); err != nil {
		return nil, err
	}
	if err := s.ensureLoaded(ctx, otherID); err != nil {
		return nil, err
	}
	members, err := s.rdb.SInter(ctx, keys.FollowsKey+strconv.FormatInt(userID, 10),
		keys.FollowsKey+strconv.FormatInt(otherID, 10)).Result()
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
