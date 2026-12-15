package web

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"hmdp/pkg/common"
	"hmdp/pkg/keys"
	"hmdp/pkg/localcache"
)

type ctxKey struct{}

// LoginUserCacheName 与 Java 版 LoginUserCache 的广播名一致。
const LoginUserCacheName = "loginUser"

// Auth 解析登录态（对应 Java 版 RefreshInterceptor）：
// 请求头 authorization 里的 token → 本地短缓存 → Redis hash login:token:{token}；按需续期。
// 每个服务都挂这个中间件，登录态是 Redis 里的共享数据，不需要调用 user-service。
type Auth struct {
	rdb   *redis.Client
	cache *localcache.Cache[string, common.UserDTO]
}

func NewAuth(rdb *redis.Client, bc *localcache.Broadcaster, localTTL time.Duration, localSize int) *Auth {
	return &Auth{
		rdb:   rdb,
		cache: localcache.New[string, common.UserDTO](LoginUserCacheName, localSize, localTTL, bc, localcache.StringKey),
	}
}

// EvictToken 退出登录时调用：删本机缓存并广播给所有服务的所有副本。
func (a *Auth) EvictToken(ctx context.Context, token string) {
	a.cache.Evict(ctx, token, token)
}

// Lookup 按 token 解析登录用户，未登录返回 nil。
// WebSocket 握手无法设置请求头（浏览器 WebSocket API 限制），所以在 query 参数里带 token，
// 由处理器自己调用本方法鉴权。
func (a *Auth) Lookup(ctx context.Context, token string) *common.UserDTO {
	if token == "" {
		return nil
	}
	if u, ok := a.cache.Get(token); ok {
		return &u
	}
	return a.load(ctx, token)
}

func (a *Auth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("authorization")
		if token == "" {
			next.ServeHTTP(w, r)
			return
		}
		if u, ok := a.cache.Get(token); ok {
			next.ServeHTTP(w, r.WithContext(WithUser(r.Context(), &u)))
			return
		}
		u := a.load(r.Context(), token)
		if u == nil {
			next.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithUser(r.Context(), u)))
	})
}

func (a *Auth) load(ctx context.Context, token string) *common.UserDTO {
	key := keys.LoginUserKey + token
	m, err := a.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		slog.Warn("读取登录态失败，按未登录处理", "err", err)
		return nil
	}
	if len(m) == 0 {
		return nil
	}
	id, err := strconv.ParseInt(m["id"], 10, 64)
	if err != nil {
		return nil
	}
	u := common.UserDTO{ID: id, NickName: m["nickName"], Icon: m["icon"]}
	a.cache.Put(token, u)
	// 按需续期：距上次续期超过 30 分钟才写 Redis
	now := time.Now().UnixMilli()
	last, _ := strconv.ParseInt(m[keys.LoginRefreshAtField], 10, 64)
	if now-last > keys.LoginRefreshInterval.Milliseconds() {
		pipe := a.rdb.Pipeline()
		pipe.HSet(ctx, key, keys.LoginRefreshAtField, strconv.FormatInt(now, 10))
		pipe.Expire(ctx, key, keys.LoginUserTTL)
		if _, err := pipe.Exec(ctx); err != nil {
			slog.Warn("登录态续期失败", "err", err)
		}
	}
	return &u
}

func WithUser(ctx context.Context, u *common.UserDTO) context.Context {
	return context.WithValue(ctx, ctxKey{}, u)
}

// CurrentUser 当前登录用户；未登录返回 nil。
func CurrentUser(r *http.Request) *common.UserDTO {
	u, _ := r.Context().Value(ctxKey{}).(*common.UserDTO)
	return u
}

// RequireLogin 未登录返回 401（空响应体，前端据此跳转登录页）。
func RequireLogin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if CurrentUser(r) == nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
