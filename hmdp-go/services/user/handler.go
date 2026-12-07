package main

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/common"
	"hmdp/pkg/keys"
	"hmdp/pkg/web"
)

var phoneRegex = regexp.MustCompile(`^1([38][0-9]|4[579]|5[0-3,5-9]|6[6]|7[0135678]|9[89])\d{8}$`)

type handler struct {
	db   *pgxpool.Pool
	rdb  *redis.Client
	auth *web.Auth
}

func (h *handler) routes(rt *web.Router) {
	rt.Public("POST /user/code", h.sendCode)
	rt.Public("POST /user/login", h.login)
	rt.Public("POST /user/logout", h.logout)
	rt.Login("GET /user/me", h.me)
	rt.Login("GET /user/info/{id}", h.info)
	rt.Login("GET /user/{id}", h.queryUserByID)
	rt.Login("GET /user/sign/count", h.signCount)
	rt.Login("POST /user/sign", h.sign)
	// 内部接口：blog-service 批量查询作者 / 点赞用户 / 共同关注。网关不转发 /internal
	rt.Public("GET /internal/users", h.internalUsers)
}

// ---------------------------------------------------------------- 登录

func (h *handler) sendCode(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	phone := r.FormValue("phone")
	// 限流：同一手机号 60s 内只能发 1 次（SET NX EX，原子）
	if strings.TrimSpace(phone) != "" {
		first, err := h.rdb.SetNX(ctx, keys.LoginCodeLimitPhone+phone, "1", 60*time.Second).Result()
		if err != nil {
			return nil, err
		}
		if !first {
			return common.Fail("验证码发送过于频繁，请稍后再试"), nil
		}
	}
	// 限流：同一 IP 每小时最多 20 次（nginx 透传 X-Real-IP）
	ipKey := keys.LoginCodeLimitIP + clientIP(r)
	count, err := h.rdb.Incr(ctx, ipKey).Result()
	if err != nil {
		return nil, err
	}
	if count == 1 {
		h.rdb.Expire(ctx, ipKey, time.Hour)
	}
	if count > 20 {
		return common.Fail("请求过于频繁，请稍后再试"), nil
	}
	if !phoneRegex.MatchString(phone) {
		return common.Fail("手机号格式错误！"), nil
	}
	code := randomDigits(6)
	if err := h.rdb.Set(ctx, keys.LoginCodeKey+phone, code, keys.LoginCodeTTL).Err(); err != nil {
		return nil, err
	}
	// 模拟短信：真实环境替换为短信服务商 SDK。info 级别，便于本地从日志取验证码
	slog.Info("发送短信验证码成功", "phone", phone, "code", code)
	return common.OKEmpty(), nil
}

type loginForm struct {
	Phone    string `json:"phone"`
	Code     string `json:"code"`
	Password string `json:"password"`
}

func (h *handler) login(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	ctx := r.Context()
	var form loginForm
	if err := web.DecodeJSON(r, &form); err != nil {
		return nil, err
	}
	if !phoneRegex.MatchString(form.Phone) {
		return common.Fail("手机号格式错误！"), nil
	}
	cached, err := h.rdb.Get(ctx, keys.LoginCodeKey+form.Phone).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	if cached == "" || cached != form.Code {
		return common.Fail("验证码错误"), nil
	}
	// 查询或创建用户
	u, err := h.findOrCreateUser(ctx, form.Phone)
	if err != nil {
		return nil, err
	}
	// 登录态：hash login:token:{token}，字段与 Java 版一致（id / nickName / icon / refreshAt），新老服务可共用
	token := uuid.NewString()
	key := keys.LoginUserKey + token
	pipe := h.rdb.Pipeline()
	pipe.HSet(ctx, key, map[string]any{
		"id":                     strconv.FormatInt(u.ID, 10),
		"nickName":               u.NickName,
		"icon":                   u.Icon,
		keys.LoginRefreshAtField: strconv.FormatInt(time.Now().UnixMilli(), 10),
	})
	pipe.Expire(ctx, key, keys.LoginUserTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	return common.OK(token), nil
}

func (h *handler) logout(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	token := r.Header.Get("authorization")
	if token == "" {
		return common.Fail("未登录"), nil
	}
	// 先删 Redis 再删本地缓存并广播（顺序不能反：先删本地的话，并发请求可能在 Redis 删除前又把它读回本地）
	if err := h.rdb.Del(r.Context(), keys.LoginUserKey+token).Err(); err != nil {
		return nil, err
	}
	h.auth.EvictToken(r.Context(), token)
	return common.OKEmpty(), nil
}

// findOrCreateUser 老用户只读一次；新用户 INSERT ... ON CONFLICT DO NOTHING，
// 同一手机号并发首次登录时没插进去的那个请求再读一次。
func (h *handler) findOrCreateUser(ctx context.Context, phone string) (common.UserDTO, error) {
	const selectSQL = `SELECT id, COALESCE(nick_name, ''), COALESCE(icon, '') FROM tb_user WHERE phone = $1`
	var u common.UserDTO
	err := h.db.QueryRow(ctx, selectSQL, phone).Scan(&u.ID, &u.NickName, &u.Icon)
	if err == nil || !errors.Is(err, pgx.ErrNoRows) {
		return u, err
	}
	err = h.db.QueryRow(ctx,
		`INSERT INTO tb_user (phone, nick_name) VALUES ($1, $2) ON CONFLICT (phone) DO NOTHING
		 RETURNING id, COALESCE(nick_name, ''), COALESCE(icon, '')`,
		phone, "user_"+randomString(6)).Scan(&u.ID, &u.NickName, &u.Icon)
	if errors.Is(err, pgx.ErrNoRows) {
		err = h.db.QueryRow(ctx, selectSQL, phone).Scan(&u.ID, &u.NickName, &u.Icon)
	}
	return u, err
}

func (h *handler) me(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	return common.OK(web.CurrentUser(r)), nil
}

// ---------------------------------------------------------------- 用户信息

type userInfo struct {
	UserID    int64             `json:"userId"`
	City      *string           `json:"city,omitempty"`
	Introduce *string           `json:"introduce,omitempty"`
	Fans      *int32            `json:"fans,omitempty"`
	Followee  *int32            `json:"followee,omitempty"`
	Gender    *int16            `json:"gender,omitempty"`
	Birthday  *common.LocalDate `json:"birthday,omitempty"`
	Credits   *int32            `json:"credits,omitempty"`
	Level     *int16            `json:"level,omitempty"`
}

func (h *handler) info(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	var info userInfo
	var birthday common.LocalDate
	err = h.db.QueryRow(r.Context(),
		`SELECT user_id, city, introduce, fans, followee, gender, birthday, credits, level
		 FROM tb_user_info WHERE user_id = $1`, id).
		Scan(&info.UserID, &info.City, &info.Introduce, &info.Fans, &info.Followee, &info.Gender, &birthday, &info.Credits, &info.Level)
	if errors.Is(err, pgx.ErrNoRows) {
		// 没有详情：第一次查看
		return common.OKEmpty(), nil
	}
	if err != nil {
		return nil, err
	}
	if !birthday.IsZero() {
		info.Birthday = &birthday
	}
	return common.OK(info), nil
}

func (h *handler) queryUserByID(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	id, err := web.PathInt64(r, "id")
	if err != nil {
		return nil, err
	}
	users, err := h.listUsers(r, []int64{id})
	if err != nil {
		return nil, err
	}
	if len(users) == 0 {
		return common.OKEmpty(), nil
	}
	return common.OK(users[0]), nil
}

func (h *handler) internalUsers(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	var ids []int64
	for _, s := range strings.Split(r.URL.Query().Get("ids"), ",") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, web.BadRequest("参数 ids 格式错误")
		}
		ids = append(ids, id)
	}
	if len(ids) > 1000 {
		return nil, web.BadRequest("一次最多查询 1000 个用户")
	}
	users, err := h.listUsers(r, ids)
	if err != nil {
		return nil, err
	}
	return common.OK(users), nil
}

func (h *handler) listUsers(r *http.Request, ids []int64) ([]common.UserDTO, error) {
	users := make([]common.UserDTO, 0, len(ids))
	if len(ids) == 0 {
		return users, nil
	}
	rows, err := h.db.Query(r.Context(),
		`SELECT id, COALESCE(nick_name, ''), COALESCE(icon, '') FROM tb_user WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var u common.UserDTO
		if err := rows.Scan(&u.ID, &u.NickName, &u.Icon); err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, rows.Err()
}

// ---------------------------------------------------------------- 签到（BitMap）

func signKey(userID int64, now time.Time) string {
	return keys.UserSignKey + strconv.FormatInt(userID, 10) + now.Format(":200601")
}

func (h *handler) sign(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	now := time.Now()
	key := signKey(web.CurrentUser(r).ID, now)
	if err := h.rdb.SetBit(r.Context(), key, int64(now.Day()-1), 1).Err(); err != nil {
		return nil, err
	}
	return common.OKEmpty(), nil
}

// signCount 本月截至今天的连续签到天数：BITFIELD GET u{今天是几号} 0，从最低位往前数连续的 1。
func (h *handler) signCount(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	now := time.Now()
	key := signKey(web.CurrentUser(r).ID, now)
	res, err := h.rdb.BitField(r.Context(), key, "GET", "u"+strconv.Itoa(now.Day()), 0).Result()
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return common.OK(0), nil
	}
	return common.OK(consecutiveOnes(uint64(res[0]))), nil
}

func consecutiveOnes(num uint64) int {
	count := 0
	for num&1 == 1 {
		count++
		num >>= 1
	}
	return count
}

// ---------------------------------------------------------------- 工具

func clientIP(r *http.Request) string {
	if ip := r.Header.Get("X-Real-IP"); ip != "" {
		return ip
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func randomDigits(n int) string { return randomFrom("0123456789", n) }

func randomString(n int) string { return randomFrom("abcdefghijklmnopqrstuvwxyz0123456789", n) }

func randomFrom(alphabet string, n int) string {
	b := make([]byte, n)
	max := big.NewInt(int64(len(alphabet)))
	for i := range b {
		v, err := rand.Int(rand.Reader, max)
		if err != nil {
			panic(err)
		}
		b[i] = alphabet[v.Int64()]
	}
	return string(b)
}
