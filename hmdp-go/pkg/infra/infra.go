// Package infra 创建各服务共用的基础设施连接：PostgreSQL 连接池、Redis 客户端。
package infra

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/config"
	"hmdp/pkg/telemetry"
)

// NewPG 按环境变量创建连接池：
//
//	PG_DSN       默认 postgres://postgres:123456@127.0.0.1:5433/hmdp
//	DB_POOL_MAX  每个服务实例的连接上限（4 个服务 × 副本数 × 该值 < PG max_connections）
//
// 主从高可用：PG_DSN 写多个主机并加 target_session_attrs=read-write，例如
//
//	postgres://u:p@pg-1:5432,pg-2:5432/hmdp?target_session_attrs=read-write
//
// pgx 建连时依次尝试各主机，只接受可写的那个（当前主库）。主库宕机、从库被提升后，
// 坏连接被淘汰，新连接自动落到新主库，应用不用重启。
func NewPG(ctx context.Context, defaultPoolMax int) (*pgxpool.Pool, error) {
	dsn := config.Str("PG_DSN", "postgres://postgres:123456@127.0.0.1:5433/hmdp?sslmode=disable")
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("解析 PG_DSN 失败: %w", err)
	}
	cfg.MaxConns = int32(config.Int("DB_POOL_MAX", defaultPoolMax))
	cfg.MinConns = int32(min(4, int(cfg.MaxConns)))
	cfg.MaxConnIdleTime = 10 * time.Minute
	cfg.MaxConnLifetime = 30 * time.Minute
	// 回源 DB 的连接超时 800ms（DB_CONN_TIMEOUT_MS）：
	//   - 建连（TCP + PG 握手）超过 800ms 放弃，pgx 换下一个主机/报错；
	//   - 从连接池等连接的超时没有池级配置，由请求 ctx 的截止时间控制，见 DBTimeout。
	// 两种超时都会落到 web.writeError 的 db_conn_timeout 分支：503 + Retry-After，而不是让请求一直挂着。
	connectTimeout := config.Millis("DB_CONN_TIMEOUT_MS", 800)
	cfg.ConnConfig.ConnectTimeout = connectTimeout
	// 主从切换后尽快发现坏连接（默认 1 分钟）
	cfg.HealthCheckPeriod = 5 * time.Second
	if telemetry.Enabled() {
		// 每条 SQL 一个 span；不记录参数（可能含手机号等敏感信息）
		cfg.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithDisableQuerySpanNamePrefix(), otelpgx.WithTrimSQLInSpanName())
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("连接 PostgreSQL 失败: %w", err)
	}
	hosts := []string{cfg.ConnConfig.Host}
	for _, fb := range cfg.ConnConfig.Fallbacks {
		hosts = append(hosts, fb.Host)
	}
	slog.Info("PostgreSQL 连接池就绪", "maxConns", cfg.MaxConns, "hosts", strings.Join(hosts, ","))
	return pool, nil
}

// DBTimeout 给一次 DB 回源（从连接池等连接 + 执行查询）加上 800ms 的截止时间（DB_CONN_TIMEOUT_MS）。
// pgxpool 没有 Hikari connection-timeout 那样的「等连接超时」配置，等连接只能靠 ctx 的截止时间：
// 池里连接都被占满时，请求最多等 800ms 就返回 context.DeadlineExceeded，被 web.writeError 映射成
// 503 + Retry-After（reason=db_conn_timeout），不会无限排队。
func DBTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, config.Millis("DB_CONN_TIMEOUT_MS", 800))
}

// NewRedis 按环境变量创建 Redis 客户端：
//
//	单机：REDIS_ADDR（默认 127.0.0.1:6380）
//	哨兵：REDIS_SENTINEL_ADDRS（逗号分隔）+ REDIS_MASTER_NAME（默认 mymaster）
//	公共：REDIS_PASSWORD、REDIS_POOL_SIZE
//
// 哨兵模式下返回的仍是 *redis.Client：客户端向哨兵询问当前主节点，主从切换后自动重连新主，
// Lua 脚本、Pub/Sub、pipeline 的用法与单机完全一样（这也是选哨兵而不是 Cluster 的原因：
// 秒杀 / 点赞 Lua 都是多 key 脚本，Cluster 下需要改成同一 hash tag）。
func NewRedis(ctx context.Context) (*redis.Client, error) {
	var rdb *redis.Client
	if sentinels := config.List("REDIS_SENTINEL_ADDRS", ""); len(sentinels) > 0 {
		master := config.Str("REDIS_MASTER_NAME", "mymaster")
		rdb = redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       master,
			SentinelAddrs:    sentinels,
			SentinelPassword: config.Str("REDIS_SENTINEL_PASSWORD", ""),
			Password:         config.Str("REDIS_PASSWORD", ""),
			PoolSize:         config.Int("REDIS_POOL_SIZE", 50),
			MinIdleConns:     5,
			DialTimeout:      2 * time.Second,
			ReadTimeout:      2 * time.Second,
			WriteTimeout:     2 * time.Second,
			PoolTimeout:      2 * time.Second,
			// 切换期间旧主拒绝写（READONLY）或连不上时，重试几次等哨兵选出新主
			MaxRetries:      3,
			MinRetryBackoff: 100 * time.Millisecond,
			MaxRetryBackoff: time.Second,
		})
		slog.Info("Redis 使用哨兵模式", "master", master, "sentinels", strings.Join(sentinels, ","))
	} else {
		rdb = redis.NewClient(&redis.Options{
			Addr:         config.Str("REDIS_ADDR", "127.0.0.1:6380"),
			Password:     config.Str("REDIS_PASSWORD", ""),
			PoolSize:     config.Int("REDIS_POOL_SIZE", 50),
			MinIdleConns: 5,
			DialTimeout:  2 * time.Second,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
			PoolTimeout:  2 * time.Second,
		})
	}
	if telemetry.Enabled() {
		if err := redisotel.InstrumentTracing(rdb, redisotel.WithDBStatement(false)); err != nil {
			slog.Warn("Redis 链路埋点失败", "err", err)
		}
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("连接 Redis 失败: %w", err)
	}
	return rdb, nil
}
