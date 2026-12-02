// Package infra 创建各服务共用的基础设施连接：PostgreSQL 连接池、Redis 客户端。
package infra

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/config"
)

// NewPG 按环境变量创建连接池：
//
//	PG_DSN       默认 postgres://postgres:123456@127.0.0.1:5433/hmdp
//	DB_POOL_MAX  每个服务实例的连接上限（4 个服务 × 副本数 × 该值 < PG max_connections）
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
	slog.Info("PostgreSQL 连接池就绪", "maxConns", cfg.MaxConns)
	return pool, nil
}

// NewRedis 按环境变量创建 Redis 客户端：REDIS_ADDR（默认 127.0.0.1:6380）、REDIS_PASSWORD、REDIS_POOL_SIZE。
func NewRedis(ctx context.Context) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:         config.Str("REDIS_ADDR", "127.0.0.1:6380"),
		Password:     config.Str("REDIS_PASSWORD", ""),
		PoolSize:     config.Int("REDIS_POOL_SIZE", 50),
		MinIdleConns: 5,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		PoolTimeout:  2 * time.Second,
	})
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("连接 Redis 失败: %w", err)
	}
	return rdb, nil
}
