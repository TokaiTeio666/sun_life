// migrate：一次性任务，在业务服务启动前执行数据库结构迁移，空库时导入演示数据。
//
//	migrate            迁移到最新版本（默认）
//	migrate status     打印各迁移的执行状态
//	migrate down-to N  回滚到版本 N（只用于开发 / 演练，生产回滚应写新的前向迁移）
//
// 并发安全：goose 用 PostgreSQL advisory lock 串行化，多个 migrate 同时启动也只有一个在执行。
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"hmdp/migrations"
	"hmdp/pkg/config"
	"hmdp/pkg/web"
)

func main() {
	web.SetupLogging("migrate")
	if err := run(os.Args[1:]); err != nil {
		slog.Error("迁移失败", "err", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	db, err := openWithRetry(ctx, config.Str("PG_DSN", "postgres://postgres:123456@127.0.0.1:5432/hmdp?sslmode=disable"))
	if err != nil {
		return err
	}
	defer db.Close()

	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}

	cmd := "up"
	if len(args) > 0 {
		cmd = args[0]
	}
	switch cmd {
	case "up":
		results, err := p.Up(ctx)
		for _, r := range results {
			slog.Info("已执行迁移", "version", r.Source.Version, "file", r.Source.Path, "duration", r.Duration.String())
		}
		if err != nil {
			return err
		}
		v, err := p.GetDBVersion(ctx)
		if err != nil {
			return err
		}
		slog.Info("数据库结构已是最新", "version", v, "applied", len(results))
		if config.Bool("HMDP_SEED", true) {
			return seed(ctx, db)
		}
		return nil
	case "status":
		st, err := p.Status(ctx)
		if err != nil {
			return err
		}
		for _, s := range st {
			fmt.Printf("%-6d %-10s %s\n", s.Source.Version, s.State, s.Source.Path)
		}
		return nil
	case "down-to":
		if len(args) < 2 {
			return errors.New("用法：migrate down-to <版本号>")
		}
		v, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return err
		}
		results, err := p.DownTo(ctx, v)
		for _, r := range results {
			slog.Info("已回滚迁移", "version", r.Source.Version, "file", r.Source.Path)
		}
		return err
	default:
		return fmt.Errorf("未知命令 %q（up / status / down-to N）", cmd)
	}
}

// openWithRetry 数据库刚启动时可能还没就绪（HA 模式下还可能正在切主），最多等 2 分钟。
func openWithRetry(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = db.PingContext(pctx)
		cancel()
		if err == nil {
			return db, nil
		}
		if time.Now().After(deadline) {
			_ = db.Close()
			return nil, fmt.Errorf("连接数据库超时: %w", err)
		}
		slog.Warn("数据库未就绪，稍后重试", "err", err)
		time.Sleep(2 * time.Second)
	}
}

// seed 空库（没有店铺类型）时导入演示数据，一个事务内完成，导入一半失败不会留下残缺数据。
func seed(ctx context.Context, db *sql.DB) error {
	var n int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tb_shop_type`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		slog.Info("已有数据，跳过演示数据导入")
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, migrations.Seed); err != nil {
		return fmt.Errorf("导入演示数据: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	slog.Info("演示数据导入完成")
	return nil
}

var _ = stdlib.GetDefaultDriver // 注册 database/sql 驱动 "pgx"
