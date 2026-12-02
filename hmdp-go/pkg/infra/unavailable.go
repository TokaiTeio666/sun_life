package infra

import (
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
)

// IsUnavailable 存储暂时不可用：主从切换中、连接被断开、连到了只读节点、Redis 主库尚未选出等。
// 这类错误等一会儿就会恢复，消费者应原地等待重试（不计入重试次数、不进死信），HTTP 接口返回 503。
// 与数据错误（主键冲突、库存不足、SQL 错误）区分开：后者重试多少次都不会成功。
func IsUnavailable(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "57P01", "57P02", "57P03": // admin_shutdown / crash_shutdown / cannot_connect_now（主库被停、从库提升中）
			return true
		case "25006": // read_only_sql_transaction：连到了从库或被隔离的旧主
			return true
		}
		return strings.HasPrefix(pgErr.Code, "08") // connection_exception
	}
	var connErr *pgconn.ConnectError
	if errors.As(err, &connErr) {
		return true
	}
	var redisErr redis.Error
	if errors.As(err, &redisErr) {
		msg := redisErr.Error()
		for _, prefix := range []string{"READONLY", "LOADING", "MASTERDOWN", "NOREPLICAS", "TRYAGAIN", "CLUSTERDOWN"} {
			if strings.HasPrefix(msg, prefix) {
				return true
			}
		}
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	// pgx：请求还没发到服务端就失败（例如连接已断开），重试是安全的
	return pgconn.SafeToRetry(err)
}
