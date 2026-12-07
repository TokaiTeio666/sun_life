package infra

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
)

type redisErr string

func (e redisErr) Error() string { return string(e) }
func (redisErr) RedisError()     {}

var _ redis.Error = redisErr("")

func TestIsUnavailable(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"主库被关闭", &pgconn.PgError{Code: "57P01"}, true},
		{"连接异常 08006", fmt.Errorf("wrap: %w", &pgconn.PgError{Code: "08006"}), true},
		{"连到只读节点", &pgconn.PgError{Code: "25006"}, true},
		{"主键冲突", &pgconn.PgError{Code: "23505"}, false},
		{"语法错误", &pgconn.PgError{Code: "42601"}, false},
		{"连接中断", io.ErrUnexpectedEOF, true},
		{"Redis 旧主只读", redisErr("READONLY You can't write against a read only replica."), true},
		{"Redis 从库不足", redisErr("NOREPLICAS Not enough good replicas to write."), true},
		{"Redis 类型错误", redisErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false},
		{"业务错误", errors.New("DB 库存不足"), false},
	}
	for _, c := range cases {
		if got := IsUnavailable(c.err); got != c.want {
			t.Errorf("%s: IsUnavailable = %v, want %v", c.name, got, c.want)
		}
	}
}
