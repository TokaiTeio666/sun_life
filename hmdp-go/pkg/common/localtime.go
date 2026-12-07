package common

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"
)

const localTimeLayout = "2006-01-02T15:04:05"

// LocalTime 对应 PostgreSQL 的 timestamp（不带时区）与 Java 的 LocalDateTime。
//
// JSON 格式与 Jackson 的 LocalDateTime 一致："2006-01-02T15:04:05"（不带时区）。
// pgx 把 timestamp 扫描成「墙上时间 + UTC」的 time.Time；这里统一换成进程本地时区（容器 TZ=Asia/Shanghai），
// 与 PG 的 timezone 设置一致，换算 epoch 毫秒（秒杀活动时间）时才不会差 8 小时。
type LocalTime struct {
	time.Time
}

func NewLocalTime(t time.Time) LocalTime { return LocalTime{Time: t.In(time.Local)} }

func (t LocalTime) MarshalJSON() ([]byte, error) {
	if t.IsZero() {
		return []byte("null"), nil
	}
	return []byte(`"` + t.Format(localTimeLayout) + `"`), nil
}

var parseLayouts = []string{
	localTimeLayout,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05",
	time.RFC3339Nano,
}

func (t *LocalTime) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		t.Time = time.Time{}
		return nil
	}
	for _, layout := range parseLayouts {
		if v, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			t.Time = v.In(time.Local)
			return nil
		}
	}
	return fmt.Errorf("无法解析时间 %q，格式应为 yyyy-MM-ddTHH:mm:ss", s)
}

// Scan 实现 sql.Scanner（pgx 支持）：把 timestamp 的墙上时间解释为本地时区。
func (t *LocalTime) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		t.Time = time.Time{}
		return nil
	case time.Time:
		t.Time = time.Date(v.Year(), v.Month(), v.Day(), v.Hour(), v.Minute(), v.Second(), v.Nanosecond(), time.Local)
		return nil
	default:
		return errors.New("LocalTime: 不支持的类型")
	}
}

// Value 实现 driver.Valuer：按本地墙上时间写入 timestamp 列。
func (t LocalTime) Value() (driver.Value, error) {
	if t.IsZero() {
		return nil, nil
	}
	lt := t.In(time.Local)
	return time.Date(lt.Year(), lt.Month(), lt.Day(), lt.Hour(), lt.Minute(), lt.Second(), lt.Nanosecond(), time.UTC), nil
}

// LocalDate 对应 PostgreSQL 的 date，JSON 格式 "2006-01-02"。
type LocalDate struct {
	time.Time
}

func (d LocalDate) MarshalJSON() ([]byte, error) {
	if d.IsZero() {
		return []byte("null"), nil
	}
	return []byte(`"` + d.Format("2006-01-02") + `"`), nil
}

func (d *LocalDate) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		d.Time = time.Time{}
		return nil
	case time.Time:
		d.Time = v
		return nil
	default:
		return errors.New("LocalDate: 不支持的类型")
	}
}
