// Package config 从环境变量读取配置（容器化部署的惯例），每项都有与 Java 版 application.yaml 一致的默认值。
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

func Str(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func Int(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return def
}

func Int64(key string, def int64) int64 {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			return n
		}
	}
	return def
}

func Float(key string, def float64) float64 {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			return n
		}
	}
	return def
}

func Bool(key string, def bool) bool {
	if v, ok := os.LookupEnv(key); ok {
		if b, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
			return b
		}
	}
	return def
}

// Seconds 读取秒数并转为 Duration。
func Seconds(key string, def int) time.Duration {
	return time.Duration(Int(key, def)) * time.Second
}

// Millis 读取毫秒数并转为 Duration。
func Millis(key string, def int) time.Duration {
	return time.Duration(Int(key, def)) * time.Millisecond
}

// List 读取逗号分隔的列表。
func List(key, def string) []string {
	var out []string
	for _, s := range strings.Split(Str(key, def), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}
