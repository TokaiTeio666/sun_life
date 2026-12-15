// Package web 是各服务共用的 HTTP 层：路由注册、统一响应与错误处理、登录态、指标、优雅停机。
package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"hmdp/pkg/common"
	"hmdp/pkg/infra"
)

// Handler 业务处理函数：返回 Result（HTTP 200）或错误（由 writeError 统一映射）。
type Handler func(w http.ResponseWriter, r *http.Request) (*common.Result, error)

// BadRequestError 参数错误，返回 HTTP 400（与 Spring 参数绑定失败的行为一致）。
type BadRequestError struct{ Msg string }

func (e *BadRequestError) Error() string { return e.Msg }

func BadRequest(format string, args ...any) error {
	return &BadRequestError{Msg: fmt.Sprintf(format, args...)}
}

// Router 包装 http.ServeMux（Go 1.22+ 支持 "METHOD /path/{param}" 路由）。
type Router struct {
	Mux  *http.ServeMux
	auth *Auth
	raw  []rawRoute
}

type rawRoute struct {
	pattern string
	handler http.Handler
}

func NewRouter(auth *Auth) *Router {
	return &Router{Mux: http.NewServeMux(), auth: auth}
}

// Raw 注册不经过通用中间件链的处理器，目前只给 WebSocket 用：
// 握手需要 Hijack（指标 / 追踪包装器可能不支持），而且长连接的存活时间不是 HTTP 请求耗时，
// 放进 http_server_requests_seconds 会污染 P99。处理器自己负责鉴权与日志。
func (rt *Router) Raw(pattern string, h http.Handler) {
	rt.raw = append(rt.raw, rawRoute{pattern: pattern, handler: h})
}

// Public 无需登录的接口（Java 版 MvcConfig 的 excludePathPatterns）。
func (rt *Router) Public(pattern string, h Handler) {
	rt.Mux.Handle(pattern, recordRoute(adapt(h)))
}

// Login 需要登录的接口：未登录返回 401（与 Java 版 LoginInterceptor 一致）。
func (rt *Router) Login(pattern string, h Handler) {
	rt.Mux.Handle(pattern, recordRoute(RequireLogin(adapt(h))))
}

// Handler 返回完整的中间件链：recover → 链路追踪 → 指标 → 登录态解析 → 路由。
// otelhttp 读取请求头里的 traceparent（上游服务传来的）开 server span；未启用追踪时是 no-op。
func (rt *Router) Handler(app string) http.Handler {
	var h http.Handler = rt.Mux
	if rt.auth != nil {
		h = rt.auth.Middleware(h)
	}
	h = Recover(otelhttp.NewHandler(Metrics(app, h), app))
	if len(rt.raw) == 0 {
		return h
	}
	// 把 raw 路由放在中间件链外面：ServeMux 按最长前缀匹配，/im/ws 命中 raw，其余落到 h。
	top := http.NewServeMux()
	for _, rr := range rt.raw {
		top.Handle(rr.pattern, Recover(rr.handler))
	}
	top.Handle("/", h)
	return top
}

func adapt(h Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		res, err := h(w, r)
		if err != nil {
			writeError(w, r, err)
			return
		}
		if res != nil {
			WriteJSON(w, http.StatusOK, res)
		}
	})
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var overloadRejected = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "hmdp_http_busy_total",
	Help: "因过载返回 503 的请求数",
}, []string{"reason"})

func init() {
	for _, r := range []string{"db_gate", "db_conn_timeout", "storage_unavailable"} {
		overloadRejected.WithLabelValues(r)
	}
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	var bad *BadRequestError
	switch {
	case errors.As(err, &bad):
		WriteJSON(w, http.StatusBadRequest, common.Fail(bad.Msg))
	case errors.Is(err, infra.ErrBusy):
		busy(w, "db_gate")
	case isOverload(err):
		// 等 DB 连接超时 / 请求被取消属于过载，返回 503，不打堆栈
		busy(w, "db_conn_timeout")
	case infra.IsUnavailable(err):
		// 存储主从切换中（连接断开、连到只读节点、Redis 尚未选出新主）：返回 503 + Retry-After，客户端稍后重试
		slog.WarnContext(r.Context(), "存储暂不可用", "method", r.Method, "path", r.URL.Path, "err", err)
		busy(w, "storage_unavailable")
	default:
		slog.ErrorContext(r.Context(), "请求处理失败", "method", r.Method, "path", r.URL.Path, "err", err)
		WriteJSON(w, http.StatusOK, common.Fail("服务器异常"))
	}
}

func busy(w http.ResponseWriter, reason string) {
	overloadRejected.WithLabelValues(reason).Inc()
	w.Header().Set("Retry-After", "1")
	WriteJSON(w, http.StatusServiceUnavailable, common.Fail("系统繁忙，请稍后再试"))
}

func isOverload(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// 53300 too_many_connections
		return pgErr.Code == "53300"
	}
	// 获取连接 / 执行超时（DB_QUERY_TIMEOUT_MS）算过载；客户端主动断开（context.Canceled）不算
	return pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded)
}

// Recover 兜底：panic 记日志并返回「服务器异常」。
func Recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(v)
				}
				slog.ErrorContext(r.Context(), "请求处理 panic", "method", r.Method, "path", r.URL.Path, "panic", v)
				WriteJSON(w, http.StatusOK, common.Fail("服务器异常"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

var httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	// 与 Spring Boot Actuator 的指标同名，沿用原 Grafana 面板的查询
	Name:    "http_server_requests_seconds",
	Help:    "HTTP 请求耗时",
	Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
}, []string{"application", "method", "uri", "status"})

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// routeKey 指向一个由路由匹配后回填的模板路径。
// 不能直接读外层 r.Pattern：登录态中间件用 r.WithContext 复制了请求，mux 把 Pattern 写在副本上，
// 外层看到的是空串（之前带 token 的请求在指标里都被记成 UNKNOWN）。
type routeKey struct{}

// recordRoute 包在每个注册到 mux 的 handler 外面，把匹配到的路由模板回填给 Metrics。
func recordRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p, ok := r.Context().Value(routeKey{}).(*string); ok {
			*p = r.Pattern
		}
		next.ServeHTTP(w, r)
	})
}

func Metrics(app string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		route := new(string)
		r = r.WithContext(context.WithValue(r.Context(), routeKey{}, route))
		next.ServeHTTP(rec, r)
		uri := *route
		if uri == "" {
			uri = "UNKNOWN"
		} else if _, path, ok := strings.Cut(uri, " "); ok {
			uri = path
		}
		elapsed := time.Since(start)
		httpDuration.WithLabelValues(app, r.Method, uri, strconv.Itoa(rec.status)).Observe(elapsed.Seconds())
		logRequest(r.Context(), r.Method, uri, rec.status, elapsed)
		// 路由匹配后才知道模板路径：span 名用 "GET /shop/{id}"，同一接口的链路聚合在一起
		if span := trace.SpanFromContext(r.Context()); span.IsRecording() {
			span.SetName(r.Method + " " + uri)
			span.SetAttributes(attribute.String("http.route", uri))
		}
	})
}

// ---------------------------------------------------------------- 参数解析

func PathInt64(r *http.Request, name string) (int64, error) {
	v, err := strconv.ParseInt(r.PathValue(name), 10, 64)
	if err != nil {
		return 0, BadRequest("参数 %s 格式错误", name)
	}
	return v, nil
}

// QueryInt 读取整数查询参数，缺省时返回 def。
func QueryInt(r *http.Request, name string, def int) (int, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return def, nil
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, BadRequest("参数 %s 格式错误", name)
	}
	return v, nil
}

// QueryInt64 读取整数查询参数，缺省时返回 def。
func QueryInt64(r *http.Request, name string, def int64) (int64, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return def, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, BadRequest("参数 %s 格式错误", name)
	}
	return v, nil
}

// QueryInt64Required 读取必填的 int64 查询参数。
func QueryInt64Required(r *http.Request, name string) (int64, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return 0, BadRequest("缺少参数 %s", name)
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, BadRequest("参数 %s 格式错误", name)
	}
	return v, nil
}

// QueryFloatOpt 读取可选的浮点参数，缺省返回 nil。
func QueryFloatOpt(r *http.Request, name string) (*float64, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return nil, nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil, BadRequest("参数 %s 格式错误", name)
	}
	return &v, nil
}

// Page 把页码规范到 >= 1。
func Page(current int) int {
	if current < 1 {
		return 1
	}
	return current
}

func DecodeJSON(r *http.Request, v any) error {
	if err := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20)).Decode(v); err != nil {
		return BadRequest("请求体格式错误: %v", err)
	}
	return nil
}
