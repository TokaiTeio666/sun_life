// gateway：独立的 Go API 网关（Gin），全站唯一 API 入口。
//
// 前端 Nginx 把 8080 的 /api/** 与 8081 的直连入口统一反代到本服务（不再在 Nginx 里维护后端路由表），
// 本服务负责：
//   - 按路径第一段把请求路由到四个后端微服务：user / shop|shop-type / blog|blog-comments|follow|upload / voucher|voucher-order；
//   - 兼容 /api 前缀：Nginx 不再 rewrite，网关剥掉前缀后再转发（后端只注册了 /shop/{id} 这种路径）；
//   - 未知路径（含服务间内部接口 /internal/**）返回 404 JSON，不对外暴露；
//   - 反向代理：每个后端一个连接池（keepalive 复用），透传 authorization、traceparent 等请求头并追加 X-Forwarded-For；
//   - 后端连不上 / 响应超时分别返回 502 / 504 JSON（与业务 Result 同结构，success=false），不把 5xx 当 200；
//   - 自身指标 hmdp_gateway_requests_seconds{method,route,status}，路由标签是路径第一段（基数有界）；
//   - /actuator/prometheus、/actuator/health、/debug/pprof/* 在管理端口 :9090 暴露（web.Serve）。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"hmdp/pkg/common"
	"hmdp/pkg/config"
	"hmdp/pkg/telemetry"
	"hmdp/pkg/web"
)

const app = "gateway"

func main() {
	web.SetupLogging(app)
	if err := run(); err != nil {
		slog.Error("启动失败", "err", err)
		os.Exit(1)
	}
}

// backend 一个后端服务的反向代理。同一服务的多个路径前缀共用同一个 backend（共用一个连接池）。
type backend struct {
	proxy *httputil.ReverseProxy
}

// routeSpec 路径第一段 → 后端地址环境变量。与 Nginx 旧 map $hmdp_backend 的路由表一一对应。
type routeSpec struct {
	env      string
	def      string
	prefixes []string
}

var routeSpecs = []routeSpec{
	{"USER_SERVICE_URL", "http://user-service:8091", []string{"user"}},
	{"SHOP_SERVICE_URL", "http://shop-service:8092", []string{"shop", "shop-type"}},
	{"BLOG_SERVICE_URL", "http://blog-service:8093", []string{"blog", "blog-comments", "follow", "upload"}},
	{"SECKILL_SERVICE_URL", "http://seckill-service:8094", []string{"voucher", "voucher-order"}},
}

var gatewayRequests = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "hmdp_gateway_requests_seconds",
	Help:    "网关处理的请求耗时（route=路径第一段，未知路径记 unmatched）",
	Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
}, []string{"method", "route", "status"})

func run() error {
	ctx, stop := web.SignalContext()
	defer stop()
	defer telemetry.Init(ctx, app)()

	routes := map[string]*backend{}
	for _, spec := range routeSpecs {
		addr := config.Str(spec.env, spec.def)
		b, err := newBackend(spec.env, addr)
		if err != nil {
			return err
		}
		for _, p := range spec.prefixes {
			routes[p] = b
		}
		slog.Info("网关路由", "prefixes", spec.prefixes, "target", addr)
	}
	e := newEngine(routes)
	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8090"), config.Str("MGMT_ADDR", ":9090"), otelhttp.NewHandler(e, app))
}

func newBackend(name, rawURL string) (*backend, error) {
	target, err := url.Parse(rawURL)
	if err != nil || target.Scheme == "" || target.Host == "" {
		return nil, fmt.Errorf("%s=%q 不是合法地址（需要形如 http://host:port）", name, rawURL)
	}
	p := httputil.NewSingleHostReverseProxy(target)
	p.Transport = &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   128,
		IdleConnTimeout:       60 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
	}
	p.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		// 客户端自己断开（context.Canceled）不算网关错误，也不写响应
		if errors.Is(err, context.Canceled) {
			return
		}
		status, msg := http.StatusBadGateway, "后端服务暂不可用"
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() || errors.Is(err, context.DeadlineExceeded) {
			status, msg = http.StatusGatewayTimeout, "后端服务响应超时"
		}
		slog.Warn("网关转发失败", "backend", name, "method", r.Method, "path", r.URL.Path, "status", status, "err", err)
		web.WriteJSON(w, status, common.Fail(msg))
	}
	return &backend{proxy: p}, nil
}

// newEngine 组装 Gin 引擎：accessLog + recovery + NoRoute（全部请求按第一段查路由表转发）。
func newEngine(routes map[string]*backend) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	e := gin.New()
	e.Use(accessLog(), recovery())
	e.NoRoute(route(routes))
	return e
}

// route 路由中间件：剥掉 /api 前缀 → 取路径第一段查表 → 命中则交给该后端的 ReverseProxy，否则 404 JSON。
func route(routes map[string]*backend) gin.HandlerFunc {
	return func(c *gin.Context) {
		r := c.Request
		path := r.URL.Path
		if trimmed, ok := strings.CutPrefix(path, "/api/"); ok {
			// 网关剥掉 /api 前缀：后端路由是 /shop/{id}，不是 /api/shop/{id}（旧方案在 Nginx rewrite）
			path = "/" + trimmed
			if r.URL.RawPath != "" {
				r.URL.RawPath = strings.TrimPrefix(r.URL.RawPath, "/api")
			}
			r.URL.Path = path
		}
		seg, _, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		b := routes[seg]
		if b == nil || seg == "internal" {
			c.Set("route", "unmatched")
			c.JSON(http.StatusNotFound, common.Fail("接口不存在"))
			return
		}
		c.Set("route", "/"+seg)
		b.proxy.ServeHTTP(c.Writer, r)
	}
}

// recovery 兜底：panic 记日志并返回「服务器异常」JSON（与业务服务的 web.Recover 一致）。
func recovery() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if v := recover(); v != nil {
				if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(v)
				}
				slog.Error("网关请求 panic", "method", c.Request.Method, "path", c.Request.URL.Path, "panic", v)
				c.AbortWithStatusJSON(http.StatusOK, common.Fail("服务器异常"))
			}
		}()
		c.Next()
	}
}

// accessLog 记请求日志并上报 hmdp_gateway_requests_seconds。
func accessLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		elapsed := time.Since(start)
		rt, _ := c.Get("route")
		routeLabel, _ := rt.(string)
		if routeLabel == "" {
			routeLabel = "unmatched"
		}
		status := c.Writer.Status()
		gatewayRequests.WithLabelValues(c.Request.Method, routeLabel, strconv.Itoa(status)).Observe(elapsed.Seconds())
		slog.Debug("网关请求", "method", c.Request.Method, "path", c.Request.URL.Path, "status", status, "cost", elapsed.Round(time.Microsecond))
	}
}
