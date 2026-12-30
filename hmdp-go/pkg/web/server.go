package web

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"hmdp/pkg/config"
)

// SignalContext 收到 SIGINT / SIGTERM 时取消。
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// MgmtHandler 管理端口路由（只在容器网络内暴露，网关不转发）：
//
//	GET /actuator/health     健康检查
//	GET /actuator/prometheus Prometheus 抓取
//	/debug/pprof/*           性能剖析（net/http/pprof），PPROF_ENABLED=false 可关闭
//
// pprof 用法（容器内或端口转发到本机后）：
//
//	go tool pprof http://127.0.0.1:9092/debug/pprof/profile?seconds=30   # CPU
//	go tool pprof http://127.0.0.1:9092/debug/pprof/heap                  # 堆内存
//	go tool pprof http://127.0.0.1:9092/debug/pprof/block                 # 锁/chan 阻塞
func MgmtHandler() http.Handler {
	mgmt := http.NewServeMux()
	mgmt.Handle("GET /actuator/prometheus", promhttp.Handler())
	mgmt.HandleFunc("GET /actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	if config.Bool("PPROF_ENABLED", true) {
		mgmt.HandleFunc("/debug/pprof/", pprof.Index)
		mgmt.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mgmt.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mgmt.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mgmt.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mgmt
}

// Serve 启动业务端口与管理端口（/actuator/prometheus、/actuator/health、/debug/pprof/*，只在容器网络内暴露），
// ctx 取消后优雅停机：先停止接收新请求，等进行中的请求处理完（最多 15s）。
func Serve(ctx context.Context, addr, mgmtAddr string, handler http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	mgmtSrv := &http.Server{Addr: mgmtAddr, Handler: MgmtHandler(), ReadHeaderTimeout: 5 * time.Second}

	errCh := make(chan error, 2)
	go func() { errCh <- srv.ListenAndServe() }()
	go func() { errCh <- mgmtSrv.ListenAndServe() }()
	slog.Info("服务已启动", "addr", addr, "mgmt", mgmtAddr)

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	slog.Info("开始优雅停机")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = mgmtSrv.Shutdown(shutdownCtx)
	return srv.Shutdown(shutdownCtx)
}
