package web

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// SetupLogging 统一 JSON 日志；LOG_LEVEL=debug 打开调试日志。
func SetupLogging(app string) {
	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("app", app))
}

// SignalContext 收到 SIGINT / SIGTERM 时取消。
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// Serve 启动业务端口与管理端口（/actuator/prometheus、/actuator/health，只在容器网络内暴露），
// ctx 取消后优雅停机：先停止接收新请求，等进行中的请求处理完（最多 15s）。
func Serve(ctx context.Context, addr, mgmtAddr string, handler http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	mgmt := http.NewServeMux()
	mgmt.Handle("GET /actuator/prometheus", promhttp.Handler())
	mgmt.HandleFunc("GET /actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	mgmtSrv := &http.Server{Addr: mgmtAddr, Handler: mgmt, ReadHeaderTimeout: 5 * time.Second}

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
