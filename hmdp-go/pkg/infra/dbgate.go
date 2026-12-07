package infra

import (
	"errors"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// ErrBusy 过载保护拒绝：HTTP 层统一转成 503 + Retry-After。
var ErrBusy = errors.New("系统繁忙，请稍后再试")

var (
	overloadRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_overload_rejected_total",
		Help: "过载保护拒绝的请求数",
	}, []string{"reason"})
	gateActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_db_gate_active",
		Help: "并发闸内正在回源 DB 的请求数",
	})
	gatePermits = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_db_gate_permits",
		Help: "并发闸许可数；0 表示关闭",
	})
)

// 预热带 label 的指标：未发生过拒绝时也导出 0 值，告警规则与看板能查到时间序列。
func init() { overloadRejected.WithLabelValues("db_gate") }

// DbGate 回源 DB 的并发闸（与 Java 版 DbGate 相同）：限制「正在查库」的请求总数，
// 拿不到许可立即返回 ErrBusy，而不是在连接池上排队等到超时。
// 只用于请求路径上的回源查询；Kafka 消费者与定时任务不经过这里。
type DbGate struct {
	sem chan struct{}
}

// NewDbGate permits < 0 时取 poolSize × 2；0 关闭。
func NewDbGate(permits, poolSize int) *DbGate {
	if permits < 0 {
		permits = poolSize * 2
	}
	gatePermits.Set(float64(permits))
	if permits == 0 {
		slog.Warn("回源 DB 并发闸已关闭（DB_GATE_PERMITS=0）")
		return &DbGate{}
	}
	slog.Info("回源 DB 并发闸", "permits", permits, "pool", poolSize)
	return &DbGate{sem: make(chan struct{}, permits)}
}

// Do 在并发闸内执行一次回源查询。
func Do[T any](g *DbGate, fn func() (T, error)) (T, error) {
	if g == nil || g.sem == nil {
		return fn()
	}
	select {
	case g.sem <- struct{}{}:
	default:
		var zero T
		overloadRejected.WithLabelValues("db_gate").Inc()
		return zero, ErrBusy
	}
	gateActive.Inc()
	defer func() {
		<-g.sem
		gateActive.Dec()
	}()
	return fn()
}
