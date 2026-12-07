package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"hmdp/pkg/common"
	"hmdp/pkg/localcache"
)

// userClient 调用 user-service 的内部接口批量查询用户（作者昵称头像、点赞用户、共同关注）。
// blog-service 不直接读 tb_user：用户表归 user-service 所有。
//
// 这是唯一的服务间同步调用，治理措施：
//   - 超时：每次尝试 300ms（内部批量查询正常 P99 个位数毫秒），不再用 2s 把上游线程拖住；
//   - 重试：只对这个幂等 GET 重试 1 次，且受重试预算约束（重试数 ≤ 请求数的 10%），下游整体故障时不放大流量；
//   - 熔断：连续 5 次失败、或 10s 窗口内 ≥ 20 次请求且失败率 > 50% 时打开，30s 后半开试探；
//   - 降级：失败 / 熔断打开 / 运维强制降级时，先用本地「最近一次成功」缓存（60s），未命中返回占位用户
//     （昵称「用户{id}」、默认头像），笔记列表照常返回，不把 user-service 的故障传染给 blog 接口；
//   - 降级开关：Redis 键 config:degrade:blog-user = 1 时强制走降级（见 docs/runbook/blog-user-degraded.md）。
type userClient struct {
	base    string
	http    *http.Client
	timeout time.Duration
	cb      *gobreaker.CircuitBreaker[map[int64]common.UserDTO]
	budget  *retryBudget
	lastOK  *localcache.Cache[int64, common.UserDTO]
	forced  atomic.Bool
}

const userTarget = "user-service"

var (
	downstreamRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_downstream_requests_total",
		Help: "服务间调用结果（result=ok / error 下游失败 / rejected 熔断拒绝 / forced 强制降级未调用）",
	}, []string{"target", "result"})
	downstreamRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_downstream_retries_total", Help: "服务间调用重试（result=attempted 已重试 / budget_exhausted 预算不足放弃）",
	}, []string{"target", "result"})
	downstreamFallback = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_downstream_fallback_total", Help: "降级返回的用户数（source=cache 本地缓存 / placeholder 占位）",
	}, []string{"target", "source"})
	circuitState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hmdp_circuit_state", Help: "熔断器状态（0 关闭 / 1 半开 / 2 打开）",
	}, []string{"target"})
	degradeForced = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hmdp_degrade_forced", Help: "运维强制降级开关（1 = 打开）",
	}, []string{"target"})
)

func init() {
	for _, r := range []string{"ok", "error", "rejected", "forced"} {
		downstreamRequests.WithLabelValues(userTarget, r)
	}
	downstreamRetries.WithLabelValues(userTarget, "attempted")
	downstreamRetries.WithLabelValues(userTarget, "budget_exhausted")
	downstreamFallback.WithLabelValues(userTarget, "cache")
	downstreamFallback.WithLabelValues(userTarget, "placeholder")
	circuitState.WithLabelValues(userTarget).Set(0)
	degradeForced.WithLabelValues(userTarget).Set(0)
}

type userClientConfig struct {
	Timeout       time.Duration // 每次尝试的超时
	BreakerOpen   time.Duration // 熔断打开后多久半开
	FallbackTTL   time.Duration // 降级用的「最近一次成功」缓存时长
	FallbackSize  int
	RetryRatio    float64 // 重试预算：每个请求存入的额度（0.1 = 重试数不超过请求数的 10%）
	RetryMaxBurst float64
}

func newUserClient(base string, cfg userClientConfig) *userClient {
	c := &userClient{
		base:    strings.TrimRight(base, "/"),
		timeout: cfg.Timeout,
		http: &http.Client{
			// otelhttp：发出 client span 并在请求头写入 traceparent，user-service 的 span 接在同一条链路上
			Transport: otelhttp.NewTransport(&http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
			}),
		},
		budget: newRetryBudget(cfg.RetryRatio, cfg.RetryMaxBurst),
		lastOK: localcache.New[int64, common.UserDTO]("userFallback", cfg.FallbackSize, cfg.FallbackTTL, nil, nil),
	}
	c.cb = gobreaker.NewCircuitBreaker[map[int64]common.UserDTO](gobreaker.Settings{
		Name:        userTarget,
		MaxRequests: 3,                // 半开时放行 3 个试探请求，全部成功才关闭
		Interval:    10 * time.Second, // 关闭状态下每 10s 清零计数
		Timeout:     cfg.BreakerOpen,
		ReadyToTrip: func(n gobreaker.Counts) bool {
			return n.ConsecutiveFailures >= 5 || (n.Requests >= 20 && float64(n.TotalFailures)/float64(n.Requests) > 0.5)
		},
		// 调用方自己取消（客户端断开、上游超时）不算下游失败
		IsSuccessful: func(err error) bool { return err == nil || errors.Is(err, context.Canceled) },
		OnStateChange: func(name string, from, to gobreaker.State) {
			circuitState.WithLabelValues(name).Set(float64(to))
			slog.Warn("熔断器状态变化", "target", name, "from", from.String(), "to", to.String())
		},
	})
	return c
}

// Users 返回 id → 用户；不存在的 id 不在结果里。下游不可用时返回降级数据而不是错误（调用方自己取消时除外）。
func (c *userClient) Users(ctx context.Context, ids []int64) (map[int64]common.UserDTO, error) {
	uniq := dedupe(ids)
	if len(uniq) == 0 {
		return map[int64]common.UserDTO{}, nil
	}
	if c.forced.Load() {
		downstreamRequests.WithLabelValues(userTarget, "forced").Inc()
		return c.fallback(uniq), nil
	}
	out, err := c.cb.Execute(func() (map[int64]common.UserDTO, error) { return c.fetchWithRetry(ctx, uniq) })
	switch {
	case err == nil:
		downstreamRequests.WithLabelValues(userTarget, "ok").Inc()
		for _, u := range out {
			c.lastOK.Put(u.ID, u)
		}
		return out, nil
	case ctx.Err() != nil:
		return nil, err
	case errors.Is(err, gobreaker.ErrOpenState), errors.Is(err, gobreaker.ErrTooManyRequests):
		downstreamRequests.WithLabelValues(userTarget, "rejected").Inc()
	default:
		downstreamRequests.WithLabelValues(userTarget, "error").Inc()
		slog.WarnContext(ctx, "调用 user-service 失败，返回降级数据", "ids", len(uniq), "err", err)
	}
	return c.fallback(uniq), nil
}

// fallback 本地缓存里有的用最近一次成功的数据，没有的返回占位用户。
func (c *userClient) fallback(ids []int64) map[int64]common.UserDTO {
	out := make(map[int64]common.UserDTO, len(ids))
	cached := 0
	for _, id := range ids {
		if u, ok := c.lastOK.Get(id); ok {
			out[id] = u
			cached++
			continue
		}
		out[id] = placeholderUser(id)
	}
	downstreamFallback.WithLabelValues(userTarget, "cache").Add(float64(cached))
	downstreamFallback.WithLabelValues(userTarget, "placeholder").Add(float64(len(ids) - cached))
	return out
}

func placeholderUser(id int64) common.UserDTO {
	return common.UserDTO{ID: id, NickName: "用户" + strconv.FormatInt(id, 10), Icon: ""}
}

// fetchWithRetry 首次失败且预算允许时重试 1 次。
func (c *userClient) fetchWithRetry(ctx context.Context, ids []int64) (map[int64]common.UserDTO, error) {
	c.budget.deposit()
	out, err := c.fetch(ctx, ids)
	if err == nil || ctx.Err() != nil {
		return out, err
	}
	if !c.budget.withdraw() {
		downstreamRetries.WithLabelValues(userTarget, "budget_exhausted").Inc()
		return nil, err
	}
	downstreamRetries.WithLabelValues(userTarget, "attempted").Inc()
	return c.fetch(ctx, ids)
}

func (c *userClient) fetch(ctx context.Context, ids []int64) (map[int64]common.UserDTO, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.base+"/internal/users?ids="+url.QueryEscape(strings.Join(parts, ",")), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("调用 user-service 失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("调用 user-service 失败: HTTP %d", resp.StatusCode)
	}
	var res struct {
		Success  bool             `json:"success"`
		ErrorMsg string           `json:"errorMsg"`
		Data     []common.UserDTO `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("解析 user-service 响应失败: %w", err)
	}
	if !res.Success {
		return nil, fmt.Errorf("user-service 返回错误: %s", res.ErrorMsg)
	}
	out := make(map[int64]common.UserDTO, len(res.Data))
	for _, u := range res.Data {
		out[u.ID] = u
	}
	return out, nil
}

// OrderedUsers 按 ids 的顺序返回存在的用户。
func (c *userClient) OrderedUsers(ctx context.Context, ids []int64) ([]common.UserDTO, error) {
	m, err := c.Users(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]common.UserDTO, 0, len(ids))
	for _, id := range ids {
		if u, ok := m[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func dedupe(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

// ---------------------------------------------------------------- 降级开关

// degradeKey 运维强制降级开关；改动后向本地缓存失效频道发 "degrade|blog-user" 立即生效，否则 10s 内轮询生效。
const (
	degradeKey     = "config:degrade:blog-user"
	degradeName    = "degrade"
	degradeChannel = "blog-user"
)

// watchDegrade 启动时读取开关，之后订阅广播 + 每 10s 轮询（广播丢失时兜底）。
func (c *userClient) watchDegrade(ctx context.Context, rdb *redis.Client, bc *localcache.Broadcaster) {
	reload := func() {
		v, err := rdb.Get(ctx, degradeKey).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return // Redis 不可用时保持原状态
		}
		on := v == "1"
		if c.forced.Swap(on) != on {
			slog.Warn("强制降级开关变化", "target", userTarget, "forced", on)
		}
		if on {
			degradeForced.WithLabelValues(userTarget).Set(1)
		} else {
			degradeForced.WithLabelValues(userTarget).Set(0)
		}
	}
	bc.Register(degradeName, func(key string) {
		if key == degradeChannel {
			reload()
		}
	})
	reload()
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			reload()
		}
	}
}

// ---------------------------------------------------------------- 重试预算

// retryBudget 令牌桶式重试预算：每个请求存入 ratio 个令牌，每次重试消耗 1 个，最多攒 maxBurst 个。
// 下游整体故障时所有请求都失败，重试数被限制在请求数的 ratio 倍以内，不会把流量翻倍压垮正在恢复的下游。
type retryBudget struct {
	mu       sync.Mutex
	tokens   float64
	ratio    float64
	maxBurst float64
}

func newRetryBudget(ratio, maxBurst float64) *retryBudget {
	return &retryBudget{ratio: ratio, maxBurst: maxBurst, tokens: maxBurst}
}

func (b *retryBudget) deposit() {
	b.mu.Lock()
	b.tokens = min(b.tokens+b.ratio, b.maxBurst)
	b.mu.Unlock()
}

func (b *retryBudget) withdraw() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens < 1-1e-9 { // 0.1 累加 10 次是 0.999…，留一点浮点误差
		return false
	}
	b.tokens--
	return true
}
