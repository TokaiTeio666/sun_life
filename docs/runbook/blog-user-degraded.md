# blog → user-service 降级

实现：`hmdp-go/services/blog/userclient.go`。blog 查询作者昵称头像、点赞用户、共同关注时调用 user-service：

- 每次尝试超时 300ms（`USER_CLIENT_TIMEOUT_MS`），失败重试 1 次且重试数不超过请求数的 10%；
- 连续 5 次失败，或 10s 内 ≥ 20 次请求且失败率 > 50% → 熔断打开，30s 后半开放行 3 个试探请求，全部成功则关闭；
- 失败 / 熔断打开 / 强制降级时：先用本地缓存的最近一次成功数据（60s），没有的返回占位用户（昵称「用户{id}」、默认头像）。
  blog 接口照常返回 200，不把 user-service 的故障扩散出去。

指标：`hmdp_circuit_state{target="user-service"}`（0 关闭 / 1 半开 / 2 打开）、`hmdp_downstream_requests_total{result}`、
`hmdp_downstream_fallback_total{source}`、`hmdp_degrade_forced`。

## BlogUserCircuitOpen（P1）

**含义**：熔断已打开，作者信息是降级数据。用户可见影响：部分昵称显示为「用户123」、头像为默认。

1. user-service 是否存活：`docker compose ps user-service`、AppInstanceDown（同时触发时本告警被抑制）。
2. user-service 变慢：看它的 P99（`/internal/users`）与 Redis / PG 延迟。超过 300ms 也会被判失败。
3. 恢复后熔断在 30 秒内自动半开、关闭，无需操作；`hmdp_downstream_requests_total{result="ok"}` 恢复增长即可确认。

## 手动强制降级（BlogUserDegradeForced）

user-service 处于不稳定状态（反复抖动、正在扩容迁移）时，可以手动让 blog 不再调用它：

```bash
C="docker compose -f deploy/docker-compose.yml exec redis redis-cli"
$C SET config:degrade:blog-user 1
$C PUBLISH hmdp:local-cache:evict "degrade|blog-user"   # 立即生效；不发广播则 10 秒内轮询生效
# 恢复
$C DEL config:degrade:blog-user
$C PUBLISH hmdp:local-cache:evict "degrade|blog-user"
```

开关打开超过 5 分钟会触发 P2 告警 BlogUserDegradeForced，提醒处理完后关闭。
