# 应用可用性与延迟

## AppInstanceDown

**含义**：Prometheus 连续 1 分钟抓不到某个服务副本的管理端口（909x）。nginx 会把它从上游摘掉，但剩余副本要扛全部流量。

1. `docker compose -f deploy/docker-compose.yml ps` 看容器状态：`Restarting` / `Exited`？
2. `docker compose logs --since 10m <服务>`：启动失败常见原因是存储连不上（看 `启动失败` 日志）、迁移未完成（`migrate` 退出码非 0）。
3. 是 OOM（`docker inspect <容器> -f '{{.State.OOMKilled}}'`）→ 先扩副本止血，再查内存（AppMemoryHigh 历史曲线）。
4. 剩余副本是否扛得住：看 `hmdp:http_requests_per_instance:rate1m` 与容量基线的单实例拐点（`docs/capacity-baseline-report.md`），不够就 `--scale <服务>=N` 后 `restart frontend`。

## HighErrorRate

**含义**：全部接口 5xx 比例 5 分钟 > 0.5%。

1. Grafana 总览面板按 `uri` 拆分错误：集中在某个接口还是全部？
2. 全部接口 → 多半是存储：看 RedisDown / PostgresDown / OverloadShedding 是否同时触发（存储告警会抑制本告警）。
3. 单个接口 → Loki：`{service="<服务>"} | level="ERROR"`，按 `traceId` 跳 Jaeger 看失败的 span。
4. 刚发布过 → 优先回滚。

## HighP99Latency

**含义**：`/shop/{id}`、秒杀下单、登录的 P99 > 100ms 持续 5 分钟。

1. Jaeger 按服务与接口找慢链路，看时间花在哪个 span（SQL / Redis / 下游调用）。
2. 慢在 SQL → PostgreSQL 慢查询日志（> 200ms 会记录）、`pg_lock_waiting_sessions`（秒杀热点行锁？）。
3. 慢在 Redis → RedisCpuHigh、大 key（RedisBigKey）。
4. 无明显慢 span 但整体慢 → CPU 饱和（`process_cpu_seconds_total`），扩副本。

## DbGateSaturated / OverloadShedding

**含义**：回源 DB 的并发闸接近打满 / 已经在按过载返回 503（`reason` 标签说明原因）。

| reason | 常见原因 | 处理 |
| --- | --- | --- |
| `db_gate` | 缓存大面积失效、DB 变慢 | 看缓存命中率面板；DB 慢查询；必要时临时调大 `DB_GATE_PERMITS`（会把压力传给 DB） |
| `db_conn_timeout` | 连接池等待超时 | `PostgresConnectionsHigh`？副本数 × `DB_POOL_MAX` 接近 `max_connections` |
| `storage_unavailable` | 主从 / 哨兵切换中 | 切换窗口（PG 约 12s、Redis 约 6.5s）内属预期；持续超过 1 分钟看 storage.md |
