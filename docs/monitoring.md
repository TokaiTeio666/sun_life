# 监控体系（阶段 3-1）

> 对应 [../plan/phase3-architecture-plan.md](../plan/phase3-architecture-plan.md) 的 3-1.1。
> 目的：给阶段 3 的每一项改造提供依据——**先看到瓶颈，再动架构**。

## 1. 启动

```bash
# 业务 + 监控（Prometheus / Grafana / redis_exporter / postgres-exporter / kafka-exporter）
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml up -d --build

# 再加容器级 CPU / 内存（cAdvisor，需要 Linux 或 Docker Desktop 的 WSL2 后端）
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml --profile resources up -d

# 排查慢接口时再叠加链路追踪（OpenTelemetry → Jaeger；做拐点压测时不要开，或把 OTEL_SAMPLE_RATIO 调小）
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml \
               -f deploy/docker-compose.tracing.yml up -d --build
```

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| Grafana | http://localhost:3000 | admin / `GRAFANA_ADMIN_PASSWORD`（默认 admin），首页即「sun_life 总览（容量基线）」 |
| Prometheus | http://localhost:9090 | Status → Targets 看抓取状态；Alerts 看告警 |
| Jaeger UI | http://localhost:16686 | 仅叠加 tracing 编排时存在 |
| 应用指标 | `{user,shop,blog,seckill}-service:909{1,2,3,4}/actuator/prometheus` | **只在容器网络内可达** |

端口都可在 `deploy/.env` 中用 `GRAFANA_PORT`、`PROMETHEUS_PORT`、`JAEGER_UI_PORT` 覆盖。

### 安全：/actuator 不对外

- 每个服务的管理端口（`MGMT_ADDR`，9091–9094）与业务端口（`HTTP_ADDR`，8091–8094）分离，网关 nginx 只代理业务端口；
- nginx 额外对 `/actuator`、`/api/actuator` 直接返回 404，防止有人把管理端口改回 8081 后意外暴露；
- 扩缩容（如 `--scale seckill-service=N`）后 Prometheus 通过 Docker DNS 在 15s 内自动发现新副本，无需改配置。

## 2. 指标来源

| 层 | 来源 | 关键指标 |
| --- | --- | --- |
| 应用 | prometheus/client_golang（`hmdp-go/pkg/web`） | `http_server_requests_seconds_*`（按接口的 QPS / 错误 / 直方图，标签 `application,method,uri,status`）、`go_*`（goroutine、GC、堆）、`process_*`（CPU、RSS）、`hmdp_db_gate_*`（回源 DB 并发闸） |
| Redis | redis_exporter | ops/s、主线程 CPU、内存、命中率、慢查询、连接数、`seckill:order:*` 集合大小 |
| PostgreSQL | postgres-exporter（:9187，开启 `stat_statements` 采集器 + `deploy/monitoring/postgres-exporter/queries.yaml` 自定义查询）+ 慢语句日志 | TPS（`pg_stat_database_xact_*`）、元组读写、连接数（`pg_stat_database_numbackends` / `pg_conn_limit_max_connections`）、活跃会话（`pg_activity_active_backends`）、锁等待会话（`pg_lock_waiting_sessions`）、死锁、最长活跃语句（`pg_activity_max_active_seconds`）、Top SQL（`pg_stat_statements_*`） |
| Kafka | kafka-exporter | 每个分区的 offset（流入速率）、消费组 lag、DLT 消息数 |
| 链路 | OpenTelemetry（`hmdp-go/pkg/telemetry`）→ Jaeger | 单个请求在各服务、每条 SQL、每个 Redis 命令上的耗时；Kafka 生产 → 消费串在同一条链路（见 [high-availability.md](high-availability.md)） |
| 业务 | 各服务 `promauto` 声明 | 见下表 |

**HTTP 分位数为什么用直方图**：P95 / P99 在 Prometheus 端用 `histogram_quantile` 跨实例聚合；客户端预计算的分位数无法跨副本合并。

> Go 版没有 Redis / Kafka 客户端指标（Java 版的 `lettuce_*` 已不存在）。Redis 命令量看 redis_exporter 的 `redis_commands_processed_total`，
> 单个请求里的 Redis / SQL 调用看 Jaeger 链路。

### 业务指标

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `hmdp_seckill_requests_total{result}` | counter | 秒杀请求结果：success / sold_out / duplicate / not_started / ended / `sold_out_flag`（被售罄本地标记直接拒绝，未执行 Lua） |
| `hmdp_seckill_send_failure_total{rollback}` | counter | 订单消息投递 Kafka 失败；`rollback=failed` 表示 Redis 库存回滚也失败，必须人工对账 |
| `hmdp_seckill_orders_created_total{path}` | counter | 消费端实际落库订单数；`batch` 批量快速路径、`single` 逐条降级路径 |
| `hmdp_seckill_stock_update_orders` | histogram | 批量落库时每条库存 UPDATE 合并的订单数，`_sum / _count` = **批量聚合度**，`_count` = 热点行 UPDATE 次数 |
| `hmdp_seckill_orders_duplicate_total` | counter | 重复投递被幂等跳过的订单消息数 |
| `hmdp_seckill_batch_fallback_total` | counter | 批量落库失败降级为逐条的批次数 |
| `hmdp_seckill_db_stock_short_total` | counter | 消费时 DB 库存不足（Redis 与 DB 不一致） |
| `hmdp_seckill_db_unavailable_waits_total` | counter | 落库时数据库不可用（主从切换中）原地等待重试的次数 |
| `hmdp_seckill_dead_letter_total` | counter | 进入死信的消息数（应用侧计数；kafka-exporter 的 DLT offset 是独立来源） |
| `hmdp_order_timeout_closed_total` | counter | 超时关单数 |
| `hmdp_seckill_stock{voucher,source}` / `hmdp_seckill_stock_gap{voucher}` | gauge | **尚未实现**（Java 版有，Go 版待 [S1-2 库存对账](../plan/production-readiness-plan.md#s1-2-库存对账)）。gap = DB 库存 − Redis 库存，正常 ≥ 0 且等于在途订单数 |
| `hmdp_http_busy_total{reason}` | counter | 过载保护返回 503 的请求数：`db_gate` 并发闸拒绝、`db_conn_timeout` 等 DB 连接超时、`storage_unavailable` 存储切换中 |
| `hmdp_overload_rejected_total{reason}` | counter | 其中被回源并发闸拒绝的次数（`reason=db_gate`） |
| `hmdp_db_gate_active` / `hmdp_db_gate_permits` | gauge | 并发闸内正在回源 DB 的请求数 / 许可数（0 = 闸已关闭） |
| `hmdp_feed_fanout_total{bigv}` | counter | 笔记 Feed 分发次数：`bigv=false` 推送到粉丝收件箱，`bigv=true` 大 V 不推送 |
| `hmdp_feed_pushed_total` | counter | 推送写入收件箱的条数（被推送的粉丝数之和） |
| `hmdp_feed_failure_total{stage}` | counter | `publish` 发布消息投递 Kafka 失败 / `fanout` 分发重试耗尽被跳过；非 0 表示有粉丝少收到笔记 |
| `hmdp_like_flushed_total` / `hmdp_like_flush_failed_total` | counter | 点赞数异步回写 DB 的笔记数 / 失败次数 |

> 标签只用有限枚举值，不放 userId / orderId。
> 带 label 的指标在 `init()` 里对已知取值预热（`WithLabelValues`），否则没发生过的结果不会导出，告警查不到 0 值。
> **规则 / 面板与代码一致性**：`python hmdp-go/scripts/check_rules.py`（CI 的 e2e job 会跑）——规则或面板引用了任何服务都没导出的指标就失败。

## 3. 看板

`deploy/monitoring/grafana/dashboards/hmdp-overview.json`，由 Grafana 启动时自动加载，分 8 组：

1. **概览**：总 QPS、5xx 错误率、全局 P99、在线副本数、秒杀 lag、库存差值；
2. **应用 RED**：按接口的 QPS、4xx/5xx、P95、P99；
3. **容量**：各副本 QPS、扩展效率（顶部变量 `single_qps` 填单副本拐点 QPS）、在途请求 vs DB 并发闸占用（Little 定律）；
4. **Go 运行时与过载保护**：goroutine、DB 并发闸、503 过载拒绝、内存（堆 / RSS）、GC 停顿、CPU、Feed 分发、点赞回写；
5. **Redis**、6. **PostgreSQL**、7. **Kafka**、8. **秒杀业务**。

「Redis 命令数/s（`redis_commands_processed_total` 速率）÷ 接口 QPS」和「PG 语句数/s（`pg_stat_statements_calls_total` 速率）÷ 接口 QPS」就是容量模型（`perf/baseline/capacity_model.py`）的输入。

在 UI 里改过看板后，用 Dashboard → Share → Export 导出 JSON 覆盖回仓库文件。

## 4. 告警与处理

规则在 `deploy/monitoring/prometheus/rules/hmdp-alerts.yml`，修改后热加载：`curl -X POST http://localhost:9090/-/reload`。
本地未部署 Alertmanager，告警只在 Prometheus Alerts 页可见；上线时接 Alertmanager，按 `severity` 路由：**P0 电话 / P1 IM / P2 工单**。

阈值是第一版经验值，跑完容量基线后按实测拐点和 SLO 调整。

| 告警 | 级别 | 先看什么 | 处理 |
| --- | --- | --- | --- |
| AppInstanceDown | P0 | `docker compose ps`、该实例日志 | nginx 已自动摘除；确认剩余副本 QPS 未超安全容量，不够就先扩副本 |
| HighErrorRate | P1 | RED 面板定位接口 → 日志里的 `traceId` → Jaeger | 下游故障按对应存储告警处理；发布引起的直接回滚 |
| HighP99Latency | P1 | 同时段 DB 并发闸占用、Redis CPU、PG 锁等待 | 找到先饱和的组件；临时手段：扩副本、网关限流 |
| DbGateSaturated | P1 | DB 并发闸面板、PG 慢语句 / 锁等待、Redis 命中率 | 回源 DB 的请求在排队：DB 慢就先查 SQL；缓存命中率掉了先查缓存；都正常才调 `DB_GATE_PERMITS`（需满足 `副本数 × DB_POOL_MAX < max_connections`） |
| OverloadShedding | P1 | `reason` 标签、PG 慢语句、缓存命中率 | `db_gate`：回源并发超过许可数，先查 DB 为什么慢 / 缓存为什么没命中；`db_conn_timeout`：没走并发闸的接口在等连接；`storage_unavailable`：存储切换超过 1 分钟仍未恢复，按 RedisDown / PostgresDown 处理。确认是容量不足再扩副本或调 `DB_GATE_PERMITS` |
| GoroutinesHigh | P2 | goroutine 面板走势 | 持续上涨疑似泄漏（下游调用无超时、channel 无人接收）：`MGMT_ADDR` 上暂无 pprof，先看日志与链路里卡住的下游 |
| AppMemoryHigh | P2 | 内存面板（堆 vs RSS）、GC 面板 | 堆持续上涨疑似泄漏；堆平稳而 RSS 高多为本地缓存容量（`LOGIN_LOCAL_CACHE_MAX_SIZE` 等）偏大 |
| **SeckillOversellRisk**（S1-2 前不触发） | P0 | 库存面板、`tb_voucher_order` 计数 | DB 比 Redis 扣得多：暂停该券（改 `end_time`），对账后修正 Redis 库存 |
| SeckillStockGapNotConverging（S1-2 前不触发） | P1 | 发送失败计数、应用日志「回滚」 | lag 已清零但 DB 仍多：有订单在 Lua 扣减后丢失，按 `seckill:order:{id}` 与订单表比对补单或回补库存 |
| SeckillConsumerLagGrowing | P1 | 批量聚合度、PG 锁等待 | 消费写库跟不上：确认聚合度正常；`实例数 × concurrency ≤ 分区数` 内加消费者 |
| SeckillDeadLetter | P1 | 应用日志「秒杀订单进入死信」 | 看失败原因，修复后从 DLT 重放 |
| SeckillSendRollbackFailed | P0 | 应用日志「库存回滚失败」 | 按日志里的 voucherId / userId 人工对账 |
| SeckillDbStockShort | P1 | 库存面板 | Redis 库存比 DB 多（如手工改过 DB），以 DB 为准重设 Redis |
| RedisDown / PostgresDown | P0 | 容器状态、宿主机资源 | 单节点部署：恢复服务。HA 部署（`docker-compose.ha.yml`）：已自动切换，确认新主正常、旧节点已重新加入，见 [high-availability.md](high-availability.md) |
| RedisCpuHigh | P1 | 命令耗时 Top、慢查询 | 单线程上限：先减命令数（登录态本地缓存、售罄标记），再考虑 Cluster |
| RedisMemoryHigh / RedisBigKey | P2 | `redis_key_size` | 清理过期活动的 `seckill:order:*`；大 key 分桶 |
| PostgresConnectionsHigh | P1 | 副本数 × `DB_POOL_MAX` | PG 每个连接一个进程，优先调小池；确需更多连接再调 `PG_MAX_CONNECTIONS` 或加 PgBouncer（transaction 模式），再扩副本 |
| PostgresLockWaits / PostgresDeadlocks | P2 | 锁等待与死锁面板、Top SQL 面板、慢语句日志 | `EXPLAIN` 补索引；热点行看批量聚合度；死锁看日志里的两条语句加锁顺序 |
| PostgresExporterDown | P2 | exporter 日志 | PG 相关告警此时失效，尽快恢复 |
| KafkaExporterDown | P2 | exporter 日志 | lag / DLT 告警此时失效，尽快恢复 |

PG 没有「慢查询次数」计数器，所以没有慢查询告警：超过 200ms 的语句（`log_min_duration_statement=200`）写在容器日志里，
`docker logs -f hmdp-postgres`；按耗时排序的语句见 Top SQL 面板，或 `SELECT query, calls, mean_exec_time FROM pg_stat_statements ORDER BY mean_exec_time DESC LIMIT 10;`。
