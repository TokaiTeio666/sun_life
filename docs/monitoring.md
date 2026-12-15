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

# 完整可观测：指标 + 链路 + 日志（Loki + Promtail，各服务打开访问日志）
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml \
               -f deploy/docker-compose.tracing.yml -f deploy/docker-compose.logging.yml up -d --build
```

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| Grafana | http://localhost:3000 | admin / `GRAFANA_ADMIN_PASSWORD`（默认 admin），首页即「sun_life 总览（容量基线）」 |
| Prometheus | http://localhost:9090 | Status → Targets 看抓取状态；Alerts 看告警 |
| Alertmanager | http://localhost:9093 | 当前告警、静默；路由见 `deploy/monitoring/alertmanager/alertmanager.yml` |
| im-webhook | http://localhost:9097/messages | 告警转 IM 的适配器；未配置 IM 时在这里看最近送出的通知 |
| Jaeger UI | http://localhost:16686 | 仅叠加 tracing 编排时存在 |
| Loki | Grafana → Explore → Loki | 仅叠加 logging 编排时存在；按 traceId 查：`{project=~".+"} \|= "<traceId>"` |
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
| 日志 | slog JSON（`hmdp-go/pkg/web/logging.go`）→ Promtail → Loki | 带 ctx 的日志自动带 `traceId` / `spanId`；`ACCESS_LOG=true` 时每个请求一行访问日志（logging 编排默认打开），关闭时只记慢请求（> `SLOW_REQUEST_LOG_MS`，默认 500）与 5xx；秒杀批量落库日志带该批消息的 `traceIds` |
| 业务 | 各服务 `promauto` 声明 | 见下表 |

**HTTP 分位数为什么用直方图**：P95 / P99 在 Prometheus 端用 `histogram_quantile` 跨实例聚合；客户端预计算的分位数无法跨副本合并。
WebSocket 升级请求（`/im/ws`）不经过 HTTP 指标链（`pkg/web.Router.Raw`）：长连接存活时间不是请求耗时，连接数用 `hmdp_im_ws_connections` 单独观察。

> Go 版没有 Redis / Kafka 客户端指标（Java 版的 `lettuce_*` 已不存在）。Redis 命令量看 redis_exporter 的 `redis_commands_processed_total`，
> 单个请求里的 Redis / SQL 调用看 Jaeger 链路。

### 业务指标

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `hmdp_seckill_requests_total{result}` | counter | 秒杀请求结果：success / sold_out / duplicate / not_started / ended / `sold_out_flag`（被售罄本地标记直接拒绝，未执行 Lua） |
| `hmdp_seckill_send_failure_total` | counter | 订单消息异步投递失败次数；不再回滚库存，条目留在 outbox 由 relay 重发 |
| `hmdp_seckill_outbox_size` / `hmdp_seckill_outbox_oldest_seconds` | gauge | outbox 中未确认投递的订单数 / 最老条目的年龄（每个副本独立计算同一个值） |
| `hmdp_seckill_outbox_resent_total{result}` | counter | relay 重发结果：ok / failed |
| `hmdp_seckill_outbox_voided_total{result}` | counter | 超过放弃时间的条目：`voided` 已作废并回补库存 / `already_created` 订单其实已创建（只是确认丢了） |
| `hmdp_seckill_orders_created_total{path}` | counter | 消费端实际落库订单数；`batch` 批量快速路径、`single` 逐条降级路径 |
| `hmdp_seckill_stock_update_orders` | histogram | 批量落库时每条库存 UPDATE 合并的订单数，`_sum / _count` = **批量聚合度**，`_count` = 热点行 UPDATE 次数 |
| `hmdp_seckill_orders_duplicate_total` | counter | 重复投递被幂等跳过的订单消息数 |
| `hmdp_seckill_batch_fallback_total` | counter | 批量落库失败降级为逐条的批次数 |
| `hmdp_seckill_db_stock_short_total` | counter | 消费时 DB 库存不足（Redis 与 DB 不一致） |
| `hmdp_seckill_db_unavailable_waits_total` | counter | 落库时数据库不可用（主从切换中）原地等待重试的次数 |
| `hmdp_seckill_dead_letter_total` | counter | 进入死信的消息数（应用侧计数；kafka-exporter 的 DLT offset 是独立来源） |
| `hmdp_order_timeout_closed_total` | counter | 超时关单数 |
| `hmdp_seckill_stock{voucher,source}` | gauge | 未结束（或结束不足 1 小时）的券的 DB / Redis 库存，每 15s 对账一次 |
| `hmdp_seckill_stock_gap{voucher}` | gauge | DB 库存 − Redis 库存 − outbox 中该券条目数。Kafka 无积压时应为 0；< 0 有超卖风险，> 0 少卖（见 [runbook](runbook/seckill-stock-gap.md)） |
| `hmdp_seckill_consumer_lag` | gauge | 秒杀消费组总积压（seckill 服务自己用 Kafka API 计算，不依赖 exporter） |
| `hmdp_seckill_reconcile_fixed_total{direction}` / `hmdp_seckill_reconcile_errors_total` | counter | 对账以 DB 为准修正 Redis 库存的次数（`SECKILL_RECONCILE_FIX=true` 时）/ 对账读取失败次数 |
| `hmdp_downstream_requests_total{target,result}` | counter | 服务间调用（blog → user-service）：ok / error / rejected（熔断拒绝）/ forced（强制降级未调用） |
| `hmdp_downstream_retries_total{target,result}` | counter | 重试：attempted / budget_exhausted（重试预算不足放弃） |
| `hmdp_downstream_fallback_total{target,source}` | counter | 降级返回的用户数：cache（最近一次成功）/ placeholder（占位） |
| `hmdp_circuit_state{target}` / `hmdp_degrade_forced{target}` | gauge | 熔断器状态 0 关闭 / 1 半开 / 2 打开；强制降级开关 |
| `hmdp_http_busy_total{reason}` | counter | 过载保护返回 503 的请求数：`db_gate` 并发闸拒绝、`db_conn_timeout` 等 DB 连接超时、`storage_unavailable` 存储切换中 |
| `hmdp_overload_rejected_total{reason}` | counter | 其中被回源并发闸拒绝的次数（`reason=db_gate`） |
| `hmdp_db_gate_active` / `hmdp_db_gate_permits` | gauge | 并发闸内正在回源 DB 的请求数 / 许可数（0 = 闸已关闭） |
| `hmdp_feed_fanout_total{bigv}` | counter | 笔记 Feed 分发次数：`bigv=false` 推送到粉丝收件箱，`bigv=true` 大 V 不推送 |
| `hmdp_feed_pushed_total` | counter | 推送写入收件箱的条数（被推送的粉丝数之和） |
| `hmdp_feed_failure_total{stage}` | counter | `publish` 发布消息投递 Kafka 失败 / `fanout` 分发重试耗尽被跳过；非 0 表示有粉丝少收到笔记 |
| `hmdp_like_flushed_total` / `hmdp_like_flush_failed_total` | counter | 点赞数异步回写 DB 的笔记数 / 失败次数 |
| `hmdp_im_ws_connections` | gauge | 本副本当前持有的 WebSocket 连接数（多副本求和 = 全站在线连接数） |
| `hmdp_im_messages_total{result}` | counter | 私信发送结果：`sent` 新消息 / `duplicate` 幂等重试 / `rejected` 参数校验失败 |
| `hmdp_im_publish_errors_total` | counter | 跨副本实时广播发布失败；消息已落库，只影响实时性 |
| `hmdp_im_realtime_frames_total{result}` | counter | 本副本收到广播后的处理结果：`delivered` / `no_local_connection` / `bad_payload` |
| `hmdp_im_group_messages_total{result}` | counter | 群消息发送结果：`sent / duplicate / rejected / not_member / rate_limited / error` |
| `hmdp_im_group_send_seconds` | histogram | 群消息发送耗时（含 DB 提交） |
| `hmdp_im_group_publish_errors_total` / `hmdp_im_group_publish_queue_depth` | counter / gauge | 群消息异步广播发布失败 / 队列积压 |
| `hmdp_im_group_frames_total{result}` | counter | 本副本收到群广播帧处理结果：`delivered / no_local_connection / queue_full / bad_payload` |
| `hmdp_im_group_reads_total{result}` | counter | 群已读上报结果：`advanced / noop / rejected / rate_limited / error` |
| `hmdp_im_group_readcount_queries_seconds` / `hmdp_im_group_unread_queries_seconds` | histogram | 群已读人数/名单、群未读/群列表查询耗时 |
| `hmdp_im_group_member_count_drift` | gauge | `member_count` 与 active 成员行数不一致的群数（60s 巡检） |
| `hmdp_im_ws_slow_disconnects_total` | counter | WebSocket 慢客户端发送队列满被断开次数 |
| `hmdp_im_rate_limit_fallbacks_total` | counter | Redis 限流不可用、降级本机令牌桶次数 |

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

规则在 `deploy/monitoring/prometheus/rules/hmdp-alerts.yml`（SLO 燃烧率告警在 `hmdp-slo.yml`），修改后热加载：`curl -X POST http://localhost:9090/-/reload`。

通知链路：Prometheus → **Alertmanager**（按 `severity` 路由、按 `alertname + voucher` 分组、根因抑制派生告警）→ **im-webhook** →
飞书 / 企业微信 / 钉钉机器人（`deploy/.env` 配置 `IM_TYPE`、`IM_WEBHOOK_URL`）。分级：**P0** 紧急群 @所有人、15 分钟重复；
**P1** 告警群、1 小时重复；**P2** 只在工作日 9:00–19:00 发送。所有 P0 / P1 告警带 `runbook_url`，处理手册见 [runbook/](runbook/README.md)。
验证告警能送达：`python deploy/drills/observability_drill.py --only alert`（制造库存差 → P0 告警 → 恢复通知）。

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
| **SeckillOversellRisk** | P0 | `hmdp_seckill_stock{voucher}` 两条线 | Redis 比 DB 多（丢了扣减）：以 DB 为准修正 Redis，见 [runbook](runbook/seckill-stock-gap.md) |
| SeckillStockGapNotConverging | P1 | 死信、DB 库存不足计数 | 无积压但 Redis 扣了没订单：先补偿死信，再以 DB 为准修正 |
| SeckillOutboxStuck | P1 | Kafka 状态、seckill 日志「重发失败」 | Kafka 不可写：恢复后 relay 自动补发；超过放弃时间的订单自动作废，见 [runbook](runbook/seckill-outbox-stuck.md) |
| SeckillOrdersVoided | P2 | `hmdp_seckill_outbox_voided_total` | 降级已生效（库存已回补、用户已知失败），记录事件 |
| BlogUserCircuitOpen | P1 | user-service 状态与延迟 | blog 已降级不受影响；恢复后熔断 30s 内自动关闭，见 [runbook](runbook/blog-user-degraded.md) |
| PostgresWalArchiveFailing / Stale | P1 | 主库日志 archive 相关、对象存储 | 归档失败 RPO 变大且会堆积 WAL，见 [runbook](runbook/backup.md) |
| SloReadAvailability* / SloSeckillDeterminism* | P1 / P2 | 燃烧率、对应的应用告警 | 见 [runbook/slo.md](runbook/slo.md) |
| SeckillConsumerLagGrowing | P1 | 批量聚合度、PG 锁等待 | 消费写库跟不上：确认聚合度正常；`实例数 × concurrency ≤ 分区数` 内加消费者 |
| SeckillDeadLetter | P1 | 应用日志「秒杀订单进入死信」 | 看失败原因，修复后从 DLT 重放 |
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
