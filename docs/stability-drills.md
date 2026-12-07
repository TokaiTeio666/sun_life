# 稳定性与故障演练（2026-11-24）

> 本机受控环境（WSL2 16 vCPU / 20 GB，Docker Desktop），压测端与服务同机；
> 目的是验证**降级与恢复行为**，不是容量结论。容量数字见
> [capacity-baseline-report.md](capacity-baseline-report.md)。
>
> 被测版本：master + 本机基线改动（含 Redis 连接池修复，见容量基线报告第 9 节）。

## 环境与工具

| 项 | 值 |
| --- | --- |
| 负载 | `perf/mixed-bench.jmx`（店铺 70 / 笔记 15 / Feed 10 / 秒杀 5）、`perf/seckill-bench.jmx`、`perf/shop-detail-bench.jmx` |
| 副本 | 长稳 + 杀副本用 2 个 app 副本；Redis / Kafka / 过载演练用 1 个 |
| 监控 | Prometheus + Grafana + cAdvisor；采样脚本 `perf/baseline/sample_metrics.py` |
| 原始数据 | `perf/baseline/results/drill-*.jtl` 与 `drill-*-report/`（不入库）、`drill-metrics.csv`（入库） |

## 1. 5 分钟长稳 + 杀副本

- **负载**：2 副本，`mixed-bench` 60 线程，300 秒；
- **注入**：运行开始时杀掉 `sun_life-app-2`（约 60 秒后拉起）；
- **结果**：

| 指标 | 值 |
| --- | --- |
| 请求数 / 平均 QPS | 4,157,745 / 13,870 |
| 错误 | **0** |
| P99 | 10–15 ms；杀副本窗口内单个 10s 桶升到 25 ms，随后恢复 |
| 吞吐 | 副本缺失期间约 9–12k QPS，恢复后稳定在约 14.2k QPS |

nginx 的 `max_fails=3 fail_timeout=10s` 把流量切到存活副本；token 在 Redis，会话不受影响。
**结论**：2 副本下丢失一个副本不会产生失败请求，只有短暂的 P99 抬升。

## 2. Redis 重启（负载中）

- **负载**：1 副本，`mixed-bench` 40 线程，120 秒；
- **注入**：第 ~35 秒 `docker restart hmdp-redis`；
- **结果**：

| 指标 | 值 |
| --- | --- |
| 请求数 / QPS | 1,554,220 / 12,972 |
| 错误 | **0** |
| P99 / 最大 RT | 8 ms / 1,408 ms（仅一条请求横跨重启） |

- Redis 约 1 秒恢复；Lettuce 自动重连，本地一级缓存继续挡住店铺详情；
- **数据**：`save 3600 1 300 100 60 10000`、AOF 关闭；`docker restart` 走优雅关闭，触发一次 RDB 保存。
  重启后 `seckill:stock:21` 仍在，`DBSIZE` 约 9.97 万；
- 对账：351 单 / 351 用户，DB 与 Redis 库存都是 **99,649**，Kafka lag 0。

> 风险：AOF 关闭时，**进程崩溃 / 断电**而不是优雅重启会丢最后一次 RDB 之后的数据；
> 秒杀库存是 Redis 里的关键状态，生产应开启 AOF（`appendonly yes`）或接受重启后的库存对账。

## 3. Kafka 停机 20 秒（秒杀负载）

- **负载**：1 副本，`seckill-bench` 80 线程，120 秒；
- **注入**：第 ~33 秒 `docker stop hmdp-kafka`，23 秒后 `docker start`；
- **结果**：

| 指标 | 值 |
| --- | --- |
| 请求数 / QPS | 2,046,608 / 17,091 |
| 错误 | **0** |
| P99 / 最大 RT | 10 ms / 62 ms |
| `hmdp_seckill_send_failures_total` | **0** |
| 消费 lag（恢复后） | 0 |

- 请求线程只做 Lua + 异步发送，不等待 Kafka；Broker 不可用时消息进入生产者缓冲区，恢复后补发；
- 应用日志只有 producer / consumer 的 `Node 1 disconnected` / `could not be established` 警告，无 ERROR；
- 对账：2,000 单 / 2,000 用户，DB 与 Redis 库存都是 **98,000**，lag 0。

> 边界：停机时间小于 `delivery.timeout.ms`（默认 120 秒），所以没有触发发送失败与库存回滚。
> 超过该时间的失败由 `sendSeckillOrder` 的回调回滚 Redis 库存；消息发送成功但进程在落库前崩溃仍会丢单，
> 这是已知的 Outbox 缺口（批次 C）。

## 4. 过载保护（关缓存 + 小连接池，600 并发）

- **配置**：1 副本，`HMDP_CACHE_ENABLED=false`、`DB_POOL_MAX=10`，店铺详情全部直查 MySQL；
- **负载**：`shop-detail-bench` 600 线程，30 秒；
- **结果**：

| 指标 | 值 |
| --- | --- |
| 请求数 / QPS | 416,980 / 13,948 |
| 503 数 / 错误率 | 329,922 / **79.1%** |
| 平均 RT / P99 | 42.4 ms / 411 ms（最大 1,072 ms） |
| `hmdp_overload_rejected_total` | 70,723 |
| Hikari active / pending | 10 / 10（池上限 10） |
| 应用日志 ERROR / Exception | **0** |

- 回源并发闸在连接池耗尽时直接拒绝，返回 `503`，**不等 MySQL 连接超时（3 秒）**；
- 应用不打印堆栈，只计指标，符合“过载时快速失败、保留可观测性”的设计；
- 另有 16 条客户端 `HttpHostConnectException`（压测端瞬时连接问题），可忽略。

## 5. 演练结论

| 场景 | 结果 | 需要跟进 |
| --- | --- | --- |
| 杀 1 个副本（2 副本） | 0 错误，P99 短暂 13→25 ms | 真正跨机故障需要多节点验证（当前所有组件单机） |
| Redis 优雅重启 | 0 错误，库存/登录态保留 | 生产开启 AOF；崩溃场景会丢最后一次快照后的数据 |
| Kafka 停机 23 秒 | 0 错误，0 发送失败，lag 归零 | 超过 120 秒或进程崩溃需要 Outbox；补一次长停机验证回滚与 DLT |
| 过载（600 并发，小池） | 79% 快速 503，P99 411 ms，无堆栈 | 网关层限流/熔断（Sentinel）仍可补；当前依赖应用并发闸 |

> 本机演练覆盖的是**进程/容器级故障恢复**。MySQL、Redis、Kafka 都是单节点，没有验证主从切换、
> 分区不可用等场景；这些需要多机环境，属于批次 C/D 的验证范围。

---

## 6. Go 版生产化演练（2026-12-07，S1 / S2 验收）

环境：Windows 11 + Docker Desktop，单机 compose（基础 + 监控 + 追踪 + 日志 + 备份编排），各服务 1 副本。脚本只依赖 Python 标准库，可重复执行。

### 6.1 秒杀一致性：`python deploy/drills/seckill_consistency_drill.py`

| 场景 | 做法 | 结果 |
| --- | --- | --- |
| crash | `HMDP_ENV=drill SECKILL_FAULT_EXIT_BEFORE_SEND=0.02`：Lua 扣减成功后、Kafka send 前按 2% 概率直接退出进程；800 库存持续抢购 | 174s 内进程被杀并重启 **11 次**；客户端拿到 780 个订单号，另有 128 个用户请求时进程被杀没拿到响应。收敛 36s 后：有效订单 792 = Redis 扣减 792 = DB 扣减 792，一人一单成立，**0 静默丢单**——崩溃窗口里的订单全部由 relay 从 outbox 补发 |
| kafka-down | 放弃时间调到 60s，停掉 Kafka 后下单 10 笔 | 下单仍返回订单号、状态为排队中（0）；63s 后作废：状态 -1、Redis 库存回补到初始值、DB 写 10 条 `status=4` 占位且不扣库存；恢复 Kafka 后同一用户可重新抢购，作废订单没被迟到消息复活 |
| drift | 直接改 Redis 库存 +5 / −3 | 对账 14s 内发现 gap=−5 / +3；默认只告警；开启 `SECKILL_RECONCILE_FIX=true` 后约 30s 修正回 DB 值，`reconcile_fixed_total` up=1 down=1 |

### 6.2 时间点恢复：`python deploy/backup/pitr_drill.py`

造 5000 笔已支付订单 → 记录 T → 误删 → 空实例拉最近全量 + 回放 WAL 到 T（3.7s 就绪）→ 核对 5000/5000 → 回灌生产库，行内容一致。
**RTO 4.6s**；逻辑误删 RPO = 0；误删时距上次归档 52s（主库整机丢失时的数据丢失上限为 `archive_timeout` = 60s）。见 [backup-restore.md](backup-restore.md)。

### 6.3 可观测与服务治理：`python deploy/drills/observability_drill.py`

| 场景 | 结果 |
| --- | --- |
| logs | 带自造 traceparent 下单：3s 后 Loki 按 traceId 查到访问日志与「秒杀订单批量落库」日志（`traceIds` 含该请求）；Jaeger 查到同一链路；Grafana 中 Loki ↔ Jaeger 互相跳转已配置 |
| alert | Redis 库存 +7 制造 gap=−7：**P0 SeckillOversellRisk 90s 内送达** im-webhook，走紧急通道、带 runbook 链接；改回后 60s 收到恢复通知 |
| degrade | 8 线程持续请求 `/blog/likes/{id}` 与 `/blog/hot`，停掉 user-service：熔断 1.2s 后打开，停机期间 **0 错误**，P99 29.4ms → 29.1ms（过渡期 27.3ms，300ms 超时约束无长尾），返回降级数据；user-service 恢复健康后熔断 0.5s 关闭；强制降级开关生效后不再调用 user-service |

### 6.4 过程中发现的问题

- **给已有 RDB 卷开 AOF 丢数据**：第一次叠加备份编排时 Redis 以空 AOF 启动，7 万多个 key 消失；从数据卷抢救出 `dump.rdb` 恢复 72661 个 key，
  修复为 `deploy/backup/redis-aof-entry.sh`（先加载 RDB 再在线开 AOF）。HA 编排有同样的坑，见 [backup-restore.md](backup-restore.md) 第 4 节。
- **crash 场景一度看到 0 订单**：进程反复崩溃导致消费组持续 rebalance，收敛判断只看 outbox 不够，需同时等消费积压归零。
- 第 5 节「Kafka 停机超过 120 秒或进程崩溃需要 Outbox」已由 6.1 的 crash / kafka-down 场景验证关闭。
