# 生产化技术方案：从 L2 原型到 L3 准生产

> 2026-12-07 起草。依据 [../docs/production-gap.md](../docs/production-gap.md) 第五节优先级路线，把 P0 / P1 落成**可以立即开工**的技术方案：每项都给出改哪些文件、怎么设计、怎么验收。
> 范围：单人 + 一台开发机 + GitHub 即可推进的部分。业务闭环（支付 / 短信 / 风控）和多可用区留在最后一节，只给入口不展开。

---

## 0. 总体节奏

| 迭代 | 周期 | 主题 | 产出 | 依赖 |
| --- | --- | --- | --- | --- |
| **S0** | 2 天 | 止血：让现有监控说真话 + CI 骨架 | 告警规则修正、规则漂移检查、GitHub Actions | 无，今天就能开始 |
| **S1** | 1.5 周 | 一致性兜底（P0） | Redis outbox、库存对账、PG PITR 备份、schema 迁移基线 | S0 的 CI 用来跑回归 |
| **S2** | 1 周 | 可运维（P1） | Loki 日志、Alertmanager、服务间熔断与降级 | S1 的新指标接入告警 |
| **S3** | 1.5 周 | 可交付（P1） | k3d 上的 Helm 部署、探针、PDB、HPA / KEDA、滚动发布 | S0 的镜像构建 |
| **S4** | 持续 | 安全基线 + 业务沙箱（P2） | TLS、密钥、镜像扫描、对象存储、支付沙箱 | S3 |

原则：**每项先写验收脚本，再写实现**；每项能独立合并、独立回滚；不为了“名词”引入组件。

### 进度（2026-12-07）

| 迭代 | 状态 | 验收结果 | 与方案的偏差 |
| --- | --- | --- | --- |
| S0 | ✅ | 规则漂移检查进 CI；GitHub Actions：vet / test / lint / govulncheck / compose 冒烟 | 分支保护未开启；govulncheck 暂不阻断（Go 1.23 有已知漏洞，待升级） |
| S1-1 outbox | ✅ | 11 次在 Lua 与 send 之间杀进程，0 静默丢单；Kafka 停机超过放弃时间 → 作废、回补、可重抢、不复活 | 演练写成 Python 脚本 `deploy/drills/seckill_consistency_drill.py`（crash / kafka-down / drift），故障注入只在 `HMDP_ENV=drill` 生效 |
| S1-2 对账 | ✅ | −5 / +3 差异 14s 内发现，开启修正后约 30s 修正 | 消费积压由 seckill 自己用 Kafka API 计算（`hmdp_seckill_consumer_lag`），不依赖 kafka-exporter |
| S1-3 PITR | ✅ | 5000 行误删恢复，RTO 4.6s，RPO ≤ 60s | **SeaweedFS 替代 MinIO**（本机拉不到 MinIO 镜像）；演练是 `deploy/backup/pitr_drill.py`，误删一个券的订单而非 DROP 整表（线上不停服，恢复路径相同）；Redis 用 `redis-cli --rdb` 拉取而非 BGSAVE；新增 `redis-aof-entry.sh` 解决已有 RDB 卷开 AOF 丢数据；**HA 编排的从库未换 WAL-G 镜像**，记录在 `docs/backup-restore.md` |
| S1-4 迁移 | ✅ | 新库与已有库均可重复执行 | 种子数据放 `hmdp-go/migrations/seed/demo.sql`（嵌入 migrate 二进制），只在空库导入 |
| S2-1 日志 | ✅ | 按 traceId 串起访问日志、批量落库日志与 Jaeger 链路 | 访问日志由 `ACCESS_LOG` 开关控制（默认关，避免压测时日志量影响基线）；批量落库日志带一批 `traceIds` |
| S2-2 告警 | ✅ | P0 90s 送达且带 runbook，恢复通知 60s | IM 接收器写成自带的 `im_webhook.py` 适配器（飞书 / 企业微信 / 钉钉三种格式，未配置时只记录，可从 `/messages` 查看），演练用它验证送达 |
| S2-3 治理 | ✅ | 停 user-service：0 错误、P99 不变；恢复后熔断 0.5s 关闭；强制降级生效 | 降级缓存是 userclient 内的「最近一次成功」缓存，而非复用 `pkg/localcache`；演练在 `deploy/drills/observability_drill.py` |
| S3 / S4 | 未开始 | | |

---

## S0：止血（今天开始）

> **进度（2026-12-07，分支 `chore/alert-rules-and-ci`）**：S0-1、S0-2 已完成，本地验证：vet / `test -race` / golangci-lint 0 问题 / promtool / actionlint 通过，compose 冒烟 42 项通过，`check_rules.py` 通过（改动前的规则与面板会被它查出 20 个不存在的指标）。
> 待办：GitHub 上为 `master` 开启分支保护；govulncheck 报出 56 个代码可达漏洞（Go 1.23 标准库为主），升级 Go 与依赖单独一个 PR，期间 CI 中该步骤只报告不阻断。

### S0-1 修复告警规则漂移

现状核对（`deploy/monitoring/prometheus/rules/hmdp-alerts.yml` vs Go 代码实际注册的指标）：

| 规则 | 问题 | 处理 |
| --- | --- | --- |
| `HikariPoolPending`、`TomcatThreadsSaturated`、`JvmHeapHigh` | Java 指标，Go 版不存在，永不触发 | 删除；替换为 `hmdp_db_gate_active / hmdp_db_gate_permits > 0.9`（连接闸饱和）和 `go_goroutines`、`process_resident_memory_bytes` 阈值 |
| `SeckillSendRollbackFailed` | 规则写 `hmdp_seckill_send_failures_total`，代码是 `hmdp_seckill_send_failure_total` | 改名对齐（S1 后该规则改为 outbox 告警，见 S1-1） |
| `SeckillOversellRisk`、`SeckillStockGapNotConverging` | 依赖 `hmdp_seckill_stock_gap`，Go 版未实现 | S1-2 实现该指标后自动生效 |
| `SeckillConsumerLagGrowing` 描述 | 引用 `hmdp_seckill_stock_update_orders`，Go 版未实现 | 在 `createBatch` 里补一个 Histogram（每条 UPDATE 聚合的订单数） |

**防止再漂移**：新增 `hmdp-go/scripts/check_rules.py`：

1. 解析规则文件中所有 `hmdp_*` / `http_server_*` 指标名；
2. 启动 compose 后抓取 4 个服务的 `:909x/actuator/prometheus`，取并集；
3. 规则引用了但没有任何服务导出的指标 → 退出码非 0。

注意：Counter/Histogram 在首次 `Inc` 前不会出现在指标输出中。对带 label 的 Vec，在 `init()` 里对已知 label 调一次 `WithLabelValues(...)` 预热，同时解决“没出过错就查不到 0 值”的问题。

同时重写 `docs/monitoring.md` 的指标章节，以 `hmdp-go/pkg/web` 和各服务 `promauto` 声明为准。

**验收**：`promtool check rules` 通过；`check_rules.py` 通过；Grafana 里每条告警的表达式都能查出时间序列。

### S0-2 CI 骨架

新增 `.github/workflows/ci.yml`，两个 job：

```yaml
jobs:
  test:            # 每个 PR，约 3 分钟
    - go vet ./...
    - golangci-lint run           # 配置 .golangci.yml：errcheck, govet, staticcheck, gosec, bodyclose, sqlclosecheck
    - go test -race -count=1 ./...
    - promtool check rules deploy/monitoring/prometheus/rules/*.yml
  e2e:             # 每个 PR，约 10 分钟，needs: test
    - docker compose -f deploy/docker-compose.yml up -d --build --wait
    - python hmdp-go/scripts/smoke_test.py          # 现有 42 项
    - python hmdp-go/scripts/check_rules.py
    - docker compose logs > artifact（失败时上传）
```

- `master` 分支开启保护：两个 job 必须通过才能合并；
- 镜像构建：push 到 `master` 时用 `docker/build-push-action` 推 GHCR，tag = `git sha`，S3 的 Helm 直接引用；
- 依赖更新：`.github/dependabot.yml`（gomod + docker + github-actions，每周）。

**验收**：故意提交一个让冒烟失败的 PR，确认无法合并。

---

## S1：一致性兜底（P0）

### S1-1 秒杀 Outbox：用 Redis 做“本地消息表”

#### 为什么不用 DB 本地消息表

经典 outbox 要求“状态变更”和“待发消息”在**同一个存储的同一个原子操作**里写入。秒杀的状态变更（扣库存、一人一单）发生在 Redis Lua 里，不在 PG 事务里。若改成每次秒杀先写 PG outbox 表，等于把 PG 写放回热路径，抵消了 Redis 扛瞬时流量的设计（容量基线已证明 PG 写是秒杀硬上限）。

所以 outbox 放在 Redis：**Lua 扣减成功时，同一个脚本里把待发订单写入 outbox ZSET**。扣减和“待发记录”要么都在、要么都不在，崩溃窗口消失。

#### 数据结构

```
seckill:outbox            ZSET  member = "{orderId}:{userId}:{voucherId}"  score = 写入时间（ms）
```

单 key、成员自带全部字段，不需要额外 HASH。未来上 Redis Cluster 时与库存 key 一起加 hash tag（`seckill:{voucherId}:...`），本方案先不改 key 命名。

#### 流程

```
请求 ─▶ Lua：校验 → 扣库存 → SADD 一人一单 → ZADD seckill:outbox   （原子）
     ─▶ 异步发送 Kafka
          ├─ 成功回调：批量 ZREM outbox（pipeline）
          └─ 失败回调：什么都不做，交给 relay
relay（每 5s，redislock 互斥，任一副本执行）：
     ZRANGEBYSCORE outbox 0 (now-10s) LIMIT 0 500
     ├─ 年龄 < OUTBOX_GIVEUP（默认 5min）：同步重发 → 成功则 ZREM
     └─ 年龄 ≥ OUTBOX_GIVEUP：作废流程（见下）
consumer：不变，订单主键幂等（重发导致的重复投递已被覆盖）
```

#### 作废流程：用 DB 主键做仲裁

现在的“发送失败立即回滚 Redis 库存”有一个隐患：Kafka 写入超时可能只是 ack 丢了，消息其实已落盘。此时回滚库存 + 订单照常创建 = Redis 多出 1 个库存，只能靠 DB `stock > 0` 兜底，用户会看到“抢到了却没有订单”。

改为：放弃重发时，在 PG 中**抢先插入一条已取消订单**：

```sql
INSERT INTO tb_voucher_order (id, user_id, voucher_id, status) VALUES ($1, $2, $3, 4)
ON CONFLICT (id) DO NOTHING
```

- 插入成功：订单号已被“作废”占位，之后迟到的同 id 消息会撞主键被幂等跳过 → 可以安全回补 Redis 库存、移除一人一单标记、ZREM（一个 Lua 完成，`ZREM` 返回 1 才回补，防止两个副本重复回补）；
- 插入冲突：订单已真实创建 → 只 ZREM。

已取消订单不扣 DB 库存，因此 DB 侧天然一致。前端查到 status=4 时提示“下单失败，可重新抢购”（复用现有 `-1` 文案）。

#### 代码改动

| 文件 | 改动 |
| --- | --- |
| `services/seckill/seckill.go` | `seckillScript` 成功分支增加 `ZADD`（`ARGV[3]` orderId 已经传入，只是没用）；`onSendFailure` 改为 `onSendComplete`，成功 ZREM、失败只计数；删除立即回滚逻辑 |
| `services/seckill/outbox.go`（新） | `relay()`、`voidOrder()`、作废 Lua；指标见下 |
| `services/seckill/main.go` | `redislock.RunEvery(ctx, rdb, "lock:job:seckill-outbox", 5s, ...)` 启动 relay |
| `pkg/keys/keys.go` | `SeckillOutboxKey` |
| 故障注入 | 环境变量 `SECKILL_FAULT_EXIT_BEFORE_SEND=0.01`：按概率在 Lua 成功后 `os.Exit(1)`，**仅在 `HMDP_ENV=drill` 时生效** |

新指标：`hmdp_seckill_outbox_size`（Gauge）、`hmdp_seckill_outbox_oldest_seconds`（Gauge）、`hmdp_seckill_outbox_resent_total`、`hmdp_seckill_outbox_voided_total{result=voided|already_created}`。

新告警：`outbox_oldest_seconds > 60` for 2m（P1，Kafka 不可写）；`voided_total` 增长（P2，有用户被作废，需看原因）。

#### 行为变化（写入 `docs/behavior-changes.md`）

Kafka 整体不可用时，用户从“约 15 秒后看到下单失败”变为“最长 5 分钟内要么成功、要么失败”；换来的是 Kafka 恢复后订单自动补发，不再误回滚。

#### 验收

1. 单元测试：miniredis 跑 Lua，覆盖扣减 + ZADD 原子、作废 Lua 只回补一次；
2. 扩展 `deploy/ha/failover_drill.py` 新增场景 `crash-before-send`：开启故障注入，持续下单 2 分钟（副本被反复杀掉后由 compose 拉起），停流量后等待 outbox 清空，核对：
   - `Redis 初始库存 − Redis 当前库存 == 有效订单数(status≠4)`；
   - 每个返回给客户端的 orderId，要么有效订单、要么已作废，**无静默丢单**；
3. 场景 `kafka-down-6min`：停掉全部 broker 6 分钟，确认作废路径生效且库存回补正确。

### S1-2 库存对账

#### 不变量

对每张未结束的秒杀券 v：

```
db_stock(v) − redis_stock(v) == inflight(v)
inflight(v) = outbox 中 v 的条目数 + Kafka 中尚未消费的 v 的消息数
```

Kafka 部分无法按券精确统计，所以采用“**静默窗口**”判断：outbox 无该券条目、且消费组 lag 为 0 时，gap 必须为 0。

#### 实现：`services/seckill/reconcile.go`

- 每 15s（redislock 互斥）对 `end_time > now - 1h` 的券：读 DB stock、Redis stock、outbox 中该券条目数，导出 `hmdp_seckill_stock_gap{voucher}`（让 S0 中已有的两条告警生效）；
- 消费 lag 由 seckill 服务自己用 kafka-go `Client.OffsetFetch` + `ListOffsets` 计算（不依赖 Prometheus 反查）；
- **修正**（默认关闭，`SECKILL_RECONCILE_FIX=true` 开启）：同一券连续 3 轮（45s）处于静默窗口且 gap ≠ 0 时，用 CAS Lua 修正：

  ```lua
  -- ARGV: 观测到的 redis_stock, db_stock
  if redis.call('get', KEYS[1]) == ARGV[1] then redis.call('set', KEYS[1], ARGV[2]) return 1 end
  return 0  -- 期间有新扣减，本轮放弃
  ```

  一人一单集合同步重建：`SADD` DB 中有有效订单但集合里没有的用户（防重复购买）；集合里有但 DB 无订单的用户**不移除**（宁可少卖，不可多卖），只记日志。
- 指标：`hmdp_seckill_reconcile_fixed_total{direction=up|down}`。

#### 验收

演练脚本 `deploy/ha/stock_drift_drill.py`：

- 场景 A（Redis 丢写）：下单若干后直接 `SET seckill:stock:v` 为更大的值，模拟哨兵切换丢写 → 2 分钟内 `SeckillOversellRisk` 触发，开启修正后 gap 归零；
- 场景 B（扣减无订单）：直接 `DECR` Redis 库存 → `SeckillStockGapNotConverging` 触发并被修正。

### S1-3 PG 备份与时间点恢复（PITR）

> 实施时 MinIO 换成了 SeaweedFS，演练脚本为 `deploy/backup/pitr_drill.py`，见上方进度表与 [../docs/backup-restore.md](../docs/backup-restore.md)。

选型：**WAL-G + MinIO**。MinIO 同时作为 S4 对象存储（图片上传）的底座，一次引入两处复用。

| 项 | 配置 |
| --- | --- |
| MinIO | `deploy/docker-compose.backup.yml` 新增 `minio` + 初始化 bucket `pg-backup`、`redis-backup` |
| WAL 归档 | 主库 `archive_mode=on`、`archive_command='wal-g wal-push %p'`、`archive_timeout=60`（RPO ≤ 1 分钟） |
| 全量 | 每日 `wal-g backup-push`（容器内 cron 或独立 `pg-backup` sidecar），保留 7 份：`wal-g delete retain FULL 7 --confirm` |
| HA 模式 | 只在当前主库归档；`pg-monitor` 切主后新主自动开始归档（`archive_mode=on` 在两边都配置，从库上不生效） |
| Redis | 开启 `appendonly yes` + `appendfsync everysec`；每小时 `BGSAVE` 后上传 RDB 到 MinIO |

恢复演练脚本 `deploy/backup/pitr_drill.sh`：

1. 记录时间点 T，写入标记行；
2. `DROP TABLE tb_voucher_order` 模拟误删；
3. 新起一个空 PG 容器，`wal-g backup-fetch LATEST` + `recovery_target_time = T`；
4. 校验标记行与订单数，输出**恢复耗时（RTO）**写入 `docs/high-availability.md` 的演练记录。

**验收**：完成一次演练，记录 RPO / RTO；Prometheus 增加 `pg_stat_archiver_failed_count` 增长告警。

### S1-4 Schema 迁移基线

选型 **goose**（纯 Go、SQL 文件、可嵌入二进制，与现有 pgx 兼容）。

- `hmdp-go/migrations/00001_baseline.sql` = 当前 `deploy/db/hmdp.sql` 的结构部分；种子数据单独放 `deploy/db/seed.sql`；
- 新增一次性 job 容器 `migrate`（compose 里 `depends_on: postgres healthy`，服务 `depends_on: migrate completed_successfully`），不让业务服务启动时自行迁移（多副本并发迁移风险）；
- CI e2e 走同一路径，保证迁移脚本每次 PR 都被执行。

---

## S2：可运维（P1）

### S2-1 日志聚合：Loki + Promtail

日志已经是 JSON（`pkg/web/server.go` 的 `slog.NewJSONHandler`），错误日志已有 `traceId`，接入成本很低：

- `deploy/docker-compose.logging.yml`：Loki（单体模式，filesystem 存储，保留 7 天）+ Promtail（docker service discovery，按 `com.docker.compose.service` 打 label）；
- 补齐：**所有**带请求上下文的日志都带 `traceId`，而不只是错误日志 —— 在 `pkg/web` 中加一个从 ctx 取 span 的 `slog.Handler` 包装，自动注入 `traceId`/`spanId`；Kafka 消费日志从消息头恢复的 ctx 同样适用；
- Grafana：Loki 数据源配置 `derivedFields`，日志里的 traceId 一键跳 Jaeger；Jaeger 侧配置 trace → logs 反向跳转。

**验收**：在 Grafana Explore 输入一个秒杀请求的 traceId，能看到网关→seckill→consumer 的全部日志行，并跳转到 Jaeger 链路。

### S2-2 告警闭环：Alertmanager

- `deploy/monitoring/alertmanager/alertmanager.yml`：按 `severity` 路由；P0 `repeat_interval: 15m`，P1 `1h`，P2 只在工作时间；`group_by: [alertname, voucher]`；
- 接收器：先用一个 webhook → 企业微信/飞书/钉钉机器人（三选一，按你实际使用的 IM）；本地无 IM 时用 `webhook.site` 类的接收器验证；
- `docs/runbook/` 每条 P0/P1 告警一页：含义、看哪个面板、先做什么、何时升级；告警 `annotations.runbook_url` 指向对应页；
- SLO 先落两条，用多窗口燃烧率告警（1h/5m 与 6h/30m）：
  - 核心读接口可用性 99.9%（`/shop/{id}`、`/blog/hot`）；
  - 秒杀“下单结果确定性”：outbox 最老条目 < 60s 的时间占比 99.9%。

**验收**：用 S1-2 的演练脚本制造库存差，告警 2 分钟内送达 IM，且消息里带 runbook 链接。

### S2-3 服务间治理

唯一的服务间调用是 `services/blog/userclient.go`（blog → user，2s 超时，无重试/熔断）。

- 引入 `github.com/sony/gobreaker/v2`：连续失败 5 次或 10s 内失败率 > 50% 打开，30s 半开；
- 超时从 2s 收紧到 300ms（内部批量查用户，正常 P99 应为个位数毫秒），只对幂等 GET 重试 1 次，重试受预算约束（重试数 ≤ 请求数的 10%）；
- **降级**：`userClient` 前加一层本地 LRU（复用 `pkg/localcache`，TTL 60s）；熔断打开时先查本地缓存，未命中返回占位用户（昵称“用户{id}”、默认头像），笔记列表照常返回；
- 降级开关：Redis 中 `config:degrade:blog-user` 键 + Pub/Sub 广播（复用现有 Broadcaster），运维可手动强制降级；
- 指标：`hmdp_downstream_requests_total{target, result}`、`hmdp_circuit_state{target}`。

**验收**：压测 `/blog/hot` 时 `docker compose stop user-service`，blog 接口错误率保持 0、P99 不超过平时 2 倍；恢复后 30s 内熔断自动关闭。

---

## S3：可交付（P1）

### S3-1 本地 K8s：k3d + Helm

不追求云上 K8s，先在 k3d（3 个 agent 节点模拟多机）跑通交付流程：

```
deploy/helm/hmdp/
  Chart.yaml
  values.yaml              # 镜像 tag、副本数、资源、开关
  templates/
    deployment-*.yaml      # 4 个服务共用一个 helper 模板
    service-*.yaml
    ingress.yaml           # 替代 nginx 静态 upstream（traefik，k3d 自带）
    pdb.yaml               # minAvailable: 1
    hpa.yaml
    configmap.yaml / secret.yaml
```

- 有状态组件**不进 Helm 自己写**：PG 用 CloudNativePG operator（顺带用 Patroni 风格的仲裁替换 `pg-monitor` 单点）、Redis 用 bitnami/redis（哨兵模式）、Kafka 用 Strimzi。三者都是成熟 operator，避免自研；
- 探针：`livenessProbe` 打现有的 `MGMT_ADDR/actuator/health`（仅进程存活），`readinessProbe` 打 `/actuator/ready`（需新增：检查 PG/Redis 连接与 Kafka writer 就绪）；`preStop` sleep 5s 让 Ingress 摘流；现有 `SignalContext` 优雅停机保留；
- 反亲和：`podAntiAffinity preferredDuringScheduling`，同服务副本分散到不同节点；
- 扩缩容：
  - user / shop / blog：HPA 按 CPU 60%；
  - seckill 消费：KEDA `kafka` scaler 按 `seckill-order-group` lag 扩缩（上限 = 分区数 12）。消费与 HTTP 在同一进程，S3 先整体按 lag 扩；若出现互相干扰，再把 consumer 拆成独立 Deployment（同一二进制，`ROLE=consumer` 开关）。

### S3-2 发布流程

- CI 推镜像后，`helm upgrade --install --atomic --timeout 5m`：滚动失败自动回滚；
- `maxUnavailable: 0, maxSurge: 1`；
- 金丝雀先不上 Argo Rollouts，用“同一 Service 下 canary Deployment 副本占比”手工放量，稳定后再引入。

**验收**：持续压测期间执行一次滚动升级，0 个 5xx；故意发布一个 readiness 永远失败的版本，`--atomic` 自动回滚。

---

## S4：安全基线与业务沙箱（P2，入口）

| 事项 | 第一步 |
| --- | --- |
| 密钥 | `.env` 移出仓库，K8s 下用 Secret + sealed-secrets；Grafana / PG / Redis 改强口令，CI 用 GitHub Secrets |
| 镜像扫描 | CI 加 `trivy image`（HIGH/CRITICAL 阻断）+ `syft` 生成 SBOM；`govulncheck ./...` 进 test job |
| TLS | Ingress 层 cert-manager 自签 CA；服务间暂不做 mTLS |
| 全局限流 | 秒杀按用户 + 按券的 Redis 令牌桶（`redis_rate`），与网关 IP 限流叠加 |
| 对象存储 | 上传改为写 MinIO（S1-3 已部署），`upload.go` 换成 S3 SDK，返回预签名 URL；去掉共享卷，blog 才真正可多机 |
| 支付沙箱 | 支付宝开放平台沙箱：下单 → 回调验签 → 幂等更新状态 → 退款 → 日终对账脚本；`payOrder` 模拟接口仅在 `HMDP_ENV=dev` 注册 |

---

## 风险与取舍

| 决策 | 取舍 |
| --- | --- |
| Outbox 放 Redis 而非 PG | 保住秒杀热路径性能；代价是 Redis 主从切换丢写时 outbox 条目与扣减一起丢失 —— 二者一起丢是一致的（库存与待发记录同时回到扣减前），由 S1-2 对账兜底“已发出但 Redis 丢了扣减”的情况 |
| 作废依赖 PG 可用 | PG 不可用时作废流程暂停、条目留在 outbox，等 PG 恢复；不会出错，只会延迟 |
| 对账修正默认关闭 | 先跑一周只告警，确认 gap 指标无误报后再开自动修正 |
| 有状态组件用 operator | 少写代码，多学运维；比手搓 StatefulSet 更接近生产实践 |
| 不上服务网格 / 配置中心 | 只有 1 处服务间调用，库级熔断足够；配置中心用 ConfigMap + 现有 Pub/Sub 已覆盖需求 |

## 完成后的等级预期

| 维度 | 当前 | S3 完成后 |
| --- | --- | --- |
| 数据一致性 | L2 | **L3**（outbox + 对账 + PITR，均有演练记录） |
| 分布式部署 | L2 | **L3**（多节点调度、operator 仲裁、自动扩缩） |
| 可观测与运维 | L2.5 | **L3**（日志、告警路由、SLO、runbook） |
| 工程化与交付 | L1.5 | **L3**（CI 门禁、镜像、Helm 原子发布与回滚） |
| 安全与合规 | L1 | L1.5（S4 开始） |
| 业务闭环 | L1 | L1（S4 开始） |

## 明天第一件事

```bash
git switch -c chore/alert-rules-and-ci
# 1. 改 deploy/monitoring/prometheus/rules/hmdp-alerts.yml（S0-1 表格四行）
# 2. 写 hmdp-go/scripts/check_rules.py
# 3. 加 .github/workflows/ci.yml + .golangci.yml
# 4. 本地跑：golangci-lint run && go test -race ./... && promtool check rules ...
```
