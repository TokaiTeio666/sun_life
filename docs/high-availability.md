# 存储层高可用（阶段 3：Redis 哨兵 + PostgreSQL 主从 + Kafka 3 broker）

> 2026-12 落地。应用层在阶段 2 已经无状态、可多副本；这一步把 Redis / PostgreSQL / Kafka 三个单点也换成多节点，
> 任意**一个**存储节点宕机，系统自动恢复，不需要人工介入，也不需要重启应用。
> 演练中发现并修复的问题（排查过程、根因、验证）见 [solved-problems.md](solved-problems.md)。

## 一、怎么启动

```bash
# 存储层高可用（单机 docker compose 演示多节点拓扑）
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml up -d --build

# 再叠加链路追踪（OpenTelemetry → Jaeger，http://localhost:16686）和监控
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml \
               -f deploy/docker-compose.tracing.yml -f deploy/docker-compose.monitoring.yml up -d --build

# 故障演练：持续流量下依次杀掉 Redis 主库、PG 主库、一个 Kafka broker，统计中断时长并核对数据
python deploy/ha/failover_drill.py
```

不叠加 `docker-compose.ha.yml` 时一切与原来相同（单节点、本机开发用）。应用代码对两种拓扑都适用，区别只在环境变量。

## 二、拓扑

```mermaid
flowchart LR
    subgraph App[5 个 Go 微服务（各自多副本）]
        A[user / shop / blog / seckill / im]
    end
    subgraph Redis
        S1[sentinel-1] & S2[sentinel-2] & S3[sentinel-3]
        RM[(redis 主)] --> R1[(replica-1)] & R2[(replica-2)]
    end
    subgraph PostgreSQL
        PM[(postgres 主)] -- 流复制 --> PR[(postgres-replica)]
        MON[pg-monitor 仲裁]
    end
    subgraph Kafka[Kafka KRaft]
        K1[kafka] & K2[kafka-2] & K3[kafka-3]
    end
    A -- 问当前主库 --> S1 & S2 & S3
    A -- 读写 --> RM
    A -- "多主机 DSN<br/>target_session_attrs=read-write" --> PM
    MON -. 探测 / pg_promote .-> PM & PR
    A -- acks=all --> K1 & K2 & K3
```

| 组件 | 节点 | 容错 | 自动切换 | 应用侧怎么找到新主 |
| --- | --- | --- | --- | --- |
| Redis | 1 主 2 从 + 3 哨兵（quorum 2） | 任 1 个数据节点 + 任 1 个哨兵 | 哨兵多数派投票选新主 | `REDIS_SENTINEL_ADDRS`：go-redis `FailoverClient` 向哨兵查询主库，订阅切换事件后重连 |
| PostgreSQL | 1 主 1 从（异步流复制）+ pg-monitor | 任 1 个节点 | pg-monitor 无主 8s 后 `pg_promote()` 回放最靠前的从库 | DSN 写两个主机 + `target_session_attrs=read-write`，pgx 只接受可写节点 |
| Kafka | 3 个 broker + controller（KRaft） | 任 1 个节点 | controller 多数派选新 leader | `KAFKA_BROKERS` 写 3 个地址，客户端从元数据里找新 leader |

**业务代码零改动**：秒杀 Lua、点赞 Lua、Pub/Sub 广播、pipeline 在哨兵模式下和单机完全一样。
没有选 Redis Cluster 的原因正在于此——秒杀和点赞的 Lua 都操作多个 key，Cluster 要求它们在同一个 slot，
需要把 key 改成 `seckill:{voucherId}:stock` 形式的 hash tag，且与 Java 版写入的 key 不兼容。
单个 Redis 主库的写能力在本项目的容量基线里不是瓶颈（见 [capacity-baseline-report.md](capacity-baseline-report.md)），等成为瓶颈再上 Cluster。

## 三、各组件的关键配置与原因

### 3.1 Redis

| 配置 | 原因 |
| --- | --- |
| `appendonly yes` + `appendfsync everysec` | 主库被 `restart` 策略秒级拉起时用 AOF 恢复（最多丢 1 秒），不会用旧 RDB「复活」并把旧数据同步给从库。**注意**：在只有 RDB 的已有数据卷上第一次叠加本编排，Redis 会以空 AOF 启动、丢掉全部数据；先按 [backup-restore.md](backup-restore.md) 第 4 节在线开启 AOF |
| `min-replicas-to-write 1`、`min-replicas-max-lag 10` | 至少 1 个从库 10 秒内确认过复制进度，主库才接受写。网络分区时被隔离的旧主会拒绝写入（客户端拿到 `NOREPLICAS`），缩小脑裂期间的写丢失 |
| 哨兵 `down-after-milliseconds 5000` | 主库 5 秒无响应判为主观下线；quorum=2 个哨兵同意才客观下线并发起选举 |
| 客户端 `MaxRetries 3` + 100ms–1s 退避 | 切换窗口内旧主拒绝写（`READONLY`）或连不上，自动重试，大多数请求无感 |
| **固定 IP，不用主机名** | 见 3.4 |

### 3.2 PostgreSQL

| 配置 | 原因 |
| --- | --- |
| `wal_level=replica`、`max_wal_senders`、`wal_keep_size=1GB` | 流复制；从库短暂掉线后可以从主库补 WAL，不必重新全量复制 |
| `hot_standby_feedback=on` | 从库上的查询不会因主库 vacuum 被取消（为以后读写分离准备） |
| `synchronous_standby_names` 默认空（异步） | 主库提交不等从库，延迟不变；代价见「已知局限」。设 `PG_SYNC_STANDBY='*'` 改为同步复制 |
| 应用 DSN `host1,host2` + `target_session_attrs=read-write` | pgx 依次尝试，只接受 `pg_is_in_recovery() = false` 的节点；`HealthCheckPeriod 5s` 尽快淘汰坏连接 |

节点启动逻辑（`deploy/ha/postgres/pg-ha-entrypoint.sh`）：

| 本地数据 | 对端状态 | 动作 |
| --- | --- | --- |
| 空 | 主库 | `pg_basebackup` 全量复制，作为从库启动 |
| 空 | 不是主库 | `INITIAL_ROLE=primary` 的节点 initdb（表结构由 `migrate` 任务创建）；另一个等它就绪后复制 |
| 从库 | 任意 | 直接启动，继续跟随 |
| 主库 | 主库，且对端 timeline 更高 | 本节点是被切换掉的旧主：丢弃本地数据，重新全量复制后作为从库加入 |
| 主库 | 主库，timeline 不低于本地 | 疑似双主：**拒绝启动**，等人工决定保留哪边 |
| 主库 | 不是主库 / 不可达 | 作为主库启动 |

仲裁（`deploy/ha/postgres/pg-monitor.sh`）每 2 秒探测一次：无可写主库**持续 8 秒**才提升，避免主库重启、短暂抖动时误切；
同时出现两个主库时，把 timeline 较低的一方设为只读并断开连接（隔离），应用的 `read-write` 连接串会自动跳过它。

### 3.3 Kafka

| 配置 | 原因 |
| --- | --- |
| 3 个节点都是 `broker,controller` | controller 仲裁 3 选 2，挂 1 个仍能选 leader |
| 副本因子 3（`KAFKA_REPLICATION_FACTOR=3` 建主题）、`min.insync.replicas=2` | 配合生产者 `acks=all`：每条消息至少写进 2 个副本才算成功，挂 1 个 broker 既不丢消息也不停写 |
| `unclean.leader.election.enable=false` | 落后的副本不能当选 leader，宁可短暂不可用也不丢已确认的消息 |
| 生产者重试 10 次、退避 200ms–2s（约 15 秒） | broker 宕机后 KRaft 要等 `broker.session.timeout.ms`（9s）才把 leader 切走，原来的 3 次重试会在切换完成前耗尽，**演练中曾因此回滚 16 笔订单** |
| `EnsureTopics` 依次尝试每个 broker | 某个 broker 宕机时应用仍能启动 |

### 3.4 为什么存储节点都用固定 IP

最初的版本节点之间、应用到存储都用 compose 服务名（`redis`、`postgres`、`kafka-2`）。演练发现：容器被杀之后，
Docker 内置 DNS 查不到该名字，会把查询转发给宿主机 DNS 直到超时（实测数秒），而这几处都在关键路径上：

| 组件 | 现象 |
| --- | --- |
| Redis 哨兵 | 单线程事件循环被 DNS 阻塞，误判为系统时钟跳变而进入 **TILT 保护模式**，不做任何故障转移——杀掉主库 60 秒仍未切换 |
| PG 仲裁 | 每次探测宕机节点都卡在 DNS 上，切换从预期约 10 秒拉长到 29 秒 |
| Kafka 生产者 | 解析宕机 broker 超时（`lookup kafka-2: i/o timeout`），叠加 leader 选举，发送重试耗尽 |

改为固定子网 `172.28.0.0/24`（`.10–.127` 给存储节点，其余动态分配），冲突时用 `HA_NET_PREFIX` 整体换网段。
生产环境（K8s / 云主机）对应的做法是 headless Service + StatefulSet 的稳定 DNS，或直接用云厂商的托管服务。

## 四、应用侧的配合改动

| 改动 | 位置 | 说明 |
| --- | --- | --- |
| 哨兵 / 多主机 DSN / 副本因子 | `pkg/infra`、`pkg/kafkax` | 通过环境变量切换，默认值保持单节点 |
| 存储暂不可用的识别 | `infra.IsUnavailable` | PG 连接异常 `08xxx`、`57P0x`、只读事务 `25006`；Redis `READONLY` / `MASTERDOWN` / `NOREPLICAS`；网络错误 |
| 秒杀落库消费者 | `services/seckill/consumer.go` | 存储不可用时**整批原地等待**（200ms→5s 退避），不降级逐条、不进死信、不计入重试次数；原来切换期间的订单会在 4 次重试后全部进死信 |
| Feed 分发消费者 | `services/blog/feed.go` | 同上，原来切换期间发布的笔记会被跳过、粉丝收不到 |
| 停机时不提交位点 | `consumer.go` | 原来处理被停机打断时仍会提交这一批的位点，未落库的订单丢失；现在重新消费，由主键幂等 |
| HTTP 返回 503 | `pkg/web` | 存储不可用时返回 `503 + Retry-After: 1`，而不是 200 +「服务器异常」 |
| 下单失败状态 | `seckill.go` / `outbox.go` | 消息发送失败不再立即回滚：留在 outbox 由 relay 重发（切换期间的订单在恢复后补发）；超过 5 分钟仍发不出去才作废、回补库存，订单状态写 `-1`，前端轮询能拿到明确的失败（2026-12-07 起，见 [behavior-changes.md](behavior-changes.md) 8.1） |

## 五、演练实测（单机 docker compose，`deploy/ha/failover_drill.py`）

后台持续请求四类接口（每类约 10 次/秒）：店铺详情（读）、签到（Redis 写）、更新店铺（PG 写）、秒杀下单。

| 故障 | 切换耗时 | 店铺详情 | 签到（Redis 写） | 更新店铺（PG 写） | 秒杀下单 |
| --- | --- | --- | --- | --- | --- |
| `docker kill` Redis 主库 | 哨兵 6.3–6.7s | 失败 1 次，最长中断 2–3s | 0 失败 | 0 失败 | 0 失败 |
| `docker kill` PG 主库 | pg-monitor 11.8–12.4s | 失败 3–4 次，最长中断约 12.6s | 0 失败 | 失败 3–4 次，最长中断约 12.6s | **0 失败**（落库在恢复后自动补完） |
| `docker kill` 1 个 Kafka broker | leader 自动迁移 | 0 失败 | 0 失败 | 0 失败 | 0 失败 |

- 被杀的节点重启后都自动以从库 / follower 身份重新加入：Redis 由哨兵改写为 replicaof，PG 旧主 1.4–4 秒重新全量复制，Kafka ISR 约 10 秒恢复满员。
- 数据核对：下单成功 379 笔全部落库，死信 0 条，DB 库存 = 初始库存 − 订单数，Redis 库存 = DB 库存。
- 秒杀在 PG 宕机期间不受影响，是因为下单路径只依赖 Redis（Lua 扣减）和 Kafka，PG 落库本来就是异步的——这是异步削峰架构在可用性上的额外收益。

数值来自本机演练（被测机 = 压测机），只说明机制有效，不能作为生产 SLA。

## 六、已知局限与生产化建议

| 局限 | 后果 | 生产环境怎么做 |
| --- | --- | --- |
| Redis 主从**异步复制** | 主库宕机前最后几毫秒的写可能没传到从库。首次演练观察到 Redis 库存比 DB 多 3（3 次扣减丢失）：这 3 份库存会被再次卖出，但 DB 的 `stock >= n` 条件兜底，**不会超卖** | 库存对账任务（Java 版的 `SeckillStockGapSampler`，Go 版待迁移）定时以 DB 为准修正 Redis |
| PG **异步复制**（默认） | 切换时主库上尚未传到从库的事务丢失（RPO ≈ 复制延迟，通常 < 1 秒） | 关键业务开 `PG_SYNC_STANDBY='*'`（每次提交多一次网络往返），且至少 2 个从库，避免从库宕机拖住主库 |
| pg-monitor 是**单个仲裁者** | 仲裁容器与主库之间网络不通、而应用与主库正常时会误切（单机 compose 同一网桥下不会发生） | Patroni + etcd（多数派仲裁、自带 fencing），或云数据库 RDS / Aurora |
| 旧主重新加入用**全量复制** | 数据量大时恢复慢 | 改用 `pg_rewind` 增量回退（已开 `wal_log_hints=on`） |
| 所有节点在**同一台机器** | 机器宕机全挂 | 同一组件的各节点分到不同机器 / 可用区；K8s 用反亲和 |
| 监控 exporter 仍连固定主机名 `redis` / `postgres` | 切换后采集的是从库的指标（仍可用，但看不到新主的写入指标） | 每个节点一个 exporter，或用 redis_exporter 的 sentinel 发现模式 |

## 七、链路追踪（OpenTelemetry → Jaeger）

与高可用一同落地，替代已随 Java 版删除的 SkyWalking agent（原 `docker-compose.tracing.yml` 引用的 `app` 服务已不存在）。

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.tracing.yml up -d --build
# Jaeger UI：http://localhost:16686
```

| 埋点 | 实现 | 链路上看到什么 |
| --- | --- | --- |
| HTTP 入口 | `otelhttp`，span 名改为路由模板 | `GET /shop/{id}`、`POST /voucher-order/seckill/{id}` |
| PostgreSQL | `otelpgx` | 每条 SQL、连接池等待 |
| Redis | `redisotel` | 每个命令 / pipeline（不记录参数） |
| 服务间调用 | `otelhttp.NewTransport` + W3C `traceparent` | blog → user-service 的 `/internal/users` 在同一条链路上 |
| Kafka | `kafkax.StartProduce` / `StartConsume` 把 `traceparent` 写进消息头 | 发笔记 → Feed 分发是一条完整链路；秒杀批量落库一批一个 span，用 **link** 关联该批每条下单请求 |

- 未设置 `OTEL_EXPORTER_OTLP_ENDPOINT` 时整套埋点是 no-op，压测基线不受影响。
- 采样率：`OTEL_SAMPLE_RATIO`（默认 1 = 全采），压测时设 0.01。
- 错误日志里带 `traceId`，在 Jaeger 里直接搜索即可看到整条链路。
- 导出协议是 OTLP/HTTP，换 SkyWalking（OAP 9.x+ 支持 OTLP 接收）或 Grafana Tempo 只需改 `OTEL_EXPORTER_OTLP_ENDPOINT`。

顺带修复：登录态中间件复制请求后，外层指标中间件读不到路由模板，**所有带 token 的请求在 `http_server_requests_seconds` 里都被记成 `uri="UNKNOWN"`**，Grafana 的按接口面板因此缺了大部分数据。
