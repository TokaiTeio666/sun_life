# sun_life（黑马点评 · Go 微服务 + Kafka 秒杀改造版）

> 基于黑马程序员课程项目 **hm-dianping** 二次开发。后端已用 **Go 重写并按热点拆成 5 个微服务**（user / shop / blog / seckill / im），
> nginx 做 API 网关；秒杀链路从 Redis Stream 升级为 **Kafka 异步下单**（`acks=all` + 手动提交位点 + 批量落库 + 重试 / 死信）；
> 补齐**多级缓存、布隆过滤器、TTL 抖动、点赞 BitMap、UV HyperLogLog、Feed 推拉结合**，
> 以及 **WebSocket 私信 + Redis Pub/Sub 跨副本投递**、**存储层高可用、监控告警、链路追踪与 CI**。
> 本项目用于学习与简历展示，**非独立自研项目**，改造与新增部分为本人独立完成。
>
> 原有接口、Redis key、Kafka 消息、表结构与原版一致；新增的私信功能有自己的表与接口（[docs/im.md](docs/im.md)）。前端页面与压测脚本无需修改。原 Spring Boot 源码已删除，可在 git 历史中查看。

**文档导航**：[Go 服务说明](hmdp-go/README.md) · [接口文档](docs/api/README.md) · [全部文档索引](docs/README.md) · [生产差距评估](docs/production-gap.md)

---

## 一、项目定位

本地生活服务平台后端（类大众点评/美团），围绕 **店铺缓存、秒杀、关注 Feed 流、附近商铺、签到、点赞、站内私信** 等核心业务，
重点解决高并发场景下的**缓存一致性**、**秒杀下单可靠性**与**多副本实时通讯**，并在此基础上做了容量评估、故障演练与生产化补齐。

| 关注点 | 说明 |
| --- | --- |
| 业务形态 | 商户 / 优惠券 / 笔记 / 关注 / 签到 / 秒杀 / 私信 |
| 并发难点 | 秒杀瞬时流量、缓存穿透/击穿/雪崩、Feed 流分页、超卖与重复下单、跨副本消息投递 |
| 改造重点 | Kafka 异步下单；按流量特征拆分微服务；多级缓存；WebSocket + Pub/Sub 分布式通讯；存储层高可用与可观测性 |

---

## 二、技术栈

| 分类 | 技术 | 用途 |
| --- | --- | --- |
| 语言 / 框架 | Go 1.23，标准库 `net/http`（1.22+ 路由模式） | 5 个微服务，可各自多副本（私信连接不依赖会话粘滞） |
| 实时通讯 | 标准库 WebSocket（`pkg/wsx`）+ Redis Pub/Sub | 站内私信实时推送；跨副本广播，不依赖会话粘滞 |
| 网关 | nginx | 前端静态页 + 按路径前缀路由到各服务、副本间负载均衡、秒杀接口按 IP 限流（20r/s）、WebSocket Upgrade |
| 数据库 | PostgreSQL 16 + pgx v5 | 业务数据（2026-11 由 MySQL 8 迁移）；高可用模式下主从自动切换 |
| 缓存 | Redis 7 + go-redis v9 | 缓存、布隆过滤器、BitMap、HyperLogLog、GEO、ZSet Feed、库存与 Lua 扣减；高可用模式下哨兵 |
| 本地缓存 | golang-lru + Redis Pub/Sub 失效广播 | 登录态、店铺详情、热门笔记、售罄标记的进程内一级缓存 |
| **消息队列** | **Kafka 3.7 + segmentio/kafka-go** | **秒杀异步下单（批量落库、重试、死信）、笔记发布后的 Feed 分发** |
| 可观测性 | Prometheus + Grafana + exporter；OpenTelemetry → Jaeger | 指标、告警规则、看板；HTTP / DB / Redis / 服务间 / Kafka 全链路追踪 |
| 交付 | Docker Compose；GitHub Actions | 一键启动；CI 跑 vet / golangci-lint / `go test -race` / 端到端冒烟 / 告警规则校验，master 推送镜像到 GHCR |

---

## 三、系统架构

```mermaid
flowchart LR
    C[浏览器 / JMeter] --> GW[nginx 网关<br/>:8080 页面 + /api<br/>:8081 API]
    GW -->|/user/**| U[user-service :8091]
    GW -->|/shop/** /shop-type/**| S[shop-service :8092]
    GW -->|/blog/** /follow/** /upload/**| B[blog-service :8093]
    GW -->|/voucher/** /voucher-order/**| K[seckill-service :8094]
    GW -->|/im/** 含 /im/ws| I[im-service :8095]
    B -->|GET /internal/users 批量查作者| U
    I -->|GET /internal/users 补昵称头像| U
    B -- blog.published --> MQ[(Kafka)]
    MQ -- Feed 分发 --> B
    K -- seckill.orders --> MQ
    MQ -- 批量落库 / DLT --> K
    I -- 私信实时广播 --> R
    U & S & B & K & I --> R[(Redis)]
    U & S & B & K & I --> PG[(PostgreSQL)]
```

| 服务 | 热点 | 关键实现 |
| --- | --- | --- |
| **user-service** | 每个请求都要的登录态 | 验证码登录（手机号 / IP 限流）、token 登录态、BitMap 签到、`/internal/users` 批量查询 |
| **shop-service** | 首页 / 详情页读流量 | 本地缓存 → 布隆过滤器 → Redis 互斥重建 → DB 并发闸；GEO 附近商铺；更新时广播失效 |
| **blog-service** | 笔记列表、点赞、关注 Feed | 点赞 Lua + 异步批量回写；Feed 推拉结合（大 V 发件箱）+ Kafka 分发；UV HyperLogLog；图片上传 |
| **seckill-service** | 秒杀瞬时写流量 | Lua 原子扣减 + 售罄本地标记；本地发号；Kafka 异步下单；超时关单 |
| **im-service** | 长连接与实时消息 | WebSocket 连接表 + Redis Pub/Sub 跨副本投递；私信会话未读 + 500 人群、水位已读与已读名单；`clientMsgId` 幂等 |

**拆分原则**：按流量特征与数据归属拆，而不是按 Controller 拆。秒杀独立后可单独扩容、单独限流，打满时浏览类接口不受影响；
笔记 / 关注 / Feed 共用 tb_follow 与点赞数据，拆开反而要跨服务事务，所以放在一起。
私信是长连接型负载（连接数、心跳、广播），与 HTTP 短请求的扩缩容特征不同，单独成服务后可以按连接数独立扩容。
登录态不走 RPC：各服务共用 `pkg/web/auth.go` 中间件直接读 Redis，带 15s 本地缓存，退出登录经 Pub/Sub 广播失效。
细节见 [hmdp-go/README.md](hmdp-go/README.md)。

---

## 四、核心亮点

### 4.1 秒杀：Kafka 异步下单（核心改造）

**为什么不用 Redis Stream**：原课程方案单线程消费、水平扩展困难；失败只能靠 pending-list 手动补偿，没有重试与死信；
消息存于 Redis 内存，可靠性依赖持久化配置；缺少分区 / 消费组 / 位点这一套削峰与扩展能力。

```mermaid
sequenceDiagram
    autonumber
    participant U as 用户/前端
    participant API as seckill-service（HTTP）
    participant R as Redis(Lua)
    participant K as Kafka(seckill.orders)
    participant C as 订单消费者（同服务内）
    participant D as Kafka(seckill.orders.DLT)
    participant DB as PostgreSQL

    U->>API: POST /voucher-order/seckill/{id}
    API->>API: 售罄本地标记命中 → 直接返回
    API->>R: ① Lua：活动时间 + 库存 + 一人一单 + 扣库存 + 写 outbox
    alt Lua 返回非 0
        R-->>API: 库存不足 / 重复下单 / 未开始 / 已结束
        API-->>U: 失败
    else Lua 返回 0
        API->>K: ② 本地发号，异步 send(key=userId, acks=all)，确认后删 outbox 条目（未确认的由 relay 重发）
        API-->>U: 返回订单 id（立即响应）
        K->>C: ③ 批量拉取
        C->>DB: ④ 一个事务：按券聚合扣库存 + COPY 批量插订单
        C->>K: ⑤ 整批成功后提交位点
        alt 批量失败
            C->>DB: 逐条降级，单条重试 3 次（500ms）
            C->>D: ⑥ 仍失败 → 死信 Topic
        end
    end
```

**可靠性设计要点**

| 问题 | 方案 | 位置 |
| --- | --- | --- |
| 扣库存成功但消息没发出去 | 不立即回滚：条目留在 outbox，relay 每 5s 重发超过 20s 未确认的；5 分钟仍失败才作废订单并回补库存（见下方 outbox 一行） | `services/seckill/seckill.go` `onSendComplete` |
| Broker 抖动 / 副本切换 | `acks=all`；高可用模式 3 broker、副本因子 3 | `pkg/kafkax` |
| 消费失败 | 批量 → 逐条降级 → 重试 3 次 → `seckill.orders.DLT`；存储切换期间等待恢复而不是进死信 | `services/seckill/consumer.go` |
| 重复投递（至少一次） | 整批处理完才提交位点 + 订单 id 主键幂等 | 同上 |
| 吞吐 | 12 分区 × 3 个消费者 / 副本；userId 作 key，同一用户固定分区 | `services/seckill/main.go` |
| 热点券打满 Lua | 售罄后在本地标记 5s（经 Pub/Sub 跨副本同步），直接拒绝 | `pkg/localcache` |
| 订单号依赖 Redis 自增 | 默认本地发号（时间戳 + Redis 租约分配的机器号 + 序列），`ORDER_ID_MODE=redis` 可切回 | `services/seckill/idworker.go` |
| 订单超时未支付 | 每分钟一次、分布式锁保证集群单实例执行；`UPDATE ... FOR UPDATE SKIP LOCKED RETURNING` 一批关单，回补 DB + Redis 库存 | `consumer.go` `closeTimeoutOrders` |

| Lua 扣减后、Kafka 投递前崩溃 | Redis outbox：Lua 扣减时原子写入待投递集合，确认后删除；relay 重发未确认条目，5 分钟仍发不出去则作废订单、回补库存 | `services/seckill/outbox.go` |
| Redis 与 DB 库存漂移 | 每 15s 对账 `DB − Redis − outbox`，差异告警，可开启以 DB 为准自动修正 | `services/seckill/reconcile.go` |

> 一致性演练（进程崩溃 / Kafka 不可用 / 库存漂移）：`python deploy/drills/seckill_consistency_drill.py`，行为细节见 [docs/behavior-changes.md](docs/behavior-changes.md) 第 8 节。

### 4.2 缓存：穿透 / 击穿 / 雪崩 / 一致性

| 问题 | 方案 |
| --- | --- |
| **穿透** | Redis BitMap 布隆过滤器前置拦截（设计容量默认 100 万、误判率 1%，均可配置；启动分批预热、定时增量同步）；空值缓存兜底。`/shop/999999` 不查 Redis 也不打数据库 |
| **击穿** | Redis `SET NX` 互斥重建：只有拿到锁的请求回源，其余每 50ms 重查缓存 |
| **雪崩** | 所有 TTL 叠加 **±10% 随机抖动** |
| **过载** | 回源 DB 入口加并发闸，拿不到许可立即返回 503，而不是一起排队等连接超时 |
| **多级缓存** | 进程内 LRU 一级缓存 + Redis 二级；更新店铺时先写库再删缓存，并经 Pub/Sub 让所有副本删本地缓存 |

### 4.3 点赞 BitMap、UV HyperLogLog 与 Feed

- **点赞关系**：BitMap，`userId` 直接作 bit offset，点赞/取消/判断 O(1)；另保留最多 1000 人的有界 ZSet 做「点赞 Top5」；
- **点赞数异步回写**：点赞只写 Redis 增量，每 5s 合并成一条 `UPDATE` 批量回写 `tb_blog.liked`（`LIKE_ASYNC_FLUSH=false` 回到同步写库）；
- **日 UV**：`uv:blog:{id}:{yyyyMMdd}` HyperLogLog，约 12KB/键，35 天过期；`GET /blog/uv/{id}?date=yyyyMMdd` 查询；
- **关注 Feed**：收件箱 ZSet 按时间戳滚动分页；发笔记经 Kafka 异步分批推送，大 V 不推送、读取时合并其发件箱（推拉结合）。

内存实测（10 万用户，`MEMORY USAGE`）：BitMap **16,448 B（约 16KB）**，ZSet **8,569,376 B（约 8.2MB）**。

### 4.4 高可用与可观测性

- **存储层高可用**（`deploy/docker-compose.ha.yml`）：Redis 1 主 2 从 + 3 哨兵、PostgreSQL 主从自动切换（多主机 DSN `target_session_attrs=read-write`）、
  Kafka 3 broker；`deploy/ha/failover_drill.py` 在持续流量下依次杀 Redis 主、PG 主、一个 broker，演练 0 丢单，见 [docs/high-availability.md](docs/high-availability.md)；
- **监控告警**（`deploy/docker-compose.monitoring.yml`）：各服务在管理端口暴露 `/actuator/prometheus`，Grafana 看板 + 告警规则，
  CI 用 `hmdp-go/scripts/check_rules.py` 校验规则与看板引用的指标都真实存在，见 [docs/monitoring.md](docs/monitoring.md)；
- **链路追踪**（`deploy/docker-compose.tracing.yml`）：OpenTelemetry → Jaeger，跨服务调用与 Kafka 消息头全链路传播；
- **问题记录**：演练与审查中发现并修复的问题见 [docs/solved-problems.md](docs/solved-problems.md)。

### 4.5 其他业务能力

- **登录**：短信验证码（Redis 存储，日志打印）+ token 会话 + 自动续期；
- **附近商铺**：Redis GEO 按距离检索；**签到**：BitMap 按月聚合；
- **分布式锁**：`SET NX` + 续期 + Lua 校验持有者释放（`pkg/redislock`）；`perf/lock-failover-demo.ps1` 复现「主从切换后锁丢失」，
  所以关键路径以「Redis 锁 + 数据库唯一约束」双层兜底。

### 4.6 站内私信与群聊：WebSocket + Redis Pub/Sub 分布式通讯

补上前端底部导航原本空着的「消息」入口：私信、500 人群聊、会话列表、历史消息、未读角标、多端已读同步与群消息已读状态。

| 问题 | 方案 |
| --- | --- |
| 发送方和接收方连在不同副本 | 每个副本只持有本机 WebSocket 连接；消息落库后向 Redis 频道 `hmdp:im:deliver` 广播，所有副本收到后各自投递本地连接。**不需要会话粘滞** |
| 接收方离线 | 消息与服务端未读数落 PostgreSQL，重连 / 拉历史即补齐；实时推送只是「尽力而为」 |
| 网络重试导致重复 | 客户端带 `clientMsgId`，`(from_id, client_msg_id)` 唯一索引 + `ON CONFLICT DO NOTHING`，重复提交返回原消息 |
| 同一账号多端 | 每个连接各收一份；一端标记已读时广播给同账号其他设备 |
| 慢客户端拖住广播 | 每个连接一个 64 条发送队列 + 独立写协程，队列满主动断开 |
| 会话列表查询 | `tb_im_conversation` 每个用户一份（最近消息 + 未读数），发消息时与消息同事务更新，列表查询不扫消息表 |
| 心跳与网关 | 服务端 30s ping，90s 无帧断开；nginx 对 `/im/ws` 保留 Upgrade 头、读超时放宽到 1h |

**500 人群聊与已读状态**（2026-12-16 落地，方案见 [plan/im-group-plan.md](plan/im-group-plan.md)）：

| 问题 | 方案 |
| --- | --- |
| 群成员上限 | `member_count CHECK 0..500` + 成员变更事务锁群行；建群/批量加人超限整批拒绝，并发加人不会突破 500 |
| 群消息存储 | 独立 `tb_im_group_message`，全局自增 id；发送只插 1 行，不写 500 个成员行、不更新群汇总热行 |
| 群消息投递 | 发布 1 次到 `hmdp:im:group:deliver`（envelope 带活跃成员 userIds），各副本 `deliverMany` 只投本机连接；异步发布队列不阻塞 ACK |
| 群已读模型 | 每成员每群一个 `last_read_message_id` 水位，不建「消息 × 成员」回执表；受众排除发送者与入群晚于该消息的成员 |
| 已读展示 | 默认只在本人发送的消息上显示「未读 / N人已读 / 全部已读」，点开看已读/未读名单（仅发送者/群主/管理员） |
| 实时已读更新 | 水位推进只同步同账号其他设备；发送者每 5 秒批量拉已读数量，不向全群广播读进度 |
| 限流/可观测 | Redis Lua 令牌桶（Redis 故障降级本机）：单用户/单群发送、已读上报、回执查询限流；发送/广播/扇出/已读/成员漂移指标与告警 |

WebSocket 服务端（握手 / 掩码 / 分片 / ping-pong / close）在 `pkg/wsx` 用标准库实现，不新增第三方依赖。
协议、数据模型、投递语义与扩容方式见 [docs/im.md](docs/im.md)。

---

## 五、性能压测（JMeter 实测）

> 注：5.1–5.6 的数据在 **Java（Spring Boot）+ MySQL 8** 版本上测得（2026-11 迁移 PostgreSQL 16、2026-12 Go 重写之前），
> 用来说明设计取舍与瓶颈位置；**当前 Go + PostgreSQL 版本的本机实测见 5.7**（完整报告：
> [docs/capacity-baseline-go.md](docs/capacity-baseline-go.md)）。

### 5.1 压测口径

| 项 | 值 |
| --- | --- |
| 工具 | Apache JMeter 5.6.3，非 GUI 模式 + HTML Dashboard |
| 场景 A | `POST /voucher-order/seckill/21`，持续 30s，200 / 500 / 1000 并发 |
| 场景 B | `GET /shop/1`，持续 30s，200 并发；`HMDP_CACHE_ENABLED=false` 时直查 MySQL |
| 数据 | 1000 个真实用户 Token（写入 Redis），秒杀券库存 100,000 |
| 环境 | Windows 11 单机 + Docker Desktop：应用 / MySQL 8 / Redis 7 / Kafka 3.7 同机，非生产集群 |
| 脚本 | `perf/seckill-bench.jmx`、`perf/shop-detail-bench.jmx`（均已入库） |

### 5.2 秒杀接口结果（Java 17 + Spring Boot 3.3.5 + Kafka 异步消息）

> 这一组是 2026-11-10 的历史数据，当时还没升级 JDK 21，也没有阶段 3 的本地缓存、售罄标记、订单号本地生成等改造；
> 与当前代码对应的容量见 5.5 的 2026-11-24 本机基线。

| 并发 | 请求数 | 吞吐（QPS） | 平均 RT | P95 | P99 | 错误率 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 200 | 285,334 | **9,580** | 20.4 ms | 27 ms | 31 ms | 0% |
| 500 | 299,624 | **10,077** | 49.1 ms | 60 ms | 73 ms | 0.01% |
| 1000 | 292,060 | **9,791** | 100.7 ms | 113 ms | 117 ms | 0.31%（TCP 连接拒绝） |

**数据一致性**：三轮压测均为 `订单数 = 去重用户数 = 1000`，DB 与 Redis 库存均为 `100,000 - 1,000 = 99,000`，
**零超卖、零重复下单**。

### 5.3 商铺详情缓存 A/B（200 并发，30s）

| 指标 | 开启缓存 + 布隆过滤器 | 关闭缓存直查 MySQL | 变化 |
| --- | ---: | ---: | ---: |
| 吞吐（QPS） | **10,494** | 8,367 | +25.4% |
| 平均 RT | **18.6 ms** | 23.5 ms | -20.9% |
| P95 RT | **51 ms** | 62 ms | -17.7% |
| P99 RT | **77 ms** | 86 ms | -10.5% |
| 压测期间 MySQL 查询量 | **7 次** | 250,550 次 | 约 -99.99% |

> 本机 MySQL 与应用同机、无网络 RTT，所以延迟差距不夸张；但 MySQL 查询量从 25 万降到个位数，
> 说明布隆过滤器 + 缓存确实把这份压力挡在了数据库之外。

### 5.4 HyperLogLog 误差实测

10 轮独立试验，每轮 5 万个不同用户：`PFCOUNT` 与真实值平均绝对误差 **0.53%**，
理论标准误差 0.81%，符合预期。

### 5.5 容量基线（阶段 3-1，本机受控基线）

> 以下数字为 Java（Spring Boot）+ MySQL 8 时期的结果，Go 重写与迁移到 PostgreSQL 16 后需重新测量。

> 2026-11-24 实测（含当晚的 Redis 连接池修复，下表为**当时的 Java 代码**），数据量 10 万用户 / 1 万店铺 /
> 100 万订单 / 5 万笔记 / 30 万关注（149 MB）。**压测机 = 被测机**：服务跑在 WSL2（16 vCPU / 20 GB），
> JMeter 在 Windows 宿主，共享同一颗 CPU，数字只能当这台机器的下限；分机扩展效率未测。
> 口径、逐级数据、JFR 定位和瓶颈归因见 [docs/capacity-baseline-report.md](docs/capacity-baseline-report.md)
> 第 9 节；故障演练见 [docs/stability-drills.md](docs/stability-drills.md)。

组件上限（客户端同机，下限值）：

| 组件 | 结果 |
| --- | --- |
| Redis GET / HGETALL / 单券 `seckill.lua` | 13.7 万 / 13.5 万 / 12.7 万 ops/s，P99 < 0.7 ms |
| MySQL 主键点查 / 热门笔记 | 20.2 万 / 14.9 万 次/s |
| MySQL 热点行扣库存 | 单条 **83 单/s**；批量 24 条约 85 次/s ⇒ **约 2,040 单/s** |
| Kafka 生产（acks=all）/ 消费 | 55.2 万 条/s / 138 万 条/s |

单实例拐点（P99 < 100 ms，错误率 < 0.1%）：

| 场景 | 拐点并发 / QPS | 安全容量（×60–70%） | 拐点时先到顶的 |
| --- | ---: | ---: | --- |
| 店铺详情 `/shop/{id}` | 200 / 24,260 | 14.6k–17.0k | 400 并发服务端 P99 仍低，**压测端先到顶** |
| 混合场景（店铺 70 / 笔记 15 / Feed 10 / 秒杀 5） | 100 / 16,460；200 并发 16,651 但 QPS 不再增长 | 9.9k–11.5k | **Hikari pending 21**；提到 60 后 pending 消失，但 QPS 只多约 3%、400 并发 P99 不变 |
| 秒杀 `/voucher-order/seckill/21` | 200 / 14,999 | 9.0k–10.5k | 800 并发时 nginx 上游临时端口耗尽（`EADDRNOTAVAIL`） |

- 当晚追加压测最大的发现（Java 版）：Redis 连接池 `max-idle: 20` 小于 `max-active: 50`，commons-pool2 **归还即销毁**，
  实测 564 条新建连接/s、`GenericObjectPool.create()` 平均等锁 25 ms；调到 50/10 后
  `/blog/hot` 5.8k → 11.9k QPS（P99 159 → 18 ms），混合 200 并发 P99 188 → 40 ms。
  Go 版的 go-redis 不限制空闲连接数（`MaxIdleConns` 默认 0），没有这个问题；
- 修复后 Redis / MySQL 的 CPU 都不是瓶颈：`DB_POOL_MAX=60` 的 A/B 只多约 3% QPS、400 并发 P99 仍 103 ms，
  下一层在应用侧分配/序列化；秒杀 800 并发卡在网关端口；
- 顺带修掉另外两个问题：旧数据卷缺 `migration_v2.sql` 索引（MySQL 时期的补索引脚本，已随迁移删除；热门笔记 799 → 148,932 次/s）、
  nginx 1.18 + Tomcat 默认每条连接只处理 100 个请求（20k QPS 下端口耗尽，出现 1.33% `BindException`）；
- 秒杀的硬上限仍是单券热点行写（批量聚合后约 2k 单/s）；
- 故障演练（杀副本 / Redis 重启 / Kafka 停机 / 过载）见 [docs/stability-drills.md](docs/stability-drills.md)。

### 5.6 结论

1. 秒杀链路在 200~1000 并发下保持 **约 9,600~10,000 QPS**，1000 并发时 P99 117ms，主要错误是本地 Windows
   accept 队列溢出导致的 TCP 连接拒绝，不是业务错误；
2. Kafka 用 `userId` 作 key 保证同用户分区内有序；失败重试 3 次后进入 `seckill.orders.DLT`，
   已用一条非法消息验证过死信链路；
3. 缓存链路的价值可以用 **MySQL 查询量**直接量化：同压下从 25 万次降到 7 次；
4. 布隆过滤器能把「不存在的 id」挡在 Redis 之前（`/shop/999999` 不产生 SQL）；
5. 点赞 BitMap 相比 ZSet，10 万用户内存从 **8.2MB 降到 16KB**；UV 用 HLL，5 万 UV 误差约 **0.5%**；
6. 阶段 3-1 的本机基线（5.5）进一步证明：读路径不是瓶颈，秒杀的硬上限是单券热点行写；混合场景的拖尾在应用侧的
   热门笔记 / Feed，所以 3-2 先做低风险的应用层优化，库存分段只在目标单券峰值超过约 2k/s 时才做。

### 5.7 Go 微服务 + PostgreSQL 本机基线（2026-12-08）

当前代码（当时的 4 个 Go 服务 + PostgreSQL 16；im-service 于 2026-12-14 新增，未参与本基线）在本机重测，口径与 5.5 相同：**压测机 = 被测机**，
Docker Desktop（WSL2）16 vCPU / 20 GB，JMeter 在 Windows 宿主；数据量 10 万用户 / 1 万店铺 /
5 万笔记 / 30 万关注 / 100 万订单（288 MB）。完整报告见
[docs/capacity-baseline-go.md](docs/capacity-baseline-go.md)。

组件上限（客户端同机，下限值）：

| 组件 | 结果 |
| --- | --- |
| Redis GET / HGETALL / 单券 `seckill.lua` | 13.2 万 / 12.3 万 / 11.9 万 ops/s，P99 < 0.8 ms |
| PostgreSQL 主键点查 / 热门笔记 | 30.9 万 / 25.5 万 次/s |
| PostgreSQL 热点行扣库存 | 单条 **334 单/s**；批量 24 条约 321 次/s ⇒ **约 7,700 单/s** |
| Kafka 生产（acks=all）/ 消费 | 59.2 万 条/s / 144 万 条/s |

单实例拐点（P99 < 100 ms，错误率 < 0.1%）：

| 场景 | 拐点并发 / QPS | 安全容量（×60–70%） | 先到顶的 |
| --- | ---: | ---: | --- |
| 店铺详情 `/shop/{id}` | 200 / 23,907–24,369（P99 21 ms） | 14.3k–17.0k | 300+ 并发约 50s 后 nginx 集中返回 502 |
| 秒杀 `/voucher-order/seckill/21` | 200 / 18,000–22,465（两轮） | 10.8k–12.6k（保守） | 请求侧 Lua + 网关连接 |
| 混合场景（店铺 70 / 笔记 15 / Feed 10 / 秒杀 5） | 400 / 23,508（600 并发 23,797 / P99 88 ms） | 14.1k–16.5k | 400 后 QPS 走平；网关/压测端 |

- 拐点时 4 个应用合计均值 **1.3–2.3 核**（峰值 3–5 核）、Redis 均值 ≤0.35 核（峰值 0.67）、
  PostgreSQL ≤0.14 核、Kafka ≤0.5 核，**没有共享组件饱和**；
- 300–400 并发的失败全部是 nginx 502，且集中在每级最后 8–24s（健康期 P99 仍超 SLO，拐点结论不变）；
  网关使用变量 `proxy_pass http://$hmdp_backend`，可能使 `upstream keepalive` 失效，是下一步优先验证项；
- 与 Java + MySQL 历史基线相比：混合吞吐约 **+39%–43%**、秒杀约 **+20%–50%**，混合拐点时应用 CPU 从约 6.6 核降到约 2.3 核；
  PostgreSQL 单券热点行从 83 单/s 提升到 **334 单/s**（批量聚合约 7,700 单/s）；
- 待补：分机扩展效率（`--scale`）、Go 版缓存 A/B、更长稳态压测与网关静态 upstream 路由复测。

> 完整数据：Java 版在 `perf/report-*/statistics.json` 与 `perf/*.jtl`（本地生成，未入库）；
> Go 版的结果摘要已入库到 `perf/baseline/results/20261208-*`。复现步骤见 `perf/README.md` 与
> [docs/capacity-baseline-go.md](docs/capacity-baseline-go.md)。

---

---

## 六、快速启动

### 6.1 Docker 一键启动（推荐）

前置：Docker Desktop（Windows/macOS）或 Docker Engine 20.10+ 与 compose 插件。Go 编译在镜像构建阶段完成，本机不需要 Go。

```bash
# 构建 5 个服务镜像并启动 PostgreSQL / Redis / Kafka / 服务 / nginx
deploy\start.bat           # Windows
sh deploy/start.sh         # Linux / macOS

docker compose -f deploy/docker-compose.yml ps     # 查看状态
python hmdp-go/scripts/smoke_test.py               # 端到端冒烟（经网关 80+ 项）
deploy\stop.bat            # 或 sh deploy/stop.sh；数据卷保留
```

| 服务 | 镜像 | 说明 |
| --- | --- | --- |
| `postgres` | postgres:16.4 | 开启 `pg_stat_statements` |
| `migrate` | 本地构建（`hmdp-go/Dockerfile`） | 一次性任务：goose 执行 `hmdp-go/migrations`，空库时导入演示数据；业务服务等它成功后启动 |
| `redis` | redis:7.2 | 缓存 / 布隆过滤器 / 位图 / HLL / 锁 / 库存 |
| `kafka` | apache/kafka:3.7.0 | KRaft 单节点 |
| `user-service` / `shop-service` / `blog-service` / `seckill-service` | 本地构建（`hmdp-go/Dockerfile`） | 无状态，可 `--scale <服务>=N` 多副本 |
| `frontend` | 本地构建（nginx:1.18-alpine） | 前端静态页 + API 网关 |

- **前端页面**：`http://localhost:8080`（登录、秒杀均可在页面操作）；**API**：`http://localhost:8081`；
- 宿主端口默认避开本机冲突（PostgreSQL 5433、Redis 6380、Kafka 9092），在 `deploy/.env` 修改；
- 秒杀库存由 seckill-service 启动时自动预热，Kafka 主题自动创建；
- 扩容：`docker compose -f deploy/docker-compose.yml up -d --scale seckill-service=3`，之后 `restart frontend` 让 nginx 重新解析副本。

按需叠加的编排：

| 编排文件 | 内容 | 说明 |
| --- | --- | --- |
| `deploy/docker-compose.monitoring.yml` | Prometheus / Grafana（`:3000`）/ 各 exporter | [docs/monitoring.md](docs/monitoring.md) |
| `deploy/docker-compose.ha.yml` | Redis 哨兵、PG 主从、Kafka 3 broker | [docs/high-availability.md](docs/high-availability.md) |
| `deploy/docker-compose.tracing.yml` | OpenTelemetry → Jaeger（`:16686`） | 同上第七节 |
| `deploy/docker-compose.logging.yml` | Loki + Promtail，各服务开启访问日志 | [docs/monitoring.md](docs/monitoring.md) |
| `deploy/docker-compose.backup.yml` | WAL-G 归档 + 每日全量（PITR）、Redis AOF + 每小时 RDB 备份 | [docs/backup-restore.md](docs/backup-restore.md) |
| `deploy/docker-compose.bench-app.yml` | 分机压测时的应用机编排 | [docs/bench-deploy.md](docs/bench-deploy.md) |

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml \
               -f deploy/docker-compose.tracing.yml up -d --build
```

### 6.2 本机直接运行服务

中间件仍用 compose 启动，单个服务用 `go run`（Go 1.23+）：

```bash
cd hmdp-go
PG_DSN=postgres://postgres:123456@127.0.0.1:5433/hmdp?sslmode=disable \
REDIS_ADDR=127.0.0.1:6380 KAFKA_BROKERS=127.0.0.1:9094 go run ./services/shop
# user :8091 / shop :8092 / blog :8093 / seckill :8094；环境变量见 hmdp-go/README.md
go test ./...
```

### 6.3 接口冒烟

| 接口 | 说明 |
| --- | --- |
| `POST /user/code?phone=` | 发送验证码（日志打印） |
| `POST /user/login` `{phone, code}` | 登录，返回 token |
| `POST /voucher-order/seckill/{id}` | 秒杀，Header `authorization: {token}`，返回订单 id |
| `GET /voucher-order/status/{orderId}` | 轮询异步下单结果（0=处理中，1=未支付，4=已取消） |
| `POST /voucher-order/pay/{orderId}` | 模拟支付（学习用） |

> 完整接口文档见 [docs/api/README.md](docs/api/README.md)，Postman 集合见 [docs/api/hmdp.postman_collection.json](docs/api/hmdp.postman_collection.json)。

### 6.4 压测复现

```powershell
# 秒杀券 + Redis 库存 + 1000 个 token（输出到根目录 token.txt，已在 .gitignore 中）
docker exec -i hmdp-postgres psql -U postgres -d hmdp -v ON_ERROR_STOP=1 < perf/bench-voucher.sql
docker exec hmdp-redis redis-cli SET seckill:stock:21 100000
pwsh perf/gen_tokens.ps1 -Count 1000     # 或 python perf/baseline/seed_data.py --steps tokens --tokens 1000

jmeter -n -t perf/seckill-bench.jmx -JTHREADS=500 -JTOKEN_FILE=./token.txt -JSERVER_PORT=8081 `
  -l perf/500.jtl -e -o perf/report-500
```

口径与重置脚本见 [perf/README.md](perf/README.md)；容量基线工具（造数、组件单测、拐点、容量模型）见 [perf/baseline/README.md](perf/baseline/README.md)。

---

## 七、目录结构

```
sun_life/
├── hmdp-go/                 Go 微服务（一个 module）
│   ├── pkg/                 公共库：配置、DB/Redis（含哨兵 / 多主机）、本地缓存与失效广播、分布式锁、Kafka、HTTP 层、指标、追踪
│   ├── services/            user / shop / blog / seckill / im 五个服务，migrate 迁移任务
│   ├── migrations/          goose 迁移（基线建表）与 seed/demo.sql 演示数据
│   └── scripts/             smoke_test.py（端到端冒烟）、check_rules.py（告警规则与指标一致性）
├── deploy/
│   ├── docker-compose*.yml  主编排与监控 / 高可用 / 追踪 / 日志 / 备份 / 分机压测叠加编排
│   ├── backup/              WAL-G 镜像、备份 sidecar、PITR 恢复脚本与演练
│   ├── drills/              秒杀一致性演练、可观测与降级演练
│   ├── logging/             Loki / Promtail 配置
│   ├── frontend/            前端静态页与 nginx 网关配置
│   ├── ha/                  哨兵 / PG 主从脚本、故障演练 failover_drill.py
│   └── monitoring/          Prometheus 配置与告警规则、Alertmanager 与 IM 适配器、Grafana 看板与数据源、exporter 配置
├── perf/                    JMeter 脚本、token 生成、锁失效演示；baseline/ 为容量基线工具与结果摘要
├── docs/                    设计、实测、演练、问题记录与接口文档（索引见 docs/README.md）
├── plan/                    各阶段技术方案
└── .github/                 CI（lint / 单测 / compose 冒烟 / 推送镜像）与 dependabot
```

---

## 八、已知限制与后续规划

- [x] Docker 一键启动；5 个服务可各自多副本，网关负载均衡与秒杀限流；
- [x] 存储层高可用（Redis 哨兵、PG 主从自动切换、Kafka 3 broker），故障演练 0 丢单；
- [x] 监控告警、链路追踪、CI（静态检查 + 单测 + 端到端冒烟 + 规则校验）；
- [x] Go + PostgreSQL 版本的本机容量基线已重测（见 5.7 与 [docs/capacity-baseline-go.md](docs/capacity-baseline-go.md)）；分机扩展效率仍未实测；
- [x] 秒杀 outbox 与库存对账（崩溃 / Kafka 不可用 / 漂移演练 0 静默丢单）、goose schema 迁移、PG PITR 备份（演练 RTO 4.6s）；
- [x] 日志聚合（Loki，按 traceId 串起请求与异步落库）、Alertmanager 分级告警到 IM + runbook、blog → user 熔断降级；
- [x] 站内私信与 500 人群聊（WebSocket + Redis Pub/Sub 跨副本投递、离线消息与未读数、`clientMsgId` 幂等；群消息水位已读、已读人数与名单、群管理、限流与告警，见 [docs/im.md](docs/im.md) 与 [plan/im-group-plan.md](plan/im-group-plan.md)）；
- [ ] 私信暂无好友关系 / 黑名单与内容审核；实时投递为尽力而为（消息本身以数据库为准）；
- [ ] HA 编排的 PG 主从尚未接入 WAL-G 归档（见 [docs/backup-restore.md](docs/backup-restore.md)）；
- [ ] PG 仲裁为单点脚本，生产应换 Patroni + etcd 或云数据库；
- [ ] 支付、短信为模拟实现；应用层全局限流未接入（已有网关限流与 DB 并发闸）；
- [ ] govulncheck 报告的 Go 标准库 / 依赖漏洞待升级 Go 版本后处理（CI 中暂不阻断）。

> 与生产级的完整差距分级和补齐路线见 [docs/production-gap.md](docs/production-gap.md)，P0 / P1 落地方案见 [plan/production-readiness-plan.md](plan/production-readiness-plan.md)。

---

*本项目为学习项目，基于黑马程序员 hm-dianping 课程源码二次开发，仅供学习交流。*
