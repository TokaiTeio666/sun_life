# hmdp-go：sun_life 的 Go 微服务版

原 Spring Boot 单体（`src/`，Java 21）按热点业务拆成 **5 个 Go 微服务**（user / shop / blog / seckill / im），原有对外接口、Redis key、Kafka 主题与消息格式、数据库表结构保持不变：前端页面、JMeter 压测脚本、Postman 集合不用改，Java 版写进 Redis 的登录态 / 库存 / Feed / 布隆位图也能直接沿用。`im-service` 是 Go 版新增的站内私信与 500 人群聊服务（Java 版没有），见 [docs/im.md](../docs/im.md)。

## 架构

```mermaid
flowchart LR
    C[浏览器 / JMeter] --> GW[nginx 网关<br/>:8080 页面 + /api<br/>:8081 API 直连]
    GW -->|/user/**| U[user-service :8091]
    GW -->|/shop/** /shop-type/**| S[shop-service :8092]
    GW -->|/blog/** /follow/** /upload/**| B[blog-service :8093]
    GW -->|/voucher/** /voucher-order/**| K[seckill-service :8094]
    GW -->|/im/**（含 WebSocket）| I[im-service :8095]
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

| 服务 | 热点 | 拥有的表 | 关键实现 |
| --- | --- | --- | --- |
| **user-service** | 每个请求都要的登录态 | tb_user、tb_user_info | 验证码登录（手机号 / IP 限流）、token 登录态 hash、BitMap 签到、`/internal/users` 批量查询 |
| **shop-service** | 首页 / 详情页读流量（读多写少） | tb_shop、tb_shop_type | 本地缓存 → 布隆过滤器 → Redis 互斥重建 → DB 并发闸；GEO 附近商铺；更新时广播失效 |
| **blog-service** | 笔记列表、点赞、关注 Feed | tb_blog、tb_blog_comments、tb_follow | 点赞 Lua + 异步批量回写；Feed 推拉结合（大 V 发件箱）+ Kafka 分发；摘要两级缓存；UV HyperLogLog；图片上传 |
| **seckill-service** | 秒杀瞬时写流量 | tb_voucher、tb_seckill_voucher、tb_voucher_order | Lua 原子扣减 + 售罄本地标记；本地发号；Kafka 异步下单（批量落库 → 逐条降级 → 重试 → DLT）；超时关单 |
| **im-service** | 长连接与实时消息 | tb_im_message、tb_im_conversation、tb_im_group、tb_im_group_member、tb_im_group_message | WebSocket 连接表 + Redis Pub/Sub 跨副本投递；私信会话未读；500 人群与水位已读（发送单行写入、读时按 ≤500 成员计算、群频道单次广播）；`clientMsgId` 幂等；历史 id 游标翻页 |

**拆分原则**：按流量特征与数据归属拆，而不是按 Controller 拆。秒杀独立出来后可以单独扩容、单独限流，秒杀打满时浏览类接口不受影响；商铺是纯读热点，横向扩展最便宜；笔记 / 关注 / Feed 共用 tb_follow 与点赞数据，拆开反而要跨服务事务，所以放在一起；私信是长连接型负载（连接数、心跳、广播），与短请求的扩缩容特征不同，单独成服务。

**服务间协作**：

- **登录态**不走 RPC：每个服务都挂同一个中间件（`pkg/web/auth.go`），直接读 Redis `login:token:{token}`，带 15s 本地缓存。退出登录时 user-service 通过 Redis Pub/Sub 广播，所有服务的所有副本立即删除本地缓存。
- **用户信息**归 user-service：blog-service 需要作者昵称头像、im-service 需要会话对方昵称头像时，调用内部接口 `GET /internal/users?ids=`（一次批量），不直接读 tb_user。网关对 `/internal/**` 一律返回 404。
- **私信与群聊实时投递**：私信向 Redis 频道 `hmdp:im:deliver` 按 userId 广播；群消息向 `hmdp:im:group:deliver` 单次广播（envelope 带活跃成员 userIds），每个副本只把帧投给本机持有的 WebSocket 连接。跨副本不依赖 nginx 会话粘滞，广播丢失时接收方重连拉历史补齐。
- **群已读**：`tb_im_group_member.last_read_message_id` 水位 + 读时计算已读人数（受众排除发送者与入群晚于该消息的成员）；不建消息×成员回执表，不做 500 份写扩散。
- **数据库**：5 个服务连同一个 PostgreSQL 实例，但每个服务只访问自己的表（见上表），以后拆库只需改 `PG_DSN`。

## 目录

```
hmdp-go/
├── go.mod                 一个 module，5 个服务共用 pkg/
├── Dockerfile             多阶段构建，--build-arg SERVICE=user|shop|blog|seckill|im
├── pkg/
│   ├── common/            Result 响应体、LocalTime（与 Jackson 的 LocalDateTime 格式一致）
│   ├── config/            环境变量配置
│   ├── infra/             PostgreSQL 连接池（多主机 DSN）、Redis 客户端（单机 / 哨兵）、DB 并发闸、存储不可用判定
│   ├── keys/              Redis key 与 Kafka 主题（与 Java 版 RedisConstants / KafkaConstants 一致）
│   ├── localcache/        进程内 TTL-LRU + Redis Pub/Sub 跨副本失效广播
│   ├── redislock/         定时任务的分布式锁（SET NX + 续期 + Lua 释放）
│   ├── telemetry/         OpenTelemetry 初始化（OTLP 导出，未配置时 no-op）
│   ├── kafkax/            建主题、生产者、消费组、批量拉取、trace 上下文随消息头传播
│   ├── wsx/               标准库 WebSocket 服务端（握手 / 掩码 / 分片 / ping-pong / close）
│   └── web/               路由、统一错误映射（过载 / 存储切换 503）、登录态、Prometheus 指标、链路追踪、优雅停机
├── services/
│   ├── user/  shop/  blog/  seckill/  im/
└── scripts/smoke_test.py  端到端冒烟测试（80+ 项，全部经网关，含 WebSocket 私信与 500 人群/群已读）
```

依赖：pgx v5、go-redis v9、segmentio/kafka-go、prometheus/client_golang、hashicorp/golang-lru、OpenTelemetry（otelhttp / otelpgx / redisotel）。HTTP 路由用标准库（Go 1.22+ 的 `"GET /shop/{id}"` 模式）。

## 运行

```bash
# 一键启动（Go 编译在镜像里完成，本机只需要 Docker）
docker compose -f deploy/docker-compose.yml up -d --build

# 存储层高可用（Redis 哨兵 + PG 主从 + Kafka 3 broker）与链路追踪（Jaeger :16686），按需叠加
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml \
               -f deploy/docker-compose.tracing.yml up -d --build
python deploy/ha/failover_drill.py    # 故障演练，见 docs/high-availability.md

# 只扩秒杀服务
docker compose -f deploy/docker-compose.yml up -d --scale seckill-service=3
docker compose -f deploy/docker-compose.yml restart frontend   # 让 nginx 重新解析副本 IP

# 冒烟测试（容器名按实际项目名调整）
python hmdp-go/scripts/smoke_test.py --base http://localhost:8081 \
    --redis-container hmdp-redis --pg-container hmdp-postgres

# 单元测试 / 本地编译（本机没有 Go 时用容器）
docker run --rm -v "$PWD/hmdp-go:/src" -w /src -e GOPROXY=https://goproxy.cn,direct golang:1.23-alpine go test ./...
```

本机直接运行某个服务（连 compose 里的中间件）：

```bash
cd hmdp-go
PG_DSN=postgres://postgres:123456@127.0.0.1:5433/hmdp?sslmode=disable \
REDIS_ADDR=127.0.0.1:6380 KAFKA_BROKERS=127.0.0.1:9094 go run ./services/shop
```

## 配置

全部通过环境变量，默认值与 Java 版 `application.yaml` 一致，开关名沿用（`HMDP_CACHE_ENABLED`、`LOCAL_CACHE_ENABLED`、`FEED_ASYNC_PUSH`、`FEED_BIGV_THRESHOLD`、`LIKE_ASYNC_FLUSH`、`BLOG_LIST_CONTENT`、`BLOG_SUMMARY_CACHE_SECONDS`、`SECKILL_SOLDOUT_FLAG`、`ORDER_ID_MODE`、`LOGIN_LOCAL_CACHE_SECONDS`、`DB_GATE_PERMITS`、`BLOOM_EXPECTED_INSERTIONS` 等）。公共项：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PG_DSN` | `postgres://postgres:123456@127.0.0.1:5433/hmdp?sslmode=disable` | |
| `DB_POOL_MAX` | 20 | 每个服务副本的连接上限；5 服务 × 副本数 × 该值 < PG `max_connections` |
| `REDIS_ADDR` / `REDIS_POOL_SIZE` | `127.0.0.1:6380` / 50 | |
| `KAFKA_BROKERS` | `127.0.0.1:9092` | 逗号分隔 |
| `KAFKA_REPLICATION_FACTOR` | 1 | 新建主题的副本因子；3 broker 部署设 3 |
| `REDIS_SENTINEL_ADDRS` / `REDIS_MASTER_NAME` | 空 / `mymaster` | 设置后改用哨兵模式（忽略 `REDIS_ADDR`） |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | 空 | 设置后启用链路追踪（OTLP/HTTP，如 `http://jaeger:4318`）；采样用标准变量 `OTEL_TRACES_SAMPLER(_ARG)` |
| `HTTP_ADDR` / `MGMT_ADDR` | `:809x` / `:909x` | 管理端口提供 `/actuator/prometheus`、`/actuator/health` |
| `USER_SERVICE_URL` | `http://127.0.0.1:8091` | blog-service、im-service |
| `IM_MAX_MESSAGE_LEN` / `IM_HISTORY_LIMIT` / `IM_CONVERSATION_LIMIT` | `1000` / `20` / `50` | im-service：消息长度与分页 |
| `IM_WS_PING_SECONDS` / `IM_WS_READ_TIMEOUT_SECONDS` / `IM_WS_MAX_MESSAGE_BYTES` | `30` / `90` / `65536` | im-service：WebSocket 心跳与帧上限 |
| `IM_REALTIME_ENABLED` | `true` | im-service：关闭后只落库，不广播实时投递 |
| `IM_GROUP_MAX_MEMBERS` | `500` | im-service：群成员上限，需与数据库 CHECK 一致 |
| `IM_GROUP_READ_RECEIPT_VISIBILITY` | `own` | im-service：`own` 仅本人消息展示已读数量；`all` 所有消息展示数量（名单仍仅发送者/管理员可看） |

## 与 Java 版的差异

行为保持一致的部分由冒烟测试覆盖；布隆过滤器的哈希由单元测试对照 Java 算出的值逐位校验。有意的差异：

- **修复前端调用不到的接口**：前端用 `GET /follow/or/not/{id}` 和 `GET /follow/common/{id}`，Java 版分别映射成了 `PUT` 和 `GET /follow?id=`。Go 版两种写法都支持。
- **分页加了确定的排序**（`ORDER BY id`）：原来 MyBatis 分页不带 ORDER BY，PostgreSQL 下翻页顺序不稳定。
- **超时关单**用一条 `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING`，代替「先查再逐条条件更新」，一批一次往返。
- **秒杀批量落库**用 `COPY` 代替多值 INSERT。
- **Kafka 客户端**换成 kafka-go：`acks=all` + 手动提交位点 + 重试 / 死信语义保留；kafka-go 不支持幂等生产者（`enable.idempotence`），重复消息仍由订单主键幂等兜底。分区器是 key 哈希，但哈希函数与 Java 客户端不同，同一个 key 在新老版本里可能落到不同分区，**不要让新老版本同时消费同一主题**。
- **缓存内容格式**：Redis 里的店铺 / 热门笔记 JSON 由 Go 版重新写入，Java 版写入的旧格式解析失败时按未命中处理并覆盖，无需手动清缓存。
- **监控**：Prometheus job 名仍为 `hmdp-app`，`http_server_requests_seconds` 与原指标同名，按 `application` 标签区分服务。原告警规则里 `hikaricp_*`、`jvm_*` 两条在 Go 版没有数据，不会触发，可以删除或换成 `go_memstats_*`。
- **链路追踪**：Java 版的 SkyWalking agent 换成 OpenTelemetry（`pkg/telemetry`）→ Jaeger，HTTP / pgx / go-redis / 服务间调用 / Kafka 消息头全链路传播，见 [docs/high-availability.md](../docs/high-availability.md)。
- **存储层高可用**：Redis 哨兵、PG 多主机 DSN（`target_session_attrs=read-write`）、Kafka 副本因子均由环境变量开启，默认仍是单节点；编排见 `deploy/docker-compose.ha.yml`。
- **新增 im-service**：Java 版没有私信/群聊功能。Go 版补上前端「消息」入口：WebSocket 实时、离线消息、未读、多端已读同步，以及 500 人群聊与群消息已读人数/名单，详见 [docs/im.md](../docs/im.md) 与 [plan/im-group-plan.md](../plan/im-group-plan.md)。
- **未迁移**：秒杀库存对账采样（`SeckillStockGapSampler`）。
