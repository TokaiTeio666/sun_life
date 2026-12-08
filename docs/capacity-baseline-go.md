# Go 微服务本机容量基线（2026-12-08）

> 状态：**本机受控基线**。压测客户端与整套服务跑在同一台开发机上，所有绝对数字只代表这台机器的
> **下限**，不能当作云端或线上容量承诺；扩展效率（第 3 步 `--scale`）在同机上没有意义，未测。
> 历史 Java + MySQL 基线见 [capacity-baseline-report.md](capacity-baseline-report.md)。
> 测法与工具见 [../perf/baseline/README.md](../perf/baseline/README.md)。

## 1. 环境与口径

| 项 | 值 |
| --- | --- |
| 日期 / 代码 | 2026-12-08 00:21–01:04；`feat/go-microservices` @ `08a9b1b` |
| 被测机 | Intel i7-14700HX（20 核 / 28 线程），31.7 GB，Windows 11 Pro；Docker Desktop（WSL2）限 16 vCPU / 20 GB |
| 压测机 | **与被测机分开：否**。JMeter 5.6.3（JDK 21）跑在 Windows 宿主，服务跑在 WSL2 容器 |
| 部署 | 4 个 Go 服务（user / shop / blog / seckill）各 1 副本 + nginx 网关；`DB_POOL_MAX=30`；PostgreSQL 16.4 `shared_buffers=4GB`、`max_connections=300`；Redis 7.2；Kafka 3.7.0（KRaft 单节点）；Prometheus / Grafana / exporter / cAdvisor 同机 |
| 数据量 | 10.0 万用户 / 1.0 万店铺 / 2.0 万优惠券 / 5.0 万笔记 / 30.0 万关注 / 100.0 万订单；库表 **288 MB**；2000 个登录 token |
| 压测入口 | `http://127.0.0.1:8081`（nginx 直连 API 入口，不限流；8080 的前端入口对秒杀按 IP 限流 20r/s，不用于压测） |
| 每级时长 | 60s，级间冷却 10s；店铺/秒杀 1s ramp-up、混合 5s（JMX 默认）；共两轮（第二轮用于复核并继续加压） |
| SLO | 核心接口 P99 < 100 ms，错误率 < 0.1% |

口径限制（读数字前必看）：

- JMeter 与服务共享**同一颗物理 CPU**，只是把 WSL 限到 16 个 vCPU；并发越高，压测端、网关与服务端互相抢得越厉害；
- 组件单测的客户端也以容器形式跑在同一台机器上，组件数字同样是下限；
- 两轮之间有明显抖动（秒杀 200 并发：第 1 轮 P99 76 ms、第 2 轮 19 ms），因此表中同时保留两轮结果，
  **不要对单次数字做精确到个位数的比较**；
- **P99 口径**：表内 QPS / P95 / P99 / 错误率由原始 JTL 逐样本重算；`summary.md` 里的 `pct3ResTime`
  是 JMeter HTML 报告的聚合值，两者算法不同（例如店铺 200 并发：21 vs 32 ms），SLO 判定以 JTL 为准；
- 本报告只用于**同一环境下的横向对比、瓶颈排序和改造前后回归**，不用于容量规划。

## 2. 组件单测上限

结果目录：`perf/baseline/results/20261208-002224-component/component.md`

### Redis（`redis:6379`，n=200000，c=50，客户端同机）

| 命令 | ops/s | 平均 ms | P50 | P95 | P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET | 131,926 | 0.210 | 0.191 | 0.319 | 0.575 |
| HGETALL（登录态校验） | 123,381 | 0.226 | 0.199 | 0.375 | 0.679 |
| SISMEMBER（是否关注） | 133,869 | 0.207 | 0.191 | 0.327 | 0.591 |
| EVALSHA `seckill.lua`（单券） | 118,765 | 0.363 | 0.343 | 0.543 | 0.799 |
| EVALSHA 点赞 Lua | 122,850 | 0.352 | 0.343 | 0.527 | 0.703 |

### PostgreSQL（pgbench 执行业务真实 SQL，50 线程，每条 30s）

| SQL | 每秒执行 | 平均 ms | P95 ms | 说明 |
| --- | ---: | ---: | ---: | --- |
| 主键点查（店铺详情回源） | 309,545 | 0.162 | 0.346 | 288 MB 数据，大部分在 4 GB shared_buffers |
| 热门笔记（`ORDER BY liked`） | 255,482 | 0.196 | 0.411 | `idx_liked` 命中 |
| 超时关单扫描（部分索引 `WHERE status = 1`） | 316,380 | 0.158 | 0.341 | 造数没有「未支付」订单，匹配 0 行，不代表真实积压成本 |
| 热点行扣库存 `stock = stock - 1` | 334 | 149.657 | 386.041 | 50 线程同一行，行锁串行 |
| 热点行扣库存 `stock = stock - 24`（批量聚合） | 321 | 155.526 | 393.258 | 同样约 320 次 UPDATE/s，每次 24 单 ⇒ **约 7,700 单/s** |
| 多值 INSERT 24 行 | 6,551 | 7.632 | 11.952 | 约 157,000 行/s |

> PostgreSQL 的行锁实现比 MySQL InnoDB 轻：单条扣减从 Java + MySQL 时期的 **83 单/s** 提升到 **334 单/s**（约 4 倍），
> 批量聚合后可到约 **7,700 单/s**。单券「一行」的写串行结论不变，但触发库存分段的门槛明显更高了。

### Kafka（KRaft 单节点，12 分区，100 万条 × 200 B）

```
producer: 1,000,000 records sent, 592,417 records/s (112.99 MB/s), acks=all + 幂等,
          avg 195 ms, P95 255 ms, P99 264 ms
consumer: 1,000,000 records, 1,443,001 records/s
```

### 组件结论

- 读路径（Redis GET/HGETALL、PostgreSQL 主键点查/热门笔记）都在十万级每秒，**远高于本次应用拐点**；
- 秒杀落库的硬上限仍是单券热点行写，但 PostgreSQL 上单条 334 次/s、批量聚合约 7.7k 单/s，比 MySQL 版宽裕约 4 倍；
- Kafka 生产 59 万条/s、消费 144 万条/s，远高于 2000 token 能产生的秒杀消息量。

## 3. 单实例拐点

两轮结果目录：

| 轮次 | 店铺详情 | 秒杀 | 混合场景 |
| --- | --- | --- | --- |
| 第 1 轮 | `20261208-002615-knee-shop-detail-bench` | `20261208-003239-knee-seckill-bench` | `20261208-003736-knee-mixed-bench` |
| 第 2 轮（从 200 并发起复核，继续加压） | `20261208-005220-knee-shop-detail-bench` | `20261208-005539-knee-seckill-bench` | `20261208-005852-knee-mixed-bench` |

第 1 轮店铺详情的 50 / 100 并发受**并发数本身限制**（QPS ≈ 并发 ÷ RT，见各档平均值），
200 并发才把吞吐拉满；因此第 2 轮直接从 200 并发开始复核。

### 3.1 店铺详情（`GET /shop/{id}`，1 万店铺，多级缓存开启）

| 并发 | 第 1 轮 QPS / P99 | 第 2 轮 QPS / P99 | 错误率 | 判定 |
| ---: | ---: | ---: | ---: | --- |
| 50 | 18,900 / 6 ms | — | 0.00% | 并发不足，未压满 |
| 100 | 19,324 / 14 ms | — | 0.00% | 并发不足，未压满 |
| 200 | **24,369 / 21 ms** | **23,907 / 21 ms** | 0.00% | **拐点** |
| 300 | — | 全量 20,153 / 191 ms；健康期 22,510 / 163 ms | 1.17% | 超 SLO |
| 400 | 全量 21,657 / 176 ms；健康期 24,899 / 126 ms | — | 1.58% | 超 SLO |

**拐点**：200 并发，约 **23.9k–24.4k QPS**（P99 21 ms）；安全容量（QPS × 60–70%）**14.3k–17.0k QPS**。

300 / 400 并发的错误**全部是 nginx 返回的 HTTP 502**（JTL 中 `responseCode=502`），集中在每级末尾：
300 并发最后约 8s 出现 14,069 个 502，400 并发最后约 10s 出现 20,554 个 502；在首个 502 之前为 0 错误。
上表的“健康期”即首个 502 之前的窗口，QPS 约 22.5k / 24.9k、P99 163 / 126 ms——**虽然吞吐更高，但 P99 已超过 SLO**，
所以拐点仍取 200，不能把末尾崩溃前的 QPS 当成稳定容量。

压测时查看 `docker logs hmdp-frontend`，502 对应的错误是
`connect() to <shop-service IP>:8092 failed (99: Address not available)`（该日志未随结果入库，容器已删除）。
这属于网关侧建连问题，不是 Go 服务的业务错误；但要注意 Go 的 `Recover` 分支会把 panic 以 HTTP 200 返回，
所以“应用 5xx = 0”不能完全排除内部错误，需结合日志/trace 确认。
300 并发时 shop-service 均值约 1.7 核（峰值 3.1 核），Redis 0.05 核、PostgreSQL 0.01 核，**应用远未到顶**。

### 3.2 秒杀（`POST /voucher-order/seckill/21`，2000 个模拟登录用户）

| 并发 | 第 1 轮 QPS / P99 | 第 2 轮 QPS / P99 | 错误率 | 判定 |
| ---: | ---: | ---: | ---: | --- |
| 100 | 20,315 / 11 ms | — | 0.00% | ok |
| 200 | 18,000 / 76 ms | **22,465 / 19 ms** | 0.00% | **拐点** |
| 400 | 17,975 / 166 ms | 全量 14,139 / 332 ms；健康期 21,386 / 195 ms | 0–7.85% | 超 SLO |

**拐点**：200 并发，两轮 QPS 为 **18.0k–22.5k**，P99 19–76 ms。
安全容量按较低一轮（18.0k）保守取 **10.8k–12.6k QPS**；第 2 轮（22.5k）对应 13.5k–15.7k。
第 1 轮 400 并发虽然 0 错误，但 P99 166 ms 已超 SLO；第 2 轮 400 并发的 7.85% 错误全部是 nginx 502，
集中在最后约 24s，健康期 P99 195 ms 同样超 SLO。

口径说明：token 文件只有 2000 个用户，每轮重置后成功下单数有上限，其余请求走「重复下单」快速路径；
这组数字测的是**请求侧（登录 + Lua 扣减 + 售罄标记）**，不是在测消费端落库上限。

### 3.3 混合场景（店铺 70% / 热门笔记 15% / 关注 Feed 10% / 秒杀 5%）

| 并发 | 第 1 轮 QPS / P99 | 第 2 轮 QPS / P99 | 错误率 | 判定 |
| ---: | ---: | ---: | ---: | --- |
| 50 | 14,170 / 9 ms | — | 0.00% | ok |
| 100 | 17,978 / 14 ms | — | 0.00% | ok |
| 200 | 20,934 / 28 ms | — | 0.00% | ok |
| 400 | 22,364 / 58 ms | **23,508 / 58 ms** | 0.00% | **拐点（保守）** |
| 600 | — | 23,797 / 88 ms | 0.00% | QPS 走平；Feed P99 116 ms |
| 800 | — | 24,057 / 143 ms | 0.00% | 超 SLO |

**结论**：QPS 在 **400 并发左右走平**（23.5k → 24.1k，+2%），继续加并发只会抬高尾延迟。
按「所有接口 P99 都 ≤ 100 ms」的保守口径，**拐点取 400 并发、23,508 QPS（P99 58 ms）**；
若只看整体 P99，600 并发（23,797 / 88 ms）也达标，但关注 Feed 已到 116 ms。
安全容量（23,508 QPS × 60–70%）**14.1k–16.5k QPS**。

600 / 800 并发的分接口 P99（原始 JTL）：

| 接口 | 400 并发 | 600 并发 | 800 并发 |
| --- | ---: | ---: | ---: |
| `GET /shop/{id}` | 50 ms | 80 ms | 140 ms |
| `GET /blog/hot` | 59 ms | 83 ms | 116 ms |
| `GET /blog/of/follow` | 74 ms | **116 ms** | 164 ms |
| `POST /voucher-order/seckill/{id}` | 37 ms | 54 ms | 109 ms |

拖尾从店铺/Feed 开始，但应用 CPU 仍然很低（见 3.4），说明是网关/客户端的排队，不是应用逻辑变慢。

### 3.4 拐点时的资源（Prometheus / cAdvisor，5s 采样，均值（峰值））

| 场景 | 并发 | QPS | 应用 CPU（4 服务合计） | nginx CPU | Redis CPU | PostgreSQL CPU | Kafka CPU | DB 并发闸拒绝 | Kafka lag |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 店铺详情 | 200 | ~23.9k | 1.4（3.4）核 | 1.9（2.5）核 | 0.04（0.12） | 0.01（0.03） | 0.21（0.50） | 0 | 0 |
| 秒杀 | 200 | ~22.5k | 2.1（3.8）核 | 1.5（2.1）核 | 0.35（0.67） | 0.01（0.03） | 0.03（0.38） | 0 | 0 |
| 混合 | 400 | ~23.5k | 2.3（4.7）核 | 1.7（2.6）核 | 0.17（0.46） | 0.03（0.14） | 0.24（0.43） | 0 | 0 |
| 混合 | 800 | ~24.1k | 1.3（4.6）核 | 1.8（3.1）核 | 0.19（0.46） | 0.02（0.08） | 0.27（0.45） | 0 | 0.4（1） |

> 资源列是压测窗口内的均值，括号内为 5s 采样的峰值；`rate[30s]` 在级间切换处会有空档，峰值不代表持续占用。
> 两轮 CSV 生成时采样脚本还没有 nginx 列，nginx CPU 由 Prometheus 保留数据按相同时间窗补采：
> `perf/baseline/results/go-baseline-nginx-cpu.csv`。混合 800 的 Kafka lag 均值为 0.4 条、峰值 1 条，
> 是单条消息的瞬时积压，不是积压问题。

- 16 vCPU 的机器上，**应用、Redis、PostgreSQL、Kafka 都没有饱和**：应用与 nginx 的均值都在 1.3–2.3 核，
  峰值 2–5 核（nginx 最高约 3.1 核、应用最高约 4.7 核）；Redis ≤0.7 核、PostgreSQL ≤0.14 核、
  Kafka ≤0.5 核，DB 并发闸 0 拒绝；
- 400 并发之后的瓶颈是**网关/压测端的连接能力**，不是业务服务：所有失败都是 nginx 502，应用 HTTP 5xx 为 0
  （但 `Recover` 会把 panic 记日志后返回 200，需结合日志/trace 才能断言零内部错误）；
- 不能把 Go 的 502 与 Java 时期的 `EADDRNOTAVAIL` 直接横比：Java 店铺详情 400 并发以约 24k QPS 跑完且 0 错误，
  Go 300 并发在健康期约 22.5k QPS，约 52s 后才开始出现 502——触发条件是**累计的连接 churn**，
  不是某个固定的 QPS 阈值；测试时长会直接影响是否出现失败。

### 3.5 每请求的组件访问次数

| 场景 | Redis 命令 / 请求 | 说明 |
| --- | ---: | --- |
| 店铺详情（200 并发） | ~0.08 | 多级缓存本地命中为主，1 万店铺 × 10s TTL，回源很少 |
| 混合（400 并发） | ~2.6 | 含秒杀 Lua 内部调用与登录态摊销 |
| 秒杀（200 并发） | ~4.8 | 1 次 `EVALSHA` + Lua 内 2–4 次 `redis.call`；订单号本地生成，0 次 `INCR` |

- 店铺详情与秒杀请求路径基本 0 次 PostgreSQL 查询（缓存命中 / 落库在消费端异步），PG CPU 均值 ≤0.05 核（峰值 0.14）；
- Kafka 只有成功秒杀产生消息，远低于组件上限；采样期间消费 lag 接近 0，第 1 轮最终对账 12 个分区均为 0
  （第 2 轮未复核，见 3.6）。

### 3.6 一致性核对（最后一轮混合 800 并发后）

核对输出已存档：[`perf/baseline/results/20261208-005852-knee-mixed-bench/consistency.md`](../perf/baseline/results/20261208-005852-knee-mixed-bench/consistency.md)。

| 项 | 结果 |
| --- | --- |
| DB 订单 / 去重用户 | 733 / 733 |
| DB 库存 / Redis 库存 | 99,267 / 99,267 |

一人一单、库存一致。其他 token 的秒杀请求走「重复下单」快速路径（HTTP 200，业务失败），
因此接口错误率不能直接当业务成功率看。

Kafka 消费组 lag 只在第 1 轮混合 400 并发后核对（12 个分区全部 0）；第 2 轮结束后 Kafka 已停止，
重新启动后消费组不可查，因此第 2 轮未复核 lag（采样期间 lag 接近 0，见 3.5）。

## 4. 与 Java + MySQL 历史基线对比

同一台机器（i7-14700HX / 31.7 GB / WSL2 16 vCPU / 20 GB），但日期不同、数据库不同（MySQL 8 → PostgreSQL 16），
**不是严格的 A/B**，只能看量级和方向。

| 指标 | Java + MySQL（2026-11-24/25） | Go + PostgreSQL（2026-12-08） | 变化 |
| --- | ---: | ---: | --- |
| 混合场景拐点/平台 QPS | 16,460–17,272 | **23,508–24,057** | 拐点对拐点 +43%；平台对平台 +39% |
| 秒杀拐点 QPS | 14,999（200 并发） | 18,000–22,465（200 并发，两轮） | 约 +20%–50% |
| 店铺详情拐点 QPS | 24,260（200 并发） | 23,907–24,369（200 并发） | 基本持平（受网关上限限制） |
| 混合拐点时应用 CPU | 约 6.6 核 | 约 2.3 核（峰值 4.7） | QPS/核 明显提升 |
| 单券热点行扣减 | 83 单/s | **334 单/s** | 约 4 倍 |
| 批量聚合 24 单 | 约 2,040 单/s | **约 7,700 单/s** | 约 3.8 倍 |
| Redis 单券 Lua | 126,904 ops/s | 118,765 ops/s | 同一量级 |
| Kafka 生产 / 消费 | 552k / 1,383k 条/s | 592k / 1,443k 条/s | +7% / +4% |

- Go 版最大的收益在**应用侧 CPU 效率和秒杀吞吐**；店铺详情已经撞到网关/压测端上限，应用侧提升被掩盖；
- PostgreSQL 的热点行更新比 MySQL 轻，库存分段的触发门槛从「约 2k 单/s」提高到「约 7.7k 单/s」；
- Java 时期的 Redis 连接池风暴（`max-idle` < `max-active`）在 Go 版不存在：go-redis 不限制空闲连接数，
  本次 Redis CPU（均值 ≤0.35 核、峰值 ≤0.7 核）与 Lua 延迟（P99 < 0.8 ms）均正常；
- **网关配置值得单独检查**：`deploy/frontend/proxy_common.inc` 使用变量 `proxy_pass http://$hmdp_backend`。
  nginx 只有在 `proxy_pass` 直接引用 `upstream` 名时才复用 `keepalive` 连接池；用变量时通常每个请求重新建连，
  这让 `upstream ... keepalive 64` 可能实际未生效。该假设与「运行约 50s 后集中出现 502」的形态一致，
  但需要改成静态的 `location → upstream` 路由后复测确认。

## 5. 结论与下一步

1. **单实例安全容量（本机下限）**：店铺详情 14.3k–17.0k QPS、秒杀 10.8k–12.6k QPS（保守取第 1 轮 18.0k；
   第 2 轮 22.5k 对应 13.5k–15.7k）、混合 14.1k–16.5k QPS。线上容量以分机基线为准，
   本机数字只用于回归和瓶颈排序。
2. **第一个饱和的不是应用或中间件**：拐点时应用合计均值 1.3–2.3 核（峰值 3–5 核）、nginx 均值 1.5–1.9 核（峰值 3.1）、Redis 均值 ≤0.35 核
   （峰值 0.67）、PostgreSQL ≤0.14 核、Kafka ≤0.5 核，DB 并发闸 0 拒绝；出现失败的是 **nginx 网关**。
   502 集中在每级末尾（店铺 300/400：最后 8–10s；秒杀 400：最后约 24s），说明是**累计的连接 churn**，
   不是某个固定 QPS 立刻打挂；健康期 P99 仍超 SLO，因此拐点判定不受影响，但聚合 QPS 会低估健康期吞吐。
3. **网关需要单独检查和扩容**：高 QPS 单接口压测时，网关比业务服务更早出问题。优先验证
   `proxy_common.inc` 的变量 `proxy_pass` 是否让 `upstream keepalive` 失效（改成静态 `location → upstream` 路由），
   其次才是网关多副本 / host 网络 / `worker_connections`；或把压测入口直接指向 service 以排除网关变量。
4. **秒杀落库仍是单券热点行**：PostgreSQL 上批量聚合约 7.7k 单/s；单券目标峰值超过这个量级再做库存分段。
5. **待补**：
   - 分机基线（压测机与被测机分离）和 `--scale` 扩展效率——这是唯一还缺的实测项；
   - 店铺详情缓存 A/B（`HMDP_CACHE_ENABLED=false`）在 Go 版上重测；
   - 更长稳态压测（120s+）复核 502 出现时间，以及网关静态 upstream 路由 / 多副本对 502 的改善；
   - 用 trace 或服务日志确认 `Recover` 未把 panic 记成 HTTP 200（本次只看了 5xx 指标，未见错误日志）。

## 6. 结果文件与复现

| 内容 | 路径 |
| --- | --- |
| 组件单测 | `perf/baseline/results/20261208-002224-component/component.md` |
| 第 1 轮店铺 / 秒杀 / 混合 | `perf/baseline/results/20261208-002615-*`、`20261208-003239-*`、`20261208-003736-*` |
| 第 2 轮店铺 / 秒杀 / 混合 | `perf/baseline/results/20261208-005220-*`、`20261208-005539-*`、`20261208-005852-*` |
| 指标采样（两轮） | `perf/baseline/results/go-baseline-20261208-002149-metrics.csv`、`go-baseline-round2-20261208-005220-metrics.csv` |
| nginx CPU 补采（Prometheus 保留数据） | `perf/baseline/results/go-baseline-nginx-cpu.csv` |
| 混合 800 并发后一致性核对 | `perf/baseline/results/20261208-005852-knee-mixed-bench/consistency.md` |

> 各结果目录的 `summary.md` / `results.json` 由 `baseline.py` 从 JMeter HTML 报告的 `statistics.json` 生成，
> 其中 P99 与原始 JTL 逐样本重算值有差异（见第 1 节口径）；本报告的 SLO 判定与表格使用 JTL 值。

复现（本机，Git Bash / PowerShell 均可；JMeter 需 JDK 21）：

```bash
# 1. 启动（PostgreSQL 4GB shared_buffers、Redis 宿主端口 6381）
docker compose --env-file deploy/bench.local.env \
  -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml --profile resources up -d --build

# 2. 造数（10 万用户 / 1 万店铺 / 100 万订单，2000 token）
python perf/baseline/seed_data.py --users 100000 --shops 10000 --orders 1000000 \
  --feed-users 10000 --tokens 2000

# 3. 重启 4 个服务让布隆过滤器预热
docker compose --env-file deploy/bench.local.env -f deploy/docker-compose.yml \
  restart shop-service user-service blog-service seckill-service frontend

# 4. 组件单测
bash perf/baseline/component-bench.sh redis pg kafka

# 5. 拐点（另开终端跑指标采样）
python perf/baseline/sample_metrics.py --duration 1800 --out perf/baseline/results/metrics.csv
python perf/baseline/baseline.py knee --jmx perf/shop-detail-bench.jmx \
  --threads 200,300,400 --duration 60 --prop SHOP_MAX=10000
python perf/baseline/baseline.py knee --jmx perf/seckill-bench.jmx \
  --token-file token.txt --threads 200,400 --duration 60 \
  --before-each "bash perf/baseline/reset-seckill.sh"
python perf/baseline/baseline.py knee --jmx perf/mixed-bench.jmx \
  --token-file token.txt --threads 400,600,800 --duration 60 --prop SHOP_MAX=10000 \
  --before-each "bash perf/baseline/reset-seckill.sh"
```
