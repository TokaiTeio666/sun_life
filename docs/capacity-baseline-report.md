# 容量基线报告（Java + MySQL 历史版）

> **当前版本的基线见 [capacity-baseline-go.md](capacity-baseline-go.md)**（Go 微服务 + PostgreSQL 16，2026-12-08 实测）。
> 本文的绝对数字、JFR 证据和连接池结论仍可用于理解设计取舍，但工具链（MySQL / sysbench / Hikari / JFR）已随 Java 版删除。

> 状态：**本机受控基线**（2026-11-24）。压测客户端与整套服务跑在同一台开发机上，
> 所有绝对数字只代表这台机器的**下限**，不能当作云端或线上容量承诺。
> 扩展效率（第 3 步）在同机上没有意义，未测；分机基线有条件时按 [bench-deploy.md](bench-deploy.md) 补。
> 对应 [phase3-architecture-plan.md](../plan/phase3-architecture-plan.md) 3-1.4；测法与工具见 [../perf/baseline/README.md](../perf/baseline/README.md)。
>
> **注意**：本报告全部数据在 **Java（Spring Boot）+ MySQL 8** 上测得，之后后端已用 Go 重写、数据库已迁移到 PostgreSQL 16（见 [behavior-changes.md](behavior-changes.md)）。
> 数据库相关的数字（组件单测、热点行扣库存、MySQL CPU / 行锁）需要在 PG 上重新测量；文中的 `migration_v2.sql`、`mysql:3306`、sysbench 等均为当时的工具与环境。
>
> **第 9 节是当晚的追加压测**：定位并修复了 Redis 连接池风暴，**9.4 节才是当时代码的拐点**；
> 第 2–3 节保留修复前的数据用于对照。稳定性/故障演练见 [stability-drills.md](stability-drills.md)。

## 1. 环境与口径

| 项 | 值 |
| --- | --- |
| 日期 / 版本 | 2026-11-24；master `89f3ab2` + 本机基线相关改动（见第 8 节） |
| 被测机 | Intel i7-14700HX（20 核 / 28 线程），31.7 GB，YMTC 1 TB NVMe SSD，Windows 11 Pro |
| 压测机 | **与被测机分开：否**。服务跑在 WSL2（16 vCPU / 20 GB），JMeter 5.6.3 跑在 Windows 宿主 |
| 部署 | app 1 副本；`-Xms2g -Xmx4g`；`DB_POOL_MAX=30`；MySQL `max_connections=300`、buffer pool 4G、redo 1G |
| 数据量 | 10.0 万用户 / 1.0 万店铺 / 100.0 万订单 / 5.0 万笔记 / 30.0 万关注；库表 149 MB |
| SLO | 核心接口 P99 < 100 ms，错误率 < 0.1% |

口径限制（读数字前必看）：

- JMeter 和服务共享**同一颗物理 CPU**，只是把 WSL 限到 16 个 vCPU；并发越高，压测端和服务端互相抢得越厉害；
- 组件单测的压测客户端也以容器形式跑在同一台机器上（`component-bench.sh` 默认网络），组件数字同样是下限；
- Docker Desktop 的虚拟磁盘 fsync 明显慢于云 SSD，MySQL 热点行 UPDATE 受影响最大；
- 因此本报告只用于**同一环境下的横向对比、瓶颈排序和改造前后回归**，不用于容量规划。

## 2. 组件单测上限（第 1 步）

结果目录：

- Redis / Kafka：`perf/baseline/results/20261124-020058-component/component.md`
- MySQL：`perf/baseline/results/20261124-020454-component/component.md`（补索引后重跑，见第 8 节）

### Redis（`redis:6379`，n=200000，c=50，客户端同机）

| 命令 | ops/s | 平均 ms | P50 | P95 | P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET | 136,986 | 0.201 | 0.183 | 0.279 | 0.503 |
| HGETALL（登录态校验） | 135,410 | 0.199 | 0.191 | 0.279 | 0.447 |
| SISMEMBER（是否关注） | 139,082 | 0.198 | 0.183 | 0.327 | 0.543 |
| EVALSHA `seckill.lua`（单券） | 126,904 | 0.341 | 0.335 | 0.503 | 0.647 |
| EVALSHA 点赞 Lua | 127,959 | 0.339 | 0.327 | 0.527 | 0.711 |

### MySQL（`mysql:3306`，sysbench 执行真实业务 SQL，50 线程，每条 30s）

| SQL | 每秒执行 | 平均 ms | P95 ms | 说明 |
| --- | ---: | ---: | ---: | --- |
| 主键点查（店铺详情回源） | 202,186 | 0.25 | 0.64 | 数据 149 MB，全在 4G buffer pool |
| 热门笔记（`ORDER BY liked`） | 148,932 | 0.34 | 0.68 | 补 `idx_liked` 前只有 **799 /s**，全表 filesort |
| 超时关单扫描（`idx_status_ctime`） | 157,867 | 0.32 | 0.77 | 造数没有「未支付」订单，匹配 0 行，**不代表真实积压下**的成本 |
| 热点行扣库存 `stock-1` | 83 | 590.16 | 669.89 | 50 线程同一行，`Innodb_row_lock_current_waits=49`，平均等锁 658 ms |
| 热点行扣库存 `stock-24`（批量聚合） | 85 | 582.57 | 657.93 | 同样约 85 次 UPDATE/s，每次 24 单 ⇒ **约 2,040 单/s** |
| 多值 INSERT 24 行 | 1,436 | 34.79 | 61.08 | 约 34,500 行/s |

> 单条扣减的硬上限就是 83 单/s；批量聚合把同样次数 UPDATE 的落库能力放大到约 2,040 单/s。
> 这个绝对值受 Docker Desktop fsync 拖累，云端 SSD 会更高，但「单券 = 一行」的锁串行结论不变。

### Kafka（`kafka:9092`，KRaft 单节点，12 分区，200 B）

```
producer: 1,000,000 records sent, 552,486 records/s (105.4 MB/s), acks=all + 幂等, avg 205 ms, 99th 317 ms
consumer: 1,000,000 records in 0.72 s, 1,383,126 records/s
```

### 组件结论

- 读路径（Redis GET / MySQL 主键 / 热门笔记）都在十万级每秒，**远高于本次应用拐点**；
- 秒杀落库的瓶颈在**单券热点行的写**，不在 Kafka，也不在 Redis 的单 key Lua（12.7 万/s）；
- 索引是数量级因素：热门笔记缺 `idx_liked` 时只有 799 /s，补上后 148,932 /s（约 186 倍）。

## 3. 单实例拐点（第 2 步）

结果目录：

- 店铺详情：`perf/baseline/results/20261124-021518-knee-shop-detail-bench/summary.md`
- 混合场景：`perf/baseline/results/20261124-021923-knee-mixed-bench/summary.md`
- 秒杀：`perf/baseline/results/20261124-022236-knee-seckill-bench/summary.md`

### 3.1 店铺详情（`/shop/{id}`，1 万店铺，L1 缓存开启）

| 并发 | QPS | 平均 RT ms | P95 ms | P99 ms | 错误率 | QPS 增幅 | 判定 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 50 | 19,890 | 2.4 | 4 | 5 | 0.00% | — | ok |
| 100 | 23,642 | 4.1 | 6 | 8 | 0.00% | +19% | ok |
| 200 | 25,438 | 7.7 | 12 | 15 | 0.00% | +8% | ok |
| 400 | 25,217 | 15.6 | 33 | 172 | 0.00% | −1% | P99 > SLO |

**客户端观测拐点**：200 并发，25,438 QPS（P99 15 ms）；安全容量 15.3k–17.8k QPS。
**但 400 并发时服务端 P99 只有约 14 ms**（Prometheus 直方图），客户端 P99 172 ms —— 吞吐不再增长、服务端延迟没变，
说明这一级是**压测端先到顶**（同机 400 个 JMeter 线程 + Windows 调度），不是应用容量到顶。

### 3.2 混合场景（店铺 70% / 热门笔记 15% / Feed 10% / 秒杀 5%）

| 并发 | QPS | 平均 RT ms | P95 ms | P99 ms | 错误率 | QPS 增幅 | 判定 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 50 | 13,593 | 3.3 | 7 | 10 | 0.00% | — | ok |
| 100 | 14,977 | 6.1 | 16 | 23 | 0.00% | +10% | ok |
| 200 | 14,039 | 13.1 | 35 | 188 | 0.00% | −6% | P99 > SLO |

**拐点**：100 并发，14,977 QPS（P99 23 ms）；安全容量 9.0k–10.5k QPS。

200 并发时各接口：

| 接口 | QPS | P99 ms | 错误率 |
| --- | ---: | ---: | ---: |
| `GET /shop/{id}` | 9,829 | 21 | 0.00% |
| `GET /blog/hot` | 2,109 | **251** | 0.00% |
| `GET /blog/of/follow` | 1,406 | **335** | 0.00% |
| `POST /voucher-order/seckill/{id}` | 703 | 55 | 0.00% |

拖尾集中在热门笔记和关注 Feed，店铺详情与秒杀仍然很低；服务端 P99 约 116 ms，客户端 188 ms，**是应用侧的真实拖尾**，不是压测端。

### 3.3 秒杀（`/voucher-order/seckill/21`，2000 个模拟登录用户）

| 并发 | QPS | 平均 RT ms | P95 ms | P99 ms | 错误率 | QPS 增幅 | 判定 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100 | 17,361 | 5.6 | 9 | 12 | 0.00% | — | ok |
| 200 | 17,948 | 10.9 | 16 | 22 | 0.00% | +3% | 饱和（QPS 不再增长） |
| 400 | 18,806 | 21.0 | 72 | 259 | 0.00% | +5% | P99 > SLO |

**客户端观测拐点**：100 并发，17,361 QPS（P99 12 ms）；安全容量 10.4k–12.2k QPS。
400 并发时服务端 P99 约 33 ms、应用约 5.8 核、Redis 约 0.2 核、MySQL 0.03 核、Kafka lag 0，同样是压测端先到顶。

口径说明：token 文件只有 2000 个用户，每轮重置后最多 2000 单成功，之后全是「重复下单」快速路径。
所以这组数字测的是**请求侧（Lua + 售罄标记）**，不是在测消费端落库上限。

### 3.4 拐点时的资源

| 场景 | 并发 | QPS | 客户端 P99 | 服务端 P99 | app CPU（核） | Redis CPU | MySQL CPU | Kafka CPU | Hikari pending | Kafka lag | 判断 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 店铺详情 | 400 | 25,217 | 172 ms | ~14 ms | ~3.7 | 0.06 | 0.01 | 0.20 | 0 | — | 压测端先到顶；GC 开销 0.2%、最大暂停 11 ms、堆 170 MB/4G |
| 混合 | 200 | 14,039 | 188 ms | ~116 ms | ~6.6 | 0.52 | 0.59 | 0.26 | 0 | 0 | 应用侧拖尾（blog/feed），无共享组件饱和 |
| 秒杀 | 400 | 18,806 | 259 ms | ~33 ms | ~5.8 | ~0.2 | 0.03 | 0.21 | 0 | 0 | 压测端先到顶 |

### 3.5 秒杀端到端对账（最后一轮）

| 项 | 结果 |
| --- | --- |
| DB 订单 / 去重用户 | 2,000 / 2,000 |
| DB 库存 / Redis 库存 | 98,000 / 98,000 |
| Kafka 消费组 lag | 12 个分区全部 0 |
| `hmdp_seckill_orders_persisted_total`（本次所有轮次累计） | 6,985 |

一人一单、库存一致、异步消费不积压。

## 4. 扩展效率（第 3 步）

**未测**。同机上 `--scale app=N` 只是把同一组 16 个 vCPU 分给更多副本，测出来的「效率」反映的是 CPU 配额，不是架构扩展性。
分机基线按 [bench-deploy.md](bench-deploy.md) 部署后，用：

```bash
python perf/baseline/baseline.py scale --jmx perf/mixed-bench.jmx --token-file token.txt \
    --host <网关IP> --threads 1600 --replicas 1,2,4,8   # 压测机无法操作被测机 docker 时加 --manual-scale
```

这是进入 3-2 前**唯一还缺**的实测项。

## 5. 每请求的组件访问次数（容量模型输入）

从 `perf/baseline/results/local-metrics.csv`（[sample_metrics.py](../perf/baseline/sample_metrics.py) 每 5s 采样）按稳定级别折算：

| 场景 | Redis 命令 / 请求 | 说明 |
| --- | ---: | --- |
| 店铺详情（200 并发） | ~0.08 | L1 Caffeine 命中为主；1 万店铺 × 10s TTL，回源很少 |
| 混合（100 并发） | ~2.5 | 含秒杀 Lua 内部调用与登录 HGETALL 摊销 |
| 秒杀（200 并发） | ~4.1 | 1 次 `EVALSHA` + Lua 内 2–4 次 `redis.call`；订单号本地生成，0 次 `INCR` |

- `redis_commands_processed_total` 把 Lua 内部调用也算作命令，**不等于客户端往返次数**；
- 秒杀成功路径的客户端 Redis 往返是 **1 次**（登录本地缓存未命中时 +1 次 `HGETALL`），订单号走本地雪花；
- MySQL：店铺详情与秒杀请求路径基本 0 次（缓存命中 / 落库在消费端异步）；混合压测时 Hikari active 5–11、pending 0；
- Kafka：只有成功秒杀产生消息，本次每轮 ≤2000 条，远低于组件上限。

### 已记录的改造项对访问次数的影响（不依赖压测环境）

| 改造 | 接口 | 变化 |
| --- | --- | --- |
| B1 布隆过滤器 `BITFIELD` | 店铺详情 | Redis 8 → 2 |
| E4 登录态本地短缓存 | 全部带 token 请求 | Redis −1（`HGETALL`），每个 token 每副本每 15s 最多 1 次 |
| E5 多级缓存 | 店铺详情、商铺类型、热门笔记 | 本地命中时回源 0；每个 key 每副本每 10s 最多回 Redis 1 次 |
| E6 秒杀售罄本地标记 | 售罄后的秒杀 | Redis 2 → 0；每个券每副本每 5s 确认 1 次 |
| E7 订单号本地生成 | 秒杀 | 每单少 1 次 `INCR`；副本每 20s 续租 |
| E8 点赞数异步回写 | 点赞 | 请求内不再 UPDATE `tb_blog`，定时批量回写 |

## 6. 容量模型结论

**未计算**：缺少业务目标（DAU、人均请求、峰值系数、单券峰值）。容量模型工具已就绪：

```bash
cp perf/baseline/capacity-model.example.json perf/baseline/capacity-model.json
# 用本报告第 2、3 节填 capacity.*，用第 5 节填 interfaces.*
python perf/baseline/capacity_model.py perf/baseline/capacity-model.json --md
```

本机绝对 QPS 不能直接当线上容量；模型里的 `capacity.app_safe_qps` 应以**分机基线**为准。

## 7. 改造优先级（3-1.4 决策）

| 瓶颈（实测依据） | 对应改造项 | 批次 | 成本 | 风险 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| 单券热点行 UPDATE 83 次/s；批量聚合后约 2,040 单/s。目标单券峰值超过 2k/s 时才会撞上 | 库存分段 | D | 高 | 高 | **条件触发**，不是现在 |
| 单券 Lua 12.7 万/s；应用拐点时 Redis ≤0.52 核 | Redis Cluster | D | 高 | 高 | 暂缓 |
| 1 副本 25.4k（店铺）/ 15.0k（混合）/ 17.9k（秒杀）；拐点时无共享组件饱和 | 多副本 + 分机复测扩展效率 | 验证 | 低 | 低 | **先做** |
| 混合 200 并发：`/blog/hot` P99 251 ms、Feed 335 ms，服务端 P99 116 ms | 热门笔记/Feed 应用侧优化（先看 trace） | B | 低 | 低 | **先做** |
| MySQL / Redis / Kafka 各 1 节点；消息发送失败仍可能丢推送 | Outbox、3 broker、主从 | C | 中 | 中 | 与基线并行 |
| 旧数据卷缺索引；nginx/Tomcat keep-alive 默认值 | 已修复（第 8 节） | — | 低 | 低 | 已完成 |

**结论**：在本机测试区间内，第一个饱和的不是 Redis / MySQL / Kafka，而是**应用侧的处理与排队**；
秒杀真正的硬上限是单券热点行写（约 2k 单/s 批量聚合后），Redis 不是首要矛盾。
3-2 的默认顺序 B → C → D 与数据不冲突：先用低风险的 B 项削 blog/feed 拖尾，同时按 C 补可靠性；
D 的库存分段在目标单券峰值明确超过 2k/s 后再做。

**进入 3-2 的门槛**：已有一套可复现的本机基线；**分机扩展效率仍缺**。建议至少用按量付费几小时补一次 scale 测试，
再决定多副本的线性度。

## 8. 结果文件与本次修掉的问题

| 内容 | 路径 |
| --- | --- |
| 组件单测（Redis / Kafka） | `perf/baseline/results/20261124-020058-component/component.md` |
| 组件单测（MySQL，补索引后） | `perf/baseline/results/20261124-020454-component/component.md` |
| 店铺详情拐点 | `perf/baseline/results/20261124-021518-knee-shop-detail-bench/summary.md` |
| 混合场景拐点 | `perf/baseline/results/20261124-021923-knee-mixed-bench/summary.md` |
| 秒杀拐点 | `perf/baseline/results/20261124-022236-knee-seckill-bench/summary.md` |
| 指标采样（CSV + PromQL） | `perf/baseline/results/local-metrics.csv`、`local-metrics.promql` |
| 本机部署参数 | `deploy/bench.local.env.example`、[bench-deploy.md](bench-deploy.md)「本机基线」 |

本次暴露并修掉的两个非基线问题：

1. **旧数据卷没有执行 `migration_v2.sql`**：`tb_blog` / `tb_follow` / `tb_voucher_order` 只有主键，
   热门笔记退化成全表 filesort（799 /s），关注表还因为缺 `uk_user_follow` 插入了 830 条重复行。
   已补索引并清理重复行；`seed_data.py` 现在会在造数前检查所需索引，缺失时直接报错并给出迁移命令。
2. **nginx 1.18 的 `keepalive_requests` 默认是 100**（1.19 才改成 1000），Tomcat 默认也是 100：
   20k QPS 下大约每 5 ms 就重建一条连接，30 秒堆出约 6k 条连接 / 8874 个 TIME_WAIT，
   200 并发出现 1.33% 的 `BindException`。把两者都调到 100,000 后重跑，才得到第 3 节能用的拐点。

## 9. 追加压测：拖尾定位与 Redis 连接池修复（2026-11-24 晚）

### 9.1 现象

按（当时的）混合场景拆分单接口后，问题暴露得很明显：

| 场景（100 并发） | QPS | P99 | 应用 CPU | Redis / MySQL CPU |
| --- | ---: | ---: | ---: | ---: |
| `/blog/hot` 单独 | 5,824–5,883 | 143–159 ms | ~10 核 | Redis 0.4 / MySQL ~0 |
| `/blog/of/follow` 单独 | 3,325–4,086 | 95–156 ms | ~10 核 | Redis 0.5 / MySQL ~1 |

应用 CPU 被打满，但 Redis 和 MySQL 都很闲；混合场景 200 并发时
`/blog/hot` P99 251 ms、`/blog/of/follow` 335 ms（服务端直方图也高，不是压测端）。

### 9.2 定位（JFR + Redis 指标）

对修复前的两个单接口压测做 JFR（139 秒，`settings=profile`）：

| 证据 | 数字 |
| --- | --- |
| Lettuce 连接创建事件 | **99,711 次 / 139s**（约 717/s） |
| Redis `total_connections_received` 速率 | **564/s**，但 `connected_clients` 只有 54 |
| `GenericObjectPool.create()` 监视器竞争 | 约 8,500 次，平均等锁 24.7 ms，最大 136 ms |
| 分配热点 | `byte[]` / `Object[]` / `ArrayList` 合计约 56%（含 Jackson 序列化与 MyBatis 映射）；Hutool `TableMap`/`AnnotationUtil`/`CombinationAnnotationElement` 合计 16.6%；虚拟线程 `StackChunk` 2.2% |
| GC / 虚拟线程 | GC 开销 0.2%、最大暂停 31 ms；无 pinned virtual threads |

根因：`spring.data.redis.lettuce.pool.max-idle: 20` 小于 `max-active: 50`。
commons-pool2 在**归还连接时如果空闲数已达 `max-idle`，会直接销毁连接**；高并发下变成
「借出 → 归还即销毁 → 下次再创建」，所有借还线程都串行在 `GenericObjectPool.create()` 的锁上。

### 9.3 修复与 A/B

```yaml
spring.data.redis.lettuce.pool:
  max-active: 50
  max-idle: 50      # 之前是 20
  min-idle: 10      # 之前是 5
```

| 场景 | 修复前 | 修复后 | 变化 |
| --- | ---: | ---: | ---: |
| `/blog/hot` 100 并发 | 5,824–5,883 QPS / P99 143–159 ms | **11,850 QPS / P99 18 ms** | QPS ×2，P99 −88% |
| `/blog/of/follow` 100 并发 | 3,325–4,086 QPS / P99 95–156 ms | **7,547 QPS / P99 28 ms** | QPS ×1.8–2.3 |
| 混合 200 并发 | 14,039 QPS / P99 188 ms | **16,651 QPS / P99 40 ms** | P99 −79% |
| Redis 新建连接 | 约 22,560 条 / 40s | **55 条（hot）/ 15 条（feed）/ 40s** | ≈99.8% 下降 |

结果目录：`perf/baseline/results/20261124-224913-*`（修复前 hot）、`20261124-225034-*`（修复前 feed）、
`20261124-225950-*`（修复后 hot）、`20261124-230041-*`（修复后 feed）。

### 9.4 修复后的拐点（当前代码）

| 场景 | 各级结果（并发 / QPS / P99） | 拐点 | 安全容量 |
| --- | --- | ---: | ---: |
| 店铺详情 | 100 / 22,899 / 10 ms；200 / 24,260 / 20 ms；400 / 23,995 / 152 ms（客户端） | 200 / 24,260 | 14.6k–17.0k |
| 混合场景 | 50 / 13,697 / 10 ms；100 / 16,460 / 18 ms；200 / 16,651 / 40 ms；400 / 17,156 / 106 ms | 100 / 16,460（200 起 QPS 不再增长） | 9.9k–11.5k |
| 秒杀 | 100 / 14,267 / 12 ms；200 / 14,999 / 21 ms；400 / 15,317 / 51 ms；800 / 14,873 / 1,313 ms + 4.04% 502 | 200 / 14,999 | 9.0k–10.5k |

结果目录：`20261124-230149-knee-shop-detail-bench`、`20261124-230441-knee-mixed-bench`、`20261124-230826-knee-seckill-bench`。

- 店铺详情基本不受连接池影响（走本地一级缓存），数字与修复前同量级；
- 混合场景的 QPS 在 200 并发后不再增长：**Hikari pending 最高 21**，而 MySQL CPU < 1 核——
  瓶颈变成 `DB_POOL_MAX=30` 的连接池，而不是数据库本身；
- 秒杀 800 并发的 4% 错误全部是 nginx 上游 `connect() failed (99: Address not available)`
  （网关侧临时端口耗尽），应用日志无异常；把 `upstream keepalive 64` 调大或加副本可继续往上压。

### 9.5 下一步

| 优先级 | 项 | 依据 |
| --- | --- | --- |
| 1 | ~~验证 `DB_POOL_MAX=60`~~ **已验证：pending 消失，但 QPS 只多约 3%、400 并发 P99 不变（见 9.7）** | 混合 200 并发 Hikari pending 21 |
| 2 | 去掉 `BeanUtil.copyProperties`：热门笔记/Feed 每次请求复制 5 个 Blog，Hutool 注解反射占分配约 16.6% | JFR |
| 3 | 列表接口用轻量 DTO（不带 `content`）或缓存序列化结果：hot 响应平均 9 KB、feed 3.7 KB | JMeter `bytes`，JFR 分配 |
| 4 | nginx `upstream keepalive` 从 64 调大，或直接加副本 | 800 并发 `EADDRNOTAVAIL` |
| 5 | Outbox / AOF 等可靠性项 | [stability-drills.md](stability-drills.md) |

### 9.6 结论

修复前混合场景的 188 ms 拖尾**主要不是业务逻辑慢，而是 Redis 连接池风暴**；修复后 200 并发 P99 降到 40 ms。
Redis 连接池的经验规则：**`max-idle` 必须等于 `max-active`**，否则高并发下连接会被反复销毁重建。
当前代码的第一个瓶颈已经转移到 MySQL 连接池和应用侧的对象分配/序列化；稳定性与故障演练见
[stability-drills.md](stability-drills.md)。

### 9.7 补测：DB 连接池 30 → 60（2026-11-25）

混合场景 200 并发时 Hikari pending 最高 21，怀疑 `DB_POOL_MAX=30` 是硬瓶颈。保持其它参数不变，
仅把它提到 60（MySQL `max_connections=300`，1 副本），用同一混合拐点重跑：

| 并发 | `DB_POOL_MAX=30` | `DB_POOL_MAX=60` | 变化 |
| ---: | ---: | ---: | ---: |
| 50 | 13,697 QPS / P99 10 ms | 14,386 / 8 ms | +5.0% / −2 ms |
| 100 | 16,460 / 18 ms | 16,898 / 21 ms | +2.7% / +3 ms |
| 200 | 16,651 / 40 ms（pending 21） | 17,089 / 38 ms（pending 0） | +2.6% / −2 ms |
| 400 | 17,156 / 106 ms（pending 21） | 17,272 / 103 ms（起压瞬间 pending 15–24） | +0.7% / −3 ms |

- 稳态 pending 确实消失了，但吞吐只有 0.7%–5% 的提升，**400 并发 P99 仍是 103 ms（>100 ms SLO），拐点没有右移**；
- 说明 pending 是「突发借还」的表现，不是真正的硬上限；400 并发时 MySQL 仍只有约 1 核、行锁约 5 次/s，
  下一层更可能在应用侧的分配/序列化（见 9.5 第 2、3 项），而不是连接数；
- **结论：保持 `DB_POOL_MAX=30` 作为默认**（`副本数 × 30 < max_connections` 更容易满足），
  60 只作为低副本数下的余量；不要把它当扩容手段。

结果目录：`perf/baseline/results/20261125-011325-knee-mixed-bench/summary.md`、
`perf/baseline/results/dbpool60-metrics.csv`。
