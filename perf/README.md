# 压测复现指南

本文记录 `perf/` 下两组压测的完整步骤与口径。所有数字均来自本机实跑，
环境为 Windows 11 + Docker Desktop（应用 / Redis 7 / Kafka 同机）。
> **数据库说明**：下文的实测数字（秒杀 QPS、缓存 A/B）是在 MySQL 8 上测的，项目已整体迁移到 PostgreSQL 16，
> 数字未在 PostgreSQL 上重测，仅作历史参考；命令已全部换成 PostgreSQL 版本。

> 这些是**整机上限**（压测机与所有组件同机），不能当作应用或单个组件的容量。
> 阶段 3 的容量基线（压测机分离、组件单测、拐点、扩展效率、混合场景）见 [baseline/README.md](baseline/README.md)。
> JMX 均支持 `-JSERVER_HOST`（默认 127.0.0.1）与 `-JDURATION`（秒）。

## 0. 前置

```powershell
# 启动整套服务（首次会自动建库）
docker compose -f deploy/docker-compose.yml up -d --build
```

如果宿主机 8081 被占用（Windows 端口保留范围也会导致绑定失败），可换宿主端口：

```powershell
$env:APP_PORT='18081'
docker compose -f deploy/docker-compose.yml up -d
# 下文 JMeter 的 -JSERVER_PORT 也要改成 18081
```

## 1. 准备压测数据

```powershell
# 秒杀券 id=21，库存 100000（幂等）
docker exec -i -e PGPASSWORD=123456 hmdp-postgres psql -v ON_ERROR_STOP=1 -U postgres -d hmdp < perf/bench-voucher.sql

# 应用不会重新预热已存在的 key，手动同步 Redis 库存
docker exec hmdp-redis redis-cli SET seckill:stock:21 100000
docker exec hmdp-redis redis-cli DEL seckill:order:21

# 生成 1000 个登录 token：写入 Redis 并输出 token.txt
pwsh perf/gen_tokens.ps1 -Count 1000
```

每轮压测前重置：

```powershell
docker exec -e PGPASSWORD=123456 hmdp-postgres psql -U postgres -d hmdp -c "DELETE FROM tb_voucher_order WHERE voucher_id=21; UPDATE tb_seckill_voucher SET stock=100000 WHERE voucher_id=21;"
docker exec hmdp-redis redis-cli SET seckill:stock:21 100000
docker exec hmdp-redis redis-cli DEL seckill:order:21
# 活动时间缓存（seckill:time:21）在应用启动时预热；压测券在启动后才导入时删掉即可，key 不存在时 Lua 跳过时间校验
docker exec hmdp-redis redis-cli DEL seckill:time:21
```

## 2. 秒杀接口（Kafka 异步下单）

```powershell
jmeter -n -t perf/seckill-bench.jmx `
  -JTHREADS=500 `
  -JTOKEN_FILE=D:/work/sun_life/token.txt `
  -JSERVER_PORT=8081 `
  -l perf/500.jtl -e -o perf/report-500
```

- `THREADS` 可取 200 / 500 / 1000；
- 脚本会循环请求，1000 个 token 会被全部消费，因此每轮最终都是 1000 个用户各成功下单一次；
- 结果看 `perf/report-*/statistics.json` 的 `pct2ResTime`（P95）、`pct3ResTime`（P99）。

实测（2026-11-10）：

| 并发 | 请求数 | QPS | 平均 RT | P95 | P99 | 错误率 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 200 | 285,334 | 9,580 | 20.4 ms | 27 ms | 31 ms | 0% |
| 500 | 299,624 | 10,077 | 49.1 ms | 60 ms | 73 ms | 0.01% |
| 1000 | 292,060 | 9,791 | 100.7 ms | 113 ms | 117 ms | 0.31%（TCP 拒绝） |

每轮结束校验：

```powershell
docker exec -e PGPASSWORD=123456 hmdp-postgres psql -U postgres -d hmdp -c "SELECT COUNT(*) orders, COUNT(DISTINCT user_id) users FROM tb_voucher_order WHERE voucher_id=21; SELECT stock FROM tb_seckill_voucher WHERE voucher_id=21;"
docker exec hmdp-redis redis-cli GET seckill:stock:21
```

### 2.1 死信链路验证

发送一条非法 JSON，消费者解析失败 → 重试 3 次 → 进入 `seckill.orders.DLT`：

```powershell
'not-json' | docker exec -i hmdp-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic seckill.orders
docker compose -f deploy/docker-compose.yml logs app --since 20s 2>&1 | Select-String '死信'
```

## 3. 商铺详情缓存 A/B

开启缓存（默认）：

```powershell
curl http://127.0.0.1:8081/shop/1     # 预热
jmeter -n -t perf/shop-detail-bench.jmx -JTHREADS=200 -JSERVER_PORT=8081 `
  -l perf/shop-cache.jtl -e -o perf/report-shop-cache
```

关闭缓存：用同一套 compose 重建 app，注入 `HMDP_CACHE_ENABLED=false`：

```powershell
$env:HMDP_CACHE_ENABLED='false'
docker compose -f deploy/docker-compose.yml up -d app
```

再跑同一个 JMX（输出到 `report-shop-db`），结束后恢复：

```powershell
$env:HMDP_CACHE_ENABLED='true'
docker compose -f deploy/docker-compose.yml up -d app
```

PostgreSQL 查询量用 pg_stat_statements：压测前 `SELECT pg_stat_statements_reset();`，压测后
`SELECT sum(calls) FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'hmdp');`
（扩展由基线迁移 `hmdp-go/migrations/00001_baseline.sql` 创建，容器需带 `shared_preload_libraries=pg_stat_statements`）。
也可以看 `pg_stat_database` 的 `xact_commit` 压测前后差值（事务数，不是语句数）。

实测（200 并发 / 30s）：

| 指标（MySQL 8 实测） | 缓存 + 布隆 | 直查 MySQL |
| --- | ---: | ---: |
| QPS | 10,494 | 8,367 |
| 平均 RT | 18.6 ms | 23.5 ms |
| P95 | 51 ms | 62 ms |
| P99 | 77 ms | 86 ms |
| MySQL 查询量 | 7 | 250,550 |

## 4. BitMap 与 HyperLogLog 微基准

```powershell
# 100k 用户：BitMap 16,448 B vs ZSet 8,569,376 B
docker exec hmdp-redis redis-cli EVAL "for i=ARGV[1],ARGV[2] do redis.call('SETBIT', KEYS[1], i, 1) end" 1 test:bitmap:100k 0 99999
docker exec hmdp-redis redis-cli EVAL "for i=ARGV[1],ARGV[2] do redis.call('ZADD', KEYS[1], i, 'u'..i) end" 1 test:zset:100k 0 99999
docker exec hmdp-redis redis-cli MEMORY USAGE test:bitmap:100k
docker exec hmdp-redis redis-cli MEMORY USAGE test:zset:100k

# 清理
docker exec hmdp-redis redis-cli DEL test:bitmap:100k test:zset:100k
```

HLL 误差：10 轮、每轮 5 万个不同用户，平均绝对误差 **0.53%**（理论 0.81%）。

## 5. 分布式锁主从切换失效复现

```powershell
pwsh perf/lock-failover-demo.ps1
```

脚本会启动一对临时 Redis，断开复制后由客户端 A 在主库加锁，再停主、提升从库，
最后让客户端 B 在新主上申请同一把锁。预期 B 返回 `OK`，说明仅靠 Redis 锁在主从切换时并不可靠；
应用代码用「Redis 锁 + 数据库唯一索引/条件更新」做第二道防线。
