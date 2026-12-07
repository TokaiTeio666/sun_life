# 存储与中间件

拓扑与切换实测见 [../high-availability.md](../high-availability.md)。

## RedisDown

**影响**：登录态（有 15s 本地缓存兜底）、秒杀、缓存全部受影响；读接口回源 DB，可能触发 OverloadShedding。

1. 单机编排：`docker compose ps redis`，`restart: unless-stopped` 通常会自动拉起；看 `docker compose logs redis` 是否 OOM / 磁盘满。
2. HA 编排：哨兵应在约 6.5s 内选出新主，若告警持续 → 查哨兵日志是否进入 TILT、quorum 是否不足。
3. 恢复后：秒杀库存可能丢失切换前最后几次扣减 → 关注 SeckillOversellRisk，按 [seckill-stock-gap.md](seckill-stock-gap.md) 修正。
4. 数据整体丢失（卷损坏）：按 [backup.md](backup.md) 从 RDB 备份恢复。

## RedisCpuHigh

Redis 命令执行是单线程，单核 70% 即接近上限。

1. `redis-cli --latency`、`SLOWLOG GET 20`：是否有 O(N) 命令（大 key 的 `SMEMBERS` / `ZRANGE 0 -1`）。
2. `INFO commandstats` 看调用量最大的命令：秒杀 Lua（`evalsha`）是否占主导 —— 是则属于预期热点，按容量基线考虑分片（Redis Cluster，需 hash tag 改造）。

## PostgresDown

1. 单机：`docker compose ps postgres`、日志里是否磁盘满（`No space left`）、WAL 堆积（归档失败会导致 pg_wal 膨胀，见 [backup.md](backup.md)）。
2. HA：pg-monitor 约 12s 内提升从库；告警持续 → 看 `docker logs hmdp-pg-monitor`。
3. 期间秒杀消费端原地等待不丢单，恢复后自动追平；读接口返回 503（storage_unavailable）。
4. 数据损坏需要恢复：按 [backup.md](backup.md) 做时间点恢复。

## PostgresConnectionsHigh

连接数 > `max_connections` 的 80%。

1. `select application_name, state, count(*) from pg_stat_activity group by 1, 2 order by 3 desc;`
2. 大量 `idle in transaction` → 应用有未结束的事务（看 `pg_activity_idle_in_transaction_backends`）。
3. 扩副本前先算：各服务副本数 × `DB_POOL_MAX` 之和必须小于 `max_connections`（预留 10 个给运维与 exporter）。
