# 备份与恢复（S1-3）

> 对应 [../plan/production-readiness-plan.md](../plan/production-readiness-plan.md) 的 S1-3。
> 目标：误删数据或主库整机丢失时，能把 PostgreSQL 恢复到指定时间点（PITR），Redis 中只存在于 Redis 的状态可恢复。

## 1. 组成

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.backup.yml up -d --build
```

| 组件 | 做什么 | 参数 |
| --- | --- | --- |
| `s3`（SeaweedFS 3.80） | 单机 S3 兼容存储，宿主机 :8333。生产换云对象存储（只改 `AWS_ENDPOINT` 与密钥） | `S3_ACCESS_KEY` / `S3_SECRET_KEY` |
| `postgres`（`hmdp-pg-walg:16.4` = postgres:16.4 + WAL-G v3.0.3） | `archive_command = wal-g wal-push %p`，WAL 段写满或 `archive_timeout` 到期即归档 | `PG_ARCHIVE_TIMEOUT`（默认 60s） |
| `pg-backup` | 启动时做一次全量（`wal-g backup-push`），之后每天一次，保留 7 份全量及其后的 WAL | `BACKUP_INTERVAL_SECONDS`、`BACKUP_RETAIN_FULL` |
| `redis` | 开启 AOF（everysec），进程崩溃最多丢 1 秒 | 见第 4 节的坑 |
| `redis-backup` | 每小时用 `redis-cli --rdb` 通过复制协议拉一份 RDB 上传，保留 48 份 | `REDIS_BACKUP_INTERVAL_SECONDS`、`REDIS_BACKUP_RETAIN` |

为什么是 SeaweedFS 而不是 MinIO：本机拉不到 MinIO 镜像（镜像仓库拒绝），SeaweedFS 的 S3 网关对 WAL-G / aws cli 足够。

监控：postgres-exporter 采集 `pg_stat_archiver`（`deploy/monitoring/postgres-exporter/queries.yaml`），
告警 `PostgresWalArchiveFailing`（归档失败）、`PostgresWalArchiveStale`（超过 5 分钟没有成功归档），处理见 [runbook/backup.md](runbook/backup.md)。

## 2. RPO / RTO

| 场景 | RPO | RTO（本机实测） |
| --- | --- | --- |
| 逻辑误删（`DELETE` / `DROP`） | 0：恢复到误删前一刻 | 4.6s（5000 行，最近全量 + 数分钟 WAL；从开始恢复到回灌完成） |
| 主库整机 / 数据卷丢失 | ≤ `archive_timeout`（60s）内未归档的 WAL | 取决于全量大小与需回放的 WAL 量；全量越新越快 |
| Redis 进程崩溃 | ≤ 1s（AOF everysec） | 重启即恢复 |
| Redis 数据卷丢失 | ≤ 1 小时（最近一份 RDB） | 下载 RDB + 重启；库存与一人一单可由对账以 DB 为准补齐 |

演练（误删一个演练券的全部订单 → 恢复到误删前 → 回灌）：

```bash
python deploy/backup/pitr_drill.py                 # 默认 5000 笔订单
python deploy/backup/pitr_drill.py --fresh-backup  # 先做一次新的全量
```

2026-12-07 演练结果：5000 行全部恢复，RTO 4.6s，线上服务全程不受影响（恢复在独立容器里进行，只回灌被删的行）。

## 3. PostgreSQL 时间点恢复步骤

脚本 `deploy/backup/pitr-restore.sh` 就是操作步骤，`pitr_drill.py` 在独立容器中调用它：

1. **确定目标时间 T**：误删语句执行前的时刻（看应用日志 / PG 日志 / 审计）。T 必须晚于某个全量备份：
   `docker compose ... exec pg-backup wal-g backup-list`。
2. **起一个空实例做恢复**（不要直接在生产数据目录上恢复）：
   ```bash
   docker run --rm -d --name hmdp-pitr --network sun_life_default \
     -e RECOVERY_TARGET_TIME='2026-12-07 17:50:00+08' -e POSTGRES_PASSWORD=... \
     -e AWS_ENDPOINT=http://s3:8333 -e AWS_ACCESS_KEY_ID=... -e AWS_SECRET_ACCESS_KEY=... \
     -e AWS_S3_FORCE_PATH_STYLE=true -e AWS_REGION=us-east-1 -e WALG_S3_PREFIX=s3://pg-backup/hmdp \
     -v "$PWD/deploy/backup:/backup:ro" --entrypoint bash hmdp-pg-walg:16.4 /backup/pitr-restore.sh
   ```
   脚本做的事：`wal-g backup-fetch` 最近的全量 → 写 `recovery.signal` 与 `restore_command = 'wal-g wal-fetch %f %p'`、
   `recovery_target_time`、`recovery_target_action = 'promote'` → 启动，回放到 T 后提升为可写。恢复实例 `archive_mode=off`，不会往生产的 WAL 前缀写新时间线。
3. **核对**：在恢复实例上查被删的数据是否完整。
4. **回灌**：逻辑误删只导出受影响的行（`COPY (SELECT ...) TO STDOUT` → 生产库 `COPY ... FROM STDIN`），不要整库覆盖。
   主库整机丢失时，直接把恢复实例作为新主库（改应用 `APP_PG_ADDR` 或把数据目录挂回 postgres 服务），并立即做一次新的全量。
5. **收尾**：删除恢复容器；回灌后如涉及秒杀库存，Redis 库存由对账任务发现差异（`hmdp_seckill_stock_gap`），按 [runbook](runbook/seckill-stock-gap.md) 修正。

## 4. Redis 恢复

1. 列出备份：`docker compose ... exec redis-backup aws --endpoint-url http://s3:8333 s3 ls s3://redis-backup/rdb/`；
2. 下载选定的 `dump-<时间>.rdb`；
3. 停 redis，**清空数据卷里的 `appendonlydir/`**，把 RDB 放成 `/data/dump.rdb`；
4. 启动 redis：`redis-aof-entry.sh` 发现「只有 RDB、没有 AOF」，先加载 RDB，再在线开启 AOF；
5. 应用侧：登录 token 丢失的用户需重新登录；秒杀库存与一人一单以 DB 为准修正（对账任务会告警差异），outbox 中备份时刻之后的条目丢失 → 对应订单如已落库无影响，未落库的由对账发现库存差。

### 坑：给已有 RDB 数据开启 AOF 会丢光数据

数据目录里只有 `dump.rdb`、没有 AOF 时，直接 `redis-server --appendonly yes` 启动，Redis **以 AOF 为准从空数据集启动，完全不读 RDB**；
下一次 `SAVE` / 关机还会用空数据集覆盖 `dump.rdb`。

本次 S1-3 实施时真实踩到：第一次叠加备份编排后 Redis 以空数据集启动（7 万多个 key 消失）。抢在覆盖前从数据卷复制出 `dump.rdb`，
用「不开 AOF 启动加载 RDB → `CONFIG SET appendonly yes`」恢复了 72661 个 key，并把这个流程固化为 `deploy/backup/redis-aof-entry.sh`。

**同样的坑存在于 HA 编排**：`docker-compose.ha.yml` 给 redis 加了 `--appendonly yes`，在只有 RDB 的已有卷上第一次叠加 HA 编排会同样丢数据
（新建的卷没有问题）。已有数据卷切到 HA 前，先按上面的流程在线开启 AOF。

## 5. 限制

- **HA 编排未接入 WAL-G**：`docker-compose.ha.yml` 的 `postgres-replica` 仍是官方镜像、没有归档参数，切主后新主库不归档。
  两个编排叠加前，需要把 `postgres-replica` 也换成 `hmdp-pg-walg` 镜像并加同样的 `archive_*` 参数，且只让当前主库归档（`archive_mode=on` 在从库上不生效，提升后才开始）。
- 备份存储与数据库在同一台机器：只防误删，不防整机 / 机房故障。生产要用异地对象存储，并开启版本控制 / 对象锁防止误删备份。
- 恢复演练目前是手动触发；生产应定期（如每周）自动跑一次恢复并校验行数，结果进监控。
