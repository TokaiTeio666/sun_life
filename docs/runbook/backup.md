# 备份与恢复

方案与演练记录：[../backup-restore.md](../backup-restore.md)。编排：`deploy/docker-compose.backup.yml`。

## PostgresWalArchiveFailing（P1）

**含义**：`archive_command`（`wal-g wal-push`）失败。失败的 WAL 段会留在 `pg_wal` 里不断重试，时间点恢复的 RPO 随之变大，
持续失败最终会占满主库磁盘。

1. 主库日志：`docker compose logs postgres | grep -i archive`，常见原因：对象存储不可达、凭据错误、bucket 被删。
2. 对象存储：`docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.backup.yml ps s3`；
   `docker exec hmdp-pg-backup wal-g backup-list` 能否列出备份。
3. 修复后 PostgreSQL 自动重试归档，`pg_archiver_failed_count` 停止增长、`last_archived_age_seconds` 回到 60 以内。
4. 磁盘告急且短时间修不好：**不要**手动删 `pg_wal` 里的文件；临时把 `archive_command` 改为 `/bin/true` 会让这段 WAL 永久缺失（之后必须立即做一次全量），需负责人确认。

## PostgresWalArchiveStale（P1）

**含义**：开启了归档但超过 5 分钟没有成功归档（`archive_timeout=60s`，正常每分钟至少一次）。处理同上。

## 全量备份检查（无告警，每周人工）

`pg-backup` 每天一次全量，保留 7 份。目前没有「最近一次全量备份时间」的指标，每周确认一次：

```bash
docker exec hmdp-pg-backup wal-g backup-list          # 最新一份应在 24 小时内
docker logs --since 26h hmdp-pg-backup | grep 全量备份   # 有「全量备份完成」
```

每月至少执行一次恢复演练：`python deploy/backup/pitr_drill.py`，结果记入 backup-restore.md。
