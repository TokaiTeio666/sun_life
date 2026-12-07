#!/usr/bin/env bash
# PostgreSQL 全量备份 sidecar：启动后立即做一次全量，之后每 BACKUP_INTERVAL_SECONDS 一次，保留最近 BACKUP_RETAIN_FULL 份。
# 增量部分由主库的 archive_command（wal-g wal-push）持续归档 WAL，二者组合实现时间点恢复（PITR）。
#
# wal-g backup-push 通过 SQL 连接调用 pg_backup_start / pg_backup_stop，数据文件直接从共享的数据卷读取（只读挂载）。
set -uo pipefail

INTERVAL="${BACKUP_INTERVAL_SECONDS:-86400}"
RETAIN="${BACKUP_RETAIN_FULL:-7}"
BUCKET="$(echo "${WALG_S3_PREFIX#s3://}" | cut -d/ -f1)"
log() { echo "$(date '+%F %T') [pg-backup] $*"; }

until pg_isready -h "$PGHOST" -U "$PGUSER" -q; do log "等待 PostgreSQL 就绪"; sleep 3; done
until aws --endpoint-url "$AWS_ENDPOINT" s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1 \
   || aws --endpoint-url "$AWS_ENDPOINT" s3 mb "s3://$BUCKET"; do log "等待对象存储就绪"; sleep 3; done

while true; do
  start=$(date +%s)
  if wal-g backup-push "$PGDATA"; then
    log "全量备份完成，耗时 $(( $(date +%s) - start ))s"
    wal-g delete retain FULL "$RETAIN" --confirm || log "清理旧备份失败（不影响本次备份）"
  else
    log "全量备份失败，5 分钟后重试"
    sleep 300
    continue
  fi
  wal-g backup-list 2>/dev/null | tail -n +2 | awk '{print "  " $1, $2}'
  sleep "$INTERVAL"
done
