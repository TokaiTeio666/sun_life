#!/usr/bin/env bash
# Redis 备份 sidecar：每 REDIS_BACKUP_INTERVAL_SECONDS 通过复制协议拉一份 RDB（redis-cli --rdb，不在 Redis 主机上落盘），
# 上传到对象存储，保留最近 REDIS_BACKUP_RETAIN 份。Redis 本身另开 AOF（everysec），进程崩溃最多丢 1 秒。
#
# Redis 里的数据大多可以从 DB 重建（缓存、库存预热、一人一单由对账补齐）；需要备份的是只在 Redis 里的状态：
# 登录 token、签到 BitMap、点赞 BitMap、Feed 收件箱、UV（HyperLogLog）、秒杀 outbox。
set -uo pipefail

INTERVAL="${REDIS_BACKUP_INTERVAL_SECONDS:-3600}"
RETAIN="${REDIS_BACKUP_RETAIN:-48}"
BUCKET="${REDIS_BACKUP_BUCKET:-redis-backup}"
S3="aws --endpoint-url $AWS_ENDPOINT s3"
log() { echo "$(date '+%F %T') [redis-backup] $*"; }

until redis-cli -h "$REDIS_HOST" -p "${REDIS_PORT:-6379}" ping >/dev/null 2>&1; do log "等待 Redis 就绪"; sleep 3; done
until aws --endpoint-url "$AWS_ENDPOINT" s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1 \
   || $S3 mb "s3://$BUCKET"; do log "等待对象存储就绪"; sleep 3; done

while true; do
  ts=$(date +%Y%m%dT%H%M%S)
  f="/tmp/dump-$ts.rdb"
  if redis-cli -h "$REDIS_HOST" -p "${REDIS_PORT:-6379}" --rdb "$f" >/dev/null && $S3 cp --only-show-errors "$f" "s3://$BUCKET/rdb/dump-$ts.rdb"; then
    log "RDB 备份完成：dump-$ts.rdb（$(stat -c %s "$f") 字节）"
    # 按文件名（时间戳）排序，删掉最旧的
    $S3 ls "s3://$BUCKET/rdb/" | awk '{print $4}' | sort | head -n "-$RETAIN" | while read -r old; do
      [ -n "$old" ] && $S3 rm --only-show-errors "s3://$BUCKET/rdb/$old"
    done
  else
    log "RDB 备份失败"
  fi
  rm -f "$f"
  sleep "$INTERVAL"
done
