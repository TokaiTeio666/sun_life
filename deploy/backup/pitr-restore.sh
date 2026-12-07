#!/usr/bin/env bash
# 时间点恢复：在一个空数据目录里拉取最近的全量备份，回放 WAL 到 RECOVERY_TARGET_TIME 后提升为主库。
# 由 pitr_drill.py 在独立容器中调用；也是真实恢复的操作步骤（见 docs/backup-restore.md）。
#   RECOVERY_TARGET_TIME  例如 '2026-12-07 17:50:00+08'
#   BACKUP_NAME           默认 LATEST（必须早于目标时间）
set -euo pipefail
: "${RECOVERY_TARGET_TIME:?需要 RECOVERY_TARGET_TIME}"
PGDATA="${PGDATA:-/var/lib/postgresql/data}"

if [ ! -f "$PGDATA/PG_VERSION" ]; then
  echo "[pitr] 拉取全量备份 ${BACKUP_NAME:-LATEST}"
  wal-g backup-fetch "$PGDATA" "${BACKUP_NAME:-LATEST}"
  touch "$PGDATA/recovery.signal"
  cat >>"$PGDATA/postgresql.auto.conf" <<CONF
restore_command = 'wal-g wal-fetch %f %p'
recovery_target_time = '${RECOVERY_TARGET_TIME}'
recovery_target_action = 'promote'
CONF
  echo "[pitr] 开始回放 WAL 到 ${RECOVERY_TARGET_TIME}"
fi
# 恢复出来的实例不归档（archive_mode=off），避免往生产的 WAL 前缀里写入新时间线
exec docker-entrypoint.sh postgres -c archive_mode=off -c shared_preload_libraries=pg_stat_statements -c timezone=Asia/Shanghai
