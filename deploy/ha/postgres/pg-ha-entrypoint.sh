#!/usr/bin/env bash
# ========== PostgreSQL 高可用节点启动脚本 ==========
# 两个节点（postgres / postgres-replica）共用本脚本，启动时决定本节点以主库还是从库身份运行，
# 然后交给官方镜像的 docker-entrypoint.sh。主从切换由 pg-monitor.sh 负责。
#
# 环境变量：
#   PEER_HOST      另一个节点的主机名
#   INITIAL_ROLE   primary | standby：两个节点数据目录都为空时（首次部署）谁做主库
#   NODE_NAME      本节点名，写进 application_name，便于在 pg_stat_replication 里区分
#
# 决策表：
#   数据目录为空 + 对端是主库              → pg_basebackup 全量复制，作为从库启动
#   数据目录为空 + INITIAL_ROLE=primary    → 官方流程 initdb，作为主库启动（表结构由 migrate 任务创建）
#   数据目录为空 + INITIAL_ROLE=standby    → 等对端主库就绪后全量复制
#   本地是从库（有 standby.signal）        → 直接启动，继续跟随对端
#   本地是主库 + 对端也是主库：
#       对端 timeline 更高（本节点是被切换掉的旧主） → 丢弃本地数据，全量复制后作为从库重新加入
#       否则                                         → 拒绝启动（双主，需人工判断保留哪边的数据）
#   本地是主库 + 对端不是主库 / 不可达     → 作为主库启动
set -euo pipefail

: "${PEER_HOST:?需要设置 PEER_HOST}"
: "${POSTGRES_PASSWORD:?需要设置 POSTGRES_PASSWORD}"
INITIAL_ROLE="${INITIAL_ROLE:-standby}"
NODE_NAME="${NODE_NAME:-$(hostname)}"
PGDATA="${PGDATA:-/var/lib/postgresql/data}"
export PGPASSWORD="$POSTGRES_PASSWORD" PGCONNECT_TIMEOUT=3

log() { echo "[pg-ha ${NODE_NAME}] $*" >&2; }

peer_sql() { psql -h "$PEER_HOST" -U postgres -d postgres -tAXc "$1" 2>/dev/null; }

# 对端角色：primary / standby / down
peer_role() {
  local r
  r=$(peer_sql 'select pg_is_in_recovery()') || { echo down; return; }
  case "$r" in
    f) echo primary ;;
    t) echo standby ;;
    *) echo down ;;
  esac
}

# 对端当前 timeline（从当前 WAL 文件名的前 8 位十六进制取）
peer_timeline() {
  peer_sql "select ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int"
}

local_timeline() {
  gosu postgres pg_controldata "$PGDATA" | awk -F': *' "/Latest checkpoint's TimeLineID/ {print \$2}"
}

prepare_datadir() {
  mkdir -p "$PGDATA"
  chown postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
}

clone_from_peer() {
  log "从 ${PEER_HOST} 全量复制数据（pg_basebackup），作为从库启动"
  prepare_datadir
  find "$PGDATA" -mindepth 1 -delete
  gosu postgres pg_basebackup -h "$PEER_HOST" -U postgres -D "$PGDATA" -X stream -c fast
  # 显式写 primary_conninfo（含密码），并放 standby.signal 进入从库模式
  cat >>"$PGDATA/postgresql.auto.conf" <<EOF
primary_conninfo = 'host=${PEER_HOST} port=5432 user=postgres password=${POSTGRES_PASSWORD} application_name=${NODE_NAME}'
EOF
  gosu postgres touch "$PGDATA/standby.signal"
}

role=$(peer_role)
log "对端 ${PEER_HOST} 当前角色：${role}"

if [ -s "$PGDATA/PG_VERSION" ]; then
  if [ -f "$PGDATA/standby.signal" ]; then
    log "本地是从库，直接启动并跟随对端"
  elif [ "$role" = primary ]; then
    mine=$(local_timeline)
    theirs=$(peer_timeline)
    if [ -n "$theirs" ] && [ -n "$mine" ] && [ "$theirs" -gt "$mine" ]; then
      log "本节点是被切换掉的旧主（本地 timeline ${mine} < 对端 ${theirs}），未同步到对端的数据将丢弃，重新加入为从库"
      clone_from_peer
    else
      log "对端已是主库，且本地 timeline（${mine}）不落后于对端（${theirs}）：疑似双主，拒绝启动。"
      log "请人工确认保留哪个节点的数据；确认以对端为准后，删除本节点数据卷再启动即可自动重新加入。"
      sleep 30 # 避免 restart 策略下快速重启刷屏
      exit 1
    fi
  else
    log "本地是主库，对端不是主库，作为主库启动"
  fi
else
  if [ "$role" = primary ]; then
    clone_from_peer
  elif [ "$INITIAL_ROLE" = primary ]; then
    log "首次部署，作为主库初始化"
  else
    log "首次部署，等待对端主库就绪 ..."
    until [ "$(peer_role)" = primary ]; do sleep 3; done
    # 对端刚 initdb 完会重启一次（官方镜像先用临时实例导入 SQL），稍等再复制
    sleep 3
    until [ "$(peer_role)" = primary ]; do sleep 3; done
    clone_from_peer
  fi
fi

exec docker-entrypoint.sh "$@"
