#!/usr/bin/env bash
# ========== PostgreSQL 主从仲裁（自动故障切换） ==========
# 每 CHECK_INTERVAL 秒探测一次所有节点：
#   - 没有可写主库持续 FAILOVER_AFTER 秒，且有从库存活 → 提升复制进度最靠前的从库（pg_promote）
#     （按持续时间而不是探测次数判定：探测宕机节点要等连接超时，次数换算成时间会被拉长一倍以上）
#   - 出现两个主库（旧主在切换后被重启、且当时新主不可达）→ 把 timeline 较低的一方设为只读并断开其连接
#     （应用 DSN 带 target_session_attrs=read-write，只读节点会被 pgx 跳过），等待人工处理
#
# 局限（生产环境请用 Patroni + etcd / 云数据库）：
#   - 仲裁者只有一个：仲裁容器自身与主库之间网络不通、而应用与主库之间正常时，会误判并切换。
#     单机 docker compose 下所有容器在同一网桥上，不存在这种分区；跨机部署时必须换成多数派仲裁。
#   - 异步复制：切换时主库上尚未传到从库的事务会丢失（RPO = 复制延迟，通常 < 1 秒）。
set -uo pipefail

: "${POSTGRES_PASSWORD:?需要设置 POSTGRES_PASSWORD}"
PG_NODES="${PG_NODES:-postgres postgres-replica}"
CHECK_INTERVAL="${CHECK_INTERVAL:-2}"
FAILOVER_AFTER="${FAILOVER_AFTER:-8}"
export PGPASSWORD="$POSTGRES_PASSWORD" PGCONNECT_TIMEOUT=2

log() { echo "[pg-monitor $(date '+%F %T')] $*"; }

sql() { psql -h "$1" -U postgres -d postgres -tAXc "$2" 2>/dev/null; }

# 输出：primary <timeline> / standby <回放到的 LSN 数值> / down
probe() {
  local r
  r=$(sql "$1" "select case when pg_is_in_recovery()
                  then 'standby ' || coalesce(pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0'), 0)::bigint
                  else 'primary ' || ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int
                end") || { echo down; return; }
  [ -n "$r" ] && echo "$r" || echo down
}

fence() {
  local node=$1
  log "隔离旧主 ${node}：设为只读并断开现有业务连接"
  sql "$node" "alter system set default_transaction_read_only = on" >/dev/null
  sql "$node" "select pg_reload_conf()" >/dev/null
  sql "$node" "select pg_terminate_backend(pid) from pg_stat_activity
               where backend_type = 'client backend' and pid <> pg_backend_pid()" >/dev/null
}

no_primary_since=""
last_state=""
log "开始监控：${PG_NODES}（每 ${CHECK_INTERVAL}s 探测，无可写主库持续 ${FAILOVER_AFTER}s 则切换）"
while true; do
  primaries=()
  best_standby=""
  best_lsn=-1
  state=""
  for n in $PG_NODES; do
    read -r role val <<<"$(probe "$n")"
    state+="${n}=${role} "
    case "$role" in
      primary)
        # 已被隔离（只读）的旧主不算可写主库
        if [ "$(sql "$n" 'show default_transaction_read_only')" = on ]; then
          state+="(fenced) "
        else
          primaries+=("${val}:${n}")
        fi
        ;;
      standby)
        if [ "$val" -gt "$best_lsn" ]; then best_lsn=$val; best_standby=$n; fi
        ;;
    esac
  done
  if [ "$state" != "$last_state" ]; then
    log "状态：${state}"
    last_state=$state
  fi

  if [ ${#primaries[@]} -eq 0 ]; then
    [ -z "$no_primary_since" ] && no_primary_since=$SECONDS
    if [ $((SECONDS - no_primary_since)) -ge "$FAILOVER_AFTER" ]; then
      if [ -n "$best_standby" ]; then
        log "已 $((SECONDS - no_primary_since))s 没有可写主库，提升从库 ${best_standby}（回放 LSN ${best_lsn}）"
        if [ "$(sql "$best_standby" 'select pg_promote(true, 30)')" = t ]; then
          log "提升成功：${best_standby} 成为新主库"
        else
          log "提升失败，下一轮重试"
        fi
      else
        log "没有可写主库，也没有存活的从库，无法切换"
      fi
      no_primary_since=""
    fi
  elif [ ${#primaries[@]} -gt 1 ]; then
    no_primary_since=""
    # 按 timeline 排序，保留最高的，隔离其余
    mapfile -t sorted < <(printf '%s\n' "${primaries[@]}" | sort -t: -k1,1n)
    top_tl=${sorted[-1]%%:*}
    log "检测到多个主库：${primaries[*]}"
    for p in "${sorted[@]::${#sorted[@]}-1}"; do
      if [ "${p%%:*}" -lt "$top_tl" ]; then
        fence "${p#*:}"
      else
        log "两个主库 timeline 相同（${p%%:*}），无法判断新旧，需人工处理"
      fi
    done
  else
    no_primary_since=""
  fi
  sleep "$CHECK_INTERVAL"
done
