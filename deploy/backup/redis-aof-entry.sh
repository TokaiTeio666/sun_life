#!/bin/sh
# Redis 启动包装：安全地给「只有 RDB 的已有数据」开启 AOF。
#
# 坑：数据目录里只有 dump.rdb、没有 AOF 时，直接以 appendonly yes 启动，Redis 会以 AOF 为准从空数据集启动，
# 完全不读 RDB —— 已有数据全部丢失（下次关机还会用空数据覆盖 dump.rdb）。
# 正确做法：先不开 AOF 启动加载 RDB，再 CONFIG SET appendonly yes 在线开启（Redis 从内存重写出 AOF），之后正常启动。
# 转换期间只监听 127.0.0.1，健康检查不通过，应用不会在这期间写入。
set -eu

if [ ! -d /data/appendonlydir ] && [ -f /data/dump.rdb ]; then
  echo "[redis-aof] 只有 RDB、没有 AOF：先加载 RDB，再在线开启 AOF"
  docker-entrypoint.sh redis-server --appendonly no --bind 127.0.0.1 --save "" &
  pid=$!
  until [ "$(redis-cli ping 2>/dev/null)" = "PONG" ]; do sleep 0.5; done
  echo "[redis-aof] RDB 已加载：$(redis-cli dbsize) 个 key，开启 AOF"
  redis-cli config set appendonly yes >/dev/null
  until redis-cli info persistence | grep -q '^aof_rewrite_in_progress:0' \
     && redis-cli info persistence | grep -q '^aof_rewrite_scheduled:0' \
     && redis-cli info persistence | grep -q '^aof_last_bgrewrite_status:ok' \
     && [ -f /data/appendonlydir/appendonly.aof.manifest ]; do sleep 0.5; done
  redis-cli shutdown >/dev/null 2>&1 || true
  wait "$pid" || true
  echo "[redis-aof] AOF 已生成，正常启动"
fi

exec docker-entrypoint.sh "$@"
