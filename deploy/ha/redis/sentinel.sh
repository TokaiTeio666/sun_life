#!/bin/sh
# ========== Redis Sentinel 启动脚本 ==========
# 哨兵会把发现的从库、其他哨兵、切换后的新主写回配置文件，所以配置放在数据卷里，
# 只在首次启动时生成；之后重启沿用卷里的配置（否则重启后会重新监控最初的 redis 节点）。
set -eu

: "${SENTINEL_ANNOUNCE:?需要设置 SENTINEL_ANNOUNCE（本哨兵的固定 IP）}"
MASTER_NAME="${REDIS_MASTER_NAME:-mymaster}"
MASTER_HOST="${REDIS_INITIAL_MASTER:?需要设置 REDIS_INITIAL_MASTER（初始主库 IP）}"
QUORUM="${SENTINEL_QUORUM:-2}"
CONF=/data/sentinel.conf

if [ ! -f "$CONF" ]; then
  cat >"$CONF" <<EOF
port 26379
dir /data
# 节点之间一律用固定 IP 通信（不用主机名的原因见 docker-compose.ha.yml 中 Redis 部分的注释）
sentinel announce-ip ${SENTINEL_ANNOUNCE}
# quorum=2：3 个哨兵中至少 2 个认为主库下线才判定客观下线；选举新主同样需要多数派授权
sentinel monitor ${MASTER_NAME} ${MASTER_HOST} 6379 ${QUORUM}
sentinel down-after-milliseconds ${MASTER_NAME} ${SENTINEL_DOWN_AFTER_MS:-5000}
sentinel failover-timeout ${MASTER_NAME} 20000
sentinel parallel-syncs ${MASTER_NAME} 1
EOF
  echo "已生成 ${CONF}"
fi

# 以 redis-server --sentinel 启动：官方 entrypoint 会切换到 redis 用户运行
exec docker-entrypoint.sh redis-server "$CONF" --sentinel
