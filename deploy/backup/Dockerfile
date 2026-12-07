# PostgreSQL 16 + WAL-G：主库用它做 WAL 归档（archive_command），备份 sidecar 用它做全量备份 / 恢复演练。
# 另带 redis-cli（拉取 RDB）与 aws cli（上传到 S3 兼容存储），Redis 备份 sidecar 复用同一个镜像。
FROM postgres:16.4

ARG WALG_VERSION=v3.0.3
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl redis-tools awscli; \
    curl -fsSL -o /tmp/walg.tgz "https://github.com/wal-g/wal-g/releases/download/${WALG_VERSION}/wal-g-pg-ubuntu-20.04-amd64.tar.gz"; \
    tar -xzf /tmp/walg.tgz -C /tmp; \
    install -m 0755 /tmp/wal-g-pg-ubuntu-20.04-amd64 /usr/local/bin/wal-g; \
    rm -rf /tmp/walg.tgz /tmp/wal-g-pg-ubuntu-20.04-amd64 /var/lib/apt/lists/*; \
    wal-g --version
