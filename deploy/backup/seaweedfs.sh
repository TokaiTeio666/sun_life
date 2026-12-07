#!/bin/sh
# SeaweedFS 单机模式（master + volume + filer + S3 网关），作为 S3 兼容的备份存储。
# 生产应换成云对象存储（S3 / OSS / COS），并开启版本控制与跨区域复制；WAL-G 与备份脚本只依赖 S3 接口，无需改动。
set -eu
cat > /tmp/s3.json <<JSON
{"identities": [{"name": "backup",
  "credentials": [{"accessKey": "${S3_ACCESS_KEY}", "secretKey": "${S3_SECRET_KEY}"}],
  "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}
JSON
exec weed server -dir=/data -ip.bind=0.0.0.0 -master.volumeSizeLimitMB=256 -volume.max=0 \
  -s3 -s3.port=8333 -s3.config=/tmp/s3.json
