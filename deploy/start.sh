#!/usr/bin/env bash
# ===== sun_life 一键启动（Linux / macOS） =====
# 前置：已安装 Docker 与 docker compose 插件（Go 编译在镜像构建阶段完成，本机不需要 Go / Maven）
set -e
cd "$(dirname "$0")/.."

echo "构建 4 个 Go 微服务镜像并后台启动全部服务 ..."
docker compose -f deploy/docker-compose.yml up -d --build

echo
echo "前端页面：http://localhost:8080    API 网关：http://localhost:8081"
echo "查看状态：docker compose -f deploy/docker-compose.yml ps"
echo "冒烟测试：python hmdp-go/scripts/smoke_test.py"
echo "停止服务：deploy/stop.sh"
