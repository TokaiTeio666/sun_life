@echo off
REM ===== sun_life 一键启动（Windows） =====
REM 前置：已安装 Docker Desktop 并启动（Go 编译在镜像构建阶段完成，本机不需要 Go / Maven）
setlocal
cd /d %~dp0\..

echo 构建 4 个 Go 微服务镜像并后台启动全部服务 ...
docker compose -f deploy\docker-compose.yml up -d --build
if errorlevel 1 exit /b 1

echo.
echo 前端页面：http://localhost:8080    API 网关：http://localhost:8081
echo 查看状态：docker compose -f deploy\docker-compose.yml ps
echo 冒烟测试：python hmdp-go\scripts\smoke_test.py
echo 停止服务：deploy\stop.bat
endlocal
