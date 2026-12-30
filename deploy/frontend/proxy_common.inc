# 公共反向代理配置（8080 的 /api 与 8081 的 / 共用）：统一转发到 Go API 网关（services/gateway :8090）
# 网关自己按路径第一段路由到四个微服务，未知路径返回 404 JSON、后端不可达返回 502 / 504 JSON
proxy_pass http://hmdp_gateway;
proxy_http_version 1.1;
# 清空 Connection 头，才能复用 upstream keepalive 长连接
proxy_set_header Connection "";
proxy_set_header Host $host;
proxy_set_header X-Real-IP $remote_addr;
proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
proxy_connect_timeout 2s;
proxy_send_timeout 10s;
proxy_read_timeout 10s;
