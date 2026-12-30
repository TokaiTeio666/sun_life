# sun_life Go 镜像（四个微服务 + API 网关共用，构建参数 SERVICE 选择 user / shop / blog / seckill / gateway）
# 构建上下文：hmdp-go/
#   docker build --build-arg SERVICE=shop -t hmdp-shop-service hmdp-go

FROM golang:1.25-alpine AS build
ARG SERVICE
# 国内网络默认走 goproxy.cn；海外环境可 --build-arg GOPROXY=https://proxy.golang.org,direct
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY} CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN test -n "$SERVICE" && go build -trimpath -ldflags="-s -w" -o /out/app ./services/${SERVICE}

FROM alpine:3.20
# tzdata：容器 TZ=Asia/Shanghai，与 PostgreSQL 的 timezone 一致（timestamp 列按本地墙上时间读写）
RUN apk add --no-cache tzdata ca-certificates && adduser -D -u 10001 app \
    && mkdir -p /data/upload/blogs && chown -R app /data
COPY --from=build /out/app /usr/local/bin/app
USER app
ENV TZ=Asia/Shanghai
ENTRYPOINT ["/usr/local/bin/app"]
