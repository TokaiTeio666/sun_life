// user-service：登录（验证码 + token 登录态）、用户信息、签到，以及供其他服务批量查询用户的内部接口。
//
// 拥有的表：tb_user、tb_user_info。
package main

import (
	"log/slog"
	"os"

	"hmdp/pkg/config"
	"hmdp/pkg/infra"
	"hmdp/pkg/localcache"
	"hmdp/pkg/telemetry"
	"hmdp/pkg/web"
)

const app = "user-service"

func main() {
	web.SetupLogging(app)
	if err := run(); err != nil {
		slog.Error("启动失败", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := web.SignalContext()
	defer stop()
	defer telemetry.Init(ctx, app)()

	db, err := infra.NewPG(ctx, 20)
	if err != nil {
		return err
	}
	defer db.Close()
	rdb, err := infra.NewRedis(ctx)
	if err != nil {
		return err
	}
	defer rdb.Close()

	bc := localcache.NewBroadcaster(rdb)
	go bc.Run(ctx)
	auth := web.NewAuth(rdb, bc, config.Seconds("LOGIN_LOCAL_CACHE_SECONDS", 15), config.Int("LOGIN_LOCAL_CACHE_MAX_SIZE", 200000))

	h := &handler{db: db, rdb: rdb, auth: auth}
	rt := web.NewRouter(auth)
	h.routes(rt)

	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8091"), config.Str("MGMT_ADDR", ":9091"), rt.Handler(app))
}
