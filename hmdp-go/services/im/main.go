// im-service：站内私信 + 群聊（WebSocket 实时 + PostgreSQL 离线消息 + Redis Pub/Sub 跨副本投递）。
//
// 拥有的表：tb_im_message、tb_im_conversation、tb_im_group、tb_im_group_member、tb_im_group_message。
// 用户昵称头像通过 user-service 内部接口补全。
//
// 分布式通讯的关键点：
//   - 每个副本只持有连到自己的 WebSocket 连接，不需要会话粘滞；
//   - 发送方落库后向 Redis 频道 hmdp:im:deliver 广播，所有副本收到后只投递给本机连接；
//   - 广播是「尽力实时」，消息以数据库为准：接收方离线 / 广播丢失时，重连或拉历史即补齐；
//   - 同一账号多端在线时，每个连接都会收到；标记已读也会广播给同账号其他设备。
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"hmdp/pkg/config"
	"hmdp/pkg/infra"
	"hmdp/pkg/localcache"
	"hmdp/pkg/telemetry"
	"hmdp/pkg/web"
	"hmdp/pkg/wsx"
)

const app = "im-service"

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

	h := newHub()
	rt := newRealtime(rdb, h, config.Bool("IM_REALTIME_ENABLED", true))
	go rt.run(ctx)
	go func() {
		// 优雅停机：主动关闭 WebSocket，让客户端尽快重连到其他副本
		<-ctx.Done()
		h.closeAll(wsx.CloseGoingAway, "服务停机")
	}()

	st := &store{db: db}
	maxLen := config.Int("IM_MAX_MESSAGE_LEN", 1000)
	historyLimit := config.Int("IM_HISTORY_LIMIT", 20)
	convLimit := config.Int("IM_CONVERSATION_LIMIT", 50)
	if maxLen <= 0 {
		maxLen = 1000
	}
	if historyLimit <= 0 {
		historyLimit = 20
	}
	if convLimit <= 0 {
		convLimit = 50
	}
	svc := newService(st, rt, maxLen, historyLimit, convLimit)
	groupMax := config.Int("IM_GROUP_MAX_MEMBERS", defaultGroupMaxMembers)
	if groupMax <= 0 || groupMax > defaultGroupMaxMembers {
		slog.Warn("IM_GROUP_MAX_MEMBERS 超出范围，使用默认 500", "value", groupMax)
		groupMax = defaultGroupMaxMembers
	}
	svc.maxGroupMembers = groupMax
	vis := config.Str("IM_GROUP_READ_RECEIPT_VISIBILITY", defaultReadVisibility)
	if vis != "all" {
		vis = defaultReadVisibility
	}
	svc.readReceiptVisibility = vis
	svc.limiter = newRateLimiter(rdb)

	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			if n, err := st.GroupMemberCountDrift(ctx); err == nil {
				groupMemberCountDrift.Set(float64(n))
			} else if ctx.Err() == nil {
				slog.Warn("群成员数巡检失败", "err", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	ping := config.Seconds("IM_WS_PING_SECONDS", 30)
	if ping <= 0 {
		ping = 30 * time.Second
	}
	readTimeout := config.Seconds("IM_WS_READ_TIMEOUT_SECONDS", 90)
	if readTimeout <= ping {
		readTimeout = ping * 3
	}
	handler := &handler{
		svc:   svc,
		store: st,
		auth:  auth,
		hub:   h,
		users: newUserDirectory(config.Str("USER_SERVICE_URL", "http://127.0.0.1:8091"),
			config.Millis("IM_USER_TIMEOUT_MS", 500)),
		wsOptions: wsx.Options{
			MaxMessageBytes: int64(config.Int("IM_WS_MAX_MESSAGE_BYTES", 64<<10)),
			WriteTimeout:    config.Seconds("IM_WS_WRITE_TIMEOUT_SECONDS", 10),
			ReadTimeout:     readTimeout,
		},
	}

	router := web.NewRouter(auth)
	handler.routes(router)
	router.Raw("GET /im/ws", http.HandlerFunc(handler.websocket))

	return web.Serve(ctx, config.Str("HTTP_ADDR", ":8095"), config.Str("MGMT_ADDR", ":9095"), router.Handler(app))
}
