package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	groupMessages = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_im_group_messages_total",
		Help: "群消息发送结果（sent / duplicate / rejected / not_member / rate_limited / error）",
	}, []string{"result"})
	groupSendSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "hmdp_im_group_send_seconds",
		Help:    "群消息发送耗时（含数据库事务提交）",
		Buckets: prometheus.DefBuckets,
	})
	groupPublishErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_im_group_publish_errors_total",
		Help: "群消息跨副本广播发布失败次数（消息已落库，接收方重连/拉历史补齐）",
	})
	groupPublishQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_im_group_publish_queue_depth",
		Help: "群消息异步发布队列当前积压条数",
	})
	groupFrames = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_im_group_frames_total",
		Help: "本副本收到的群广播帧处理结果（delivered / no_local_connection / queue_full / bad_payload）",
	}, []string{"result"})
	groupReads = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_im_group_reads_total",
		Help: "群已读上报结果（advanced / noop / rejected / rate_limited / error）",
	}, []string{"result"})
	groupReadCountSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "hmdp_im_group_readcount_queries_seconds",
		Help:    "群消息已读人数/名单查询耗时",
		Buckets: prometheus.DefBuckets,
	})
	groupUnreadSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "hmdp_im_group_unread_queries_seconds",
		Help:    "群未读/群列表查询耗时",
		Buckets: prometheus.DefBuckets,
	})
	groupMemberCountDrift = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_im_group_member_count_drift",
		Help: "member_count 与 active 成员行数不一致的群数量（周期巡检）",
	})
	wsSlowDisconnects = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_im_ws_slow_disconnects_total",
		Help: "WebSocket 慢客户端发送队列满被断开的次数",
	})
	rateLimitFallbacks = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hmdp_im_rate_limit_fallbacks_total",
		Help: "Redis 限流不可用、降级为本机令牌桶的次数",
	})
)

func init() {
	for _, r := range []string{"sent", "duplicate", "rejected", "not_member", "rate_limited", "error"} {
		groupMessages.WithLabelValues(r)
	}
	for _, r := range []string{"delivered", "no_local_connection", "queue_full", "bad_payload"} {
		groupFrames.WithLabelValues(r)
	}
	for _, r := range []string{"advanced", "noop", "rejected", "rate_limited", "error"} {
		groupReads.WithLabelValues(r)
	}
	groupPublishQueueDepth.Set(0)
	groupMemberCountDrift.Set(0)
}
