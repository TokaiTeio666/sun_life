package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/keys"
)

var publishErrors = promauto.NewCounter(prometheus.CounterOpts{
	Name: "hmdp_im_publish_errors_total",
	Help: "跨副本实时广播发布失败次数（消息已落库，接收方重连/拉取历史时补齐）",
})

// realtimeEnvelope 是私信 Pub/Sub 上的一条广播：投给哪个用户、以及原样转发给客户端的帧。
// 各副本都收到同一条广播，只有持有该用户连接的副本能真正投出去（deliver 返回 >0）。
type realtimeEnvelope struct {
	UserID int64           `json:"userId"`
	Frame  json.RawMessage `json:"frame"`
}

// groupEnvelope 是群消息广播：groupId + 发送时刻的活跃成员 ID 快照 + 客户端帧。
// 一条群消息只 PUBLISH 一次，各副本按本地连接过滤后投递。
type groupEnvelope struct {
	GroupID int64           `json:"groupId"`
	UserIDs []int64         `json:"userIds"`
	Frame   json.RawMessage `json:"frame"`
}

type realtime struct {
	rdb        *redis.Client
	hub        *hub
	enabled    bool
	groupQueue chan []byte
}

func newRealtime(rdb *redis.Client, h *hub, enabled bool) *realtime {
	return &realtime{
		rdb:        rdb,
		hub:        h,
		enabled:    enabled,
		groupQueue: make(chan []byte, 1024),
	}
}

func (rt *realtime) publish(ctx context.Context, userID int64, frame []byte) error {
	if !rt.enabled {
		return nil
	}
	env, err := json.Marshal(realtimeEnvelope{UserID: userID, Frame: frame})
	if err != nil {
		return err
	}
	return rt.rdb.Publish(ctx, keys.IMChannel, env).Err()
}

// publishMessage 把新消息推给接收方；同时给发送方的其他在线设备推一份 self=true 的副本，
// 让同一账号的多个标签页 / 设备保持一致（发送设备自己按 messageId 去重）。
func (rt *realtime) publishMessage(ctx context.Context, msg Message) {
	frame, err := json.Marshal(map[string]any{"type": "message", "message": msg})
	if err != nil {
		return
	}
	if err := rt.publish(ctx, msg.ToID, frame); err != nil {
		publishErrors.Inc()
		slog.WarnContext(ctx, "私信实时广播失败，接收方将在下次拉取时补齐", "messageId", msg.ID, "toUserId", msg.ToID, "err", err)
	}
	if msg.FromID == msg.ToID {
		return
	}
	selfFrame, err := json.Marshal(map[string]any{"type": "message", "message": msg, "self": true})
	if err != nil {
		return
	}
	if err := rt.publish(ctx, msg.FromID, selfFrame); err != nil {
		publishErrors.Inc()
		slog.WarnContext(ctx, "私信多端同步广播失败", "messageId", msg.ID, "fromUserId", msg.FromID, "err", err)
	}
}

// publishRead 多端已读同步：同一账号在其他设备上的未读角标也要清零。
func (rt *realtime) publishRead(ctx context.Context, userID, peerID int64) {
	frame, err := json.Marshal(map[string]any{"type": "read", "peerId": peerID})
	if err != nil {
		return
	}
	if err := rt.publish(ctx, userID, frame); err != nil {
		publishErrors.Inc()
		slog.WarnContext(ctx, "已读状态广播失败", "userId", userID, "peerId", peerID, "err", err)
	}
}

// publishGroupMessage 把群消息帧异步发布到群频道。ACK 不等待 Redis：
// 队列满或发布失败只影响实时性，客户端重连/拉历史补齐。
func (rt *realtime) publishGroupMessage(ctx context.Context, groupID int64, userIDs []int64, msg GroupMessage) {
	if !rt.enabled || rt.groupQueue == nil {
		return
	}
	frame, err := json.Marshal(map[string]any{"type": "group_message", "groupId": groupID, "message": msg})
	if err != nil {
		return
	}
	env, err := json.Marshal(groupEnvelope{GroupID: groupID, UserIDs: userIDs, Frame: frame})
	if err != nil {
		return
	}
	select {
	case rt.groupQueue <- env:
		groupPublishQueueDepth.Set(float64(len(rt.groupQueue)))
	default:
		groupPublishErrors.Inc()
		groupPublishQueueDepth.Set(float64(len(rt.groupQueue)))
		slog.WarnContext(ctx, "群消息发布队列已满，丢弃实时帧，客户端将拉历史补齐", "groupId", groupID, "messageId", msg.ID)
	}
}

func (rt *realtime) groupPublishLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case payload := <-rt.groupQueue:
			groupPublishQueueDepth.Set(float64(len(rt.groupQueue)))
			pctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			err := rt.rdb.Publish(pctx, keys.IMGroupChannel, payload).Err()
			cancel()
			if err != nil {
				groupPublishErrors.Inc()
				slog.WarnContext(ctx, "群消息广播发布失败，客户端将拉历史补齐", "err", err)
			}
		}
	}
}

// publishGroupRead 群已读只同步该用户自己的设备（多端），不向全群广播。
func (rt *realtime) publishGroupRead(ctx context.Context, groupID, userID, previous, current int64) {
	if !rt.enabled {
		return
	}
	frame, err := json.Marshal(map[string]any{
		"type":                      "group_read",
		"groupId":                   groupID,
		"userId":                    userID,
		"previousLastReadMessageId": previous,
		"lastReadMessageId":         current,
	})
	if err != nil {
		return
	}
	if err := rt.publish(ctx, userID, frame); err != nil {
		publishErrors.Inc()
		slog.WarnContext(ctx, "群已读多端同步广播失败", "groupId", groupID, "userId", userID, "err", err)
	}
}

// publishGroupMembership 通知被添加/移除/解散影响的用户刷新群列表或关闭群窗口。
func (rt *realtime) publishGroupMembership(ctx context.Context, groupID int64, userIDs []int64, action string, memberCount int32) {
	if !rt.enabled {
		return
	}
	for _, uid := range userIDs {
		frame, err := json.Marshal(map[string]any{
			"type":        "group_membership",
			"groupId":     groupID,
			"action":      action,
			"userId":      uid,
			"memberCount": memberCount,
		})
		if err != nil {
			continue
		}
		if err := rt.publish(ctx, uid, frame); err != nil {
			publishErrors.Inc()
			slog.WarnContext(ctx, "群成员变更通知失败", "groupId", groupID, "userId", uid, "action", action, "err", err)
		}
	}
}

// run 订阅私信与群消息广播频道，收到后投递给本副本上的连接。
// go-redis 的 PubSub 断线自动重连。
func (rt *realtime) run(ctx context.Context) {
	if !rt.enabled {
		return
	}
	go rt.groupPublishLoop(ctx)
	sub := rt.rdb.Subscribe(ctx, keys.IMChannel, keys.IMGroupChannel)
	defer sub.Close()
	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if msg.Channel == keys.IMGroupChannel {
				rt.handleGroupEnvelope(msg.Payload)
				continue
			}
			var env realtimeEnvelope
			if err := json.Unmarshal([]byte(msg.Payload), &env); err != nil || env.UserID <= 0 || len(env.Frame) == 0 {
				realtimeFrames.WithLabelValues("bad_payload").Inc()
				continue
			}
			if n := rt.hub.deliver(env.UserID, env.Frame); n > 0 {
				realtimeFrames.WithLabelValues("delivered").Inc()
			} else {
				realtimeFrames.WithLabelValues("no_local_connection").Inc()
			}
		}
	}
}

func (rt *realtime) handleGroupEnvelope(payload string) {
	var env groupEnvelope
	if err := json.Unmarshal([]byte(payload), &env); err != nil || env.GroupID <= 0 || len(env.UserIDs) == 0 || len(env.Frame) == 0 {
		groupFrames.WithLabelValues("bad_payload").Inc()
		return
	}
	if n := rt.hub.deliverMany(env.UserIDs, env.Frame); n > 0 {
		groupFrames.WithLabelValues("delivered").Inc()
	} else {
		groupFrames.WithLabelValues("no_local_connection").Inc()
	}
}
