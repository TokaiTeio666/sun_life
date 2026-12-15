package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestCountAudienceAndApplyReadCounts(t *testing.T) {
	cursors := []groupCursor{
		{UserID: 1, JoinMessageID: 0, LastReadMessageID: 12},  // 发送者：不计入受众
		{UserID: 2, JoinMessageID: 0, LastReadMessageID: 10},  // 已读
		{UserID: 3, JoinMessageID: 0, LastReadMessageID: 5},   // 未读
		{UserID: 4, JoinMessageID: 10, LastReadMessageID: 10}, // 入群边界 = 消息 id：旧消息不计入
		{UserID: 5, JoinMessageID: 11, LastReadMessageID: 0},  // 入群更晚：不计入
	}
	msgs := []GroupMessage{
		{ID: 10, FromID: 1, MsgType: 1},
		{ID: 12, FromID: 1, MsgType: 100}, // 系统消息不计算
	}
	applyReadCounts(msgs, cursors, 1, "own")
	if msgs[0].ReadCount == nil || msgs[0].AudienceCount == nil {
		t.Fatal("发送者自己的用户消息应填充已读人数")
	}
	if *msgs[0].ReadCount != 1 || *msgs[0].AudienceCount != 2 {
		t.Fatalf("msg10 read=%d audience=%d, want 1/2", *msgs[0].ReadCount, *msgs[0].AudienceCount)
	}
	if msgs[1].ReadCount != nil || msgs[1].AudienceCount != nil {
		t.Fatal("系统消息不应有已读回执")
	}

	// own 模式：查看别人消息不填充
	other := []GroupMessage{{ID: 10, FromID: 1, MsgType: 1}}
	applyReadCounts(other, cursors, 2, "own")
	if other[0].ReadCount != nil {
		t.Fatal("own 模式下查看他人消息不应填充回执")
	}
	// all 模式：所有消息都填充
	all := []GroupMessage{{ID: 10, FromID: 1, MsgType: 1}}
	applyReadCounts(all, cursors, 2, "all")
	if all[0].ReadCount == nil || *all[0].ReadCount != 1 || *all[0].AudienceCount != 2 {
		t.Fatalf("all 模式计数错误: %+v", all[0])
	}
}

func TestBuildReadList(t *testing.T) {
	msg := GroupMessage{ID: 10, FromID: 1, MsgType: 1}
	cursors := []groupCursor{
		{UserID: 5, JoinMessageID: 0, LastReadMessageID: 10},
		{UserID: 2, JoinMessageID: 0, LastReadMessageID: 10},
		{UserID: 3, JoinMessageID: 0, LastReadMessageID: 5},
		{UserID: 4, JoinMessageID: 10, LastReadMessageID: 10}, // 入群边界，不计入
		{UserID: 1, JoinMessageID: 0, LastReadMessageID: 10},  // 发送者，不计入
	}
	readList := buildReadList(msg, cursors, "read", 0, 10)
	if readList.ReadCount != 2 || readList.UnreadCount != 1 || readList.AudienceCount != 3 {
		t.Fatalf("counts = %+v", readList)
	}
	if len(readList.List) != 2 || readList.List[0].UserID != 2 || readList.List[1].UserID != 5 {
		t.Fatalf("read list should be sorted by user_id: %+v", readList.List)
	}
	if readList.HasMore {
		t.Fatal("不应有下一页")
	}

	unreadList := buildReadList(msg, cursors, "unread", 0, 10)
	if len(unreadList.List) != 1 || unreadList.List[0].UserID != 3 {
		t.Fatalf("unread list = %+v", unreadList.List)
	}

	// 分页：limit=1 时 hasMore=true，下一页从 nextCursor 之后继续
	page1 := buildReadList(msg, cursors, "read", 0, 1)
	if !page1.HasMore || len(page1.List) != 1 || page1.NextCursor != 2 {
		t.Fatalf("page1 = %+v", page1)
	}
	page2 := buildReadList(msg, cursors, "read", page1.NextCursor, 1)
	if page2.HasMore || len(page2.List) != 1 || page2.List[0].UserID != 5 {
		t.Fatalf("page2 = %+v", page2)
	}
}

func TestGroupServiceValidation(t *testing.T) {
	svc := &service{maxLen: 5, maxGroupMembers: 500}
	if _, err := svc.normalizeGroupName("  "); err == nil {
		t.Fatal("空群名应报错")
	}
	if _, err := svc.normalizeGroupName(strings.Repeat("群", 65)); err == nil {
		t.Fatal("超长群名应报错")
	}
	if got, err := svc.normalizeGroupName(" 测试群 "); err != nil || got != "测试群" {
		t.Fatalf("normalizeGroupName = %q, %v", got, err)
	}
	if got := normalizeIDs([]int64{0, 3, 2, 3, -1, 2}); len(got) != 2 || got[0] != 3 || got[1] != 2 {
		t.Fatalf("normalizeIDs = %v", got)
	}
	// 内容校验复用私信规则
	if _, err := svc.normalizeContent("ok", "client-1"); err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if _, err := svc.normalizeContent("123456", ""); err == nil {
		t.Fatal("超长内容应报错")
	}
}

func TestHubDeliverMany(t *testing.T) {
	h := newHub()
	c1 := newClient(7, nil, time.Minute)
	c2 := newClient(8, nil, time.Minute)
	c3 := newClient(9, nil, time.Minute)
	h.add(c1)
	h.add(c2)
	h.add(c3)
	defer h.closeAll(1000, "test")

	if got := h.deliverMany([]int64{7, 8, 9, 999}, []byte("group")); got != 3 {
		t.Fatalf("deliverMany = %d, want 3", got)
	}
	for _, c := range []*client{c1, c2, c3} {
		select {
		case got := <-c.send:
			if string(got) != "group" {
				t.Fatalf("payload = %q", got)
			}
		default:
			t.Fatal("目标用户连接未收到群帧")
		}
	}
}

func TestRealtimeGroupPublishAndDeliver(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	h := newHub()
	c := newClient(7, nil, time.Minute)
	h.add(c)
	defer h.closeAll(1000, "test")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := newRealtime(rdb, h, true)
	go rt.run(ctx)

	// 等待群频道订阅就绪
	deadline := time.Now().Add(2 * time.Second)
	for {
		n, err := rdb.PubSubNumSub(ctx, "hmdp:im:group:deliver").Result()
		if err == nil && n["hmdp:im:group:deliver"] >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("群频道订阅未就绪")
		}
		time.Sleep(10 * time.Millisecond)
	}

	rt.publishGroupMessage(ctx, 12, []int64{7, 8}, GroupMessage{ID: 501, GroupID: 12, FromID: 1, Content: "群消息"})

	select {
	case payload := <-c.send:
		var frame struct {
			Type    string       `json:"type"`
			GroupID int64        `json:"groupId"`
			Message GroupMessage `json:"message"`
		}
		if err := json.Unmarshal(payload, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.Type != "group_message" || frame.GroupID != 12 || frame.Message.ID != 501 {
			t.Fatalf("frame = %+v", frame)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未收到群消息帧")
	}

	// handleGroupEnvelope：坏 payload 计入 bad_payload，不应 panic
	rt.handleGroupEnvelope("not-json")
	rt.handleGroupEnvelope(`{"groupId":12,"userIds":[],"frame":{}}`)
}

func TestRateLimiterLocalFallback(t *testing.T) {
	now := time.Unix(1000, 0)
	rl := &rateLimiter{local: make(map[string]*tokenBucket), now: func() time.Time { return now }}
	if !rl.Allow(context.Background(), "k", 1, 2) || !rl.Allow(context.Background(), "k", 1, 2) {
		t.Fatal("burst 内应放行")
	}
	if rl.Allow(context.Background(), "k", 1, 2) {
		t.Fatal("burst 用尽应拒绝")
	}
	now = now.Add(time.Second)
	if !rl.Allow(context.Background(), "k", 1, 2) {
		t.Fatal("等待 1 秒后应恢复 1 个令牌")
	}
	var nilLimiter *rateLimiter
	if !nilLimiter.Allow(context.Background(), "k", 1, 1) {
		t.Fatal("nil limiter 应放行")
	}
}
