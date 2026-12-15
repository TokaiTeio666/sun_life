package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"hmdp/pkg/keys"
)

func TestHubDeliverOnlyToLocalConnections(t *testing.T) {
	h := newHub()
	c1 := newClient(7, nil, time.Minute)
	c2 := newClient(7, nil, time.Minute)
	c3 := newClient(8, nil, time.Minute)
	h.add(c1)
	h.add(c2)
	h.add(c3)
	defer h.closeAll(1000, "test")

	if got := h.deliver(7, []byte("hello")); got != 2 {
		t.Fatalf("用户 7 应投递 2 个连接，得到 %d", got)
	}
	for _, c := range []*client{c1, c2} {
		select {
		case got := <-c.send:
			if string(got) != "hello" {
				t.Fatalf("payload = %q", got)
			}
		default:
			t.Fatal("本地连接没有收到消息")
		}
	}
	select {
	case <-c3.send:
		t.Fatal("不应投递给其他用户的连接")
	default:
	}

	h.remove(c1)
	h.remove(c2)
	if got := h.deliver(7, []byte("offline")); got != 0 {
		t.Fatalf("全部断开后应投递 0 个连接，得到 %d", got)
	}
	if h.size() != 1 {
		t.Fatalf("size = %d, want 1", h.size())
	}
}

func TestHubQueueFullDropsSlowClient(t *testing.T) {
	h := newHub()
	c := newClient(1, nil, time.Minute)
	h.add(c)
	defer h.remove(c)
	// 塞满队列（容量 64）
	for i := 0; i < cap(c.send); i++ {
		if !c.enqueue([]byte("x")) {
			t.Fatalf("第 %d 条不应失败", i)
		}
	}
	if got := h.deliver(1, []byte("overflow")); got != 0 {
		t.Fatalf("队列满时 deliver = %d, want 0", got)
	}
	select {
	case <-c.done:
	case <-time.After(time.Second):
		t.Fatal("队列满的慢客户端应被断开")
	}
}

func waitSubscribed(t *testing.T, rdb *redis.Client) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n, err := rdb.PubSubNumSub(context.Background(), keys.IMChannel).Result()
		if err == nil && n[keys.IMChannel] >= 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("Pub/Sub 订阅未就绪")
}

func TestRealtimePublishesAcrossInstances(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	h := newHub()
	c := newClient(42, nil, time.Minute)
	h.add(c)
	defer h.closeAll(1000, "test")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := newRealtime(rdb, h, true)
	go rt.run(ctx)
	waitSubscribed(t, rdb)

	msg := Message{ID: 9, FromID: 1, ToID: 42, Content: "跨副本"}
	rt.publishMessage(ctx, msg)

	select {
	case payload := <-c.send:
		var frame struct {
			Type    string  `json:"type"`
			Message Message `json:"message"`
		}
		if err := json.Unmarshal(payload, &frame); err != nil {
			t.Fatal(err)
		}
		if frame.Type != "message" || frame.Message.ID != 9 || frame.Message.Content != "跨副本" {
			t.Fatalf("frame = %+v", frame)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未收到跨副本投递的帧")
	}
}

func TestServiceValidation(t *testing.T) {
	svc := &service{maxLen: 5}
	cases := []struct {
		name    string
		from    int64
		to      int64
		content string
		cid     string
		ok      bool
	}{
		{"正常", 1, 2, " hi ", "", true},
		{"空内容", 1, 2, "   ", "", false},
		{"发给自己", 1, 1, "hi", "", false},
		{"接收人为空", 1, 0, "hi", "", false},
		{"过长", 1, 2, "一二三四五六", "", false},
		{"控制字符", 1, 2, "a\x00b", "", false},
		{"clientMsgId 过长", 1, 2, "hi", string(make([]byte, 65)), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := svc.normalize(tc.from, tc.to, tc.content, tc.cid)
			if tc.ok && err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatal("应为参数错误")
			}
			if tc.ok && got != "hi" {
				t.Fatalf("content = %q, want trimmed", got)
			}
		})
	}
}
