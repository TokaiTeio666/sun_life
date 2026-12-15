package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"hmdp/pkg/wsx"
)

var (
	wsConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hmdp_im_ws_connections",
		Help: "本副本当前持有的 WebSocket 连接数",
	})
	realtimeFrames = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hmdp_im_realtime_frames_total",
		Help: "本副本收到的实时广播帧处理结果（delivered 有本地连接 / no_local_connection 接收方不在本副本 / bad_payload 消息格式错误）",
	}, []string{"result"})
)

func init() {
	for _, r := range []string{"delivered", "no_local_connection", "bad_payload"} {
		realtimeFrames.WithLabelValues(r)
	}
}

// client 一条 WebSocket 连接。写操作统一由 writeLoop 串行执行：
// Pub/Sub 投递、ping、错误提示都只是往 send 里塞一条已序列化的 JSON。
type client struct {
	userID int64
	conn   *wsx.Conn
	send   chan []byte
	done   chan struct{}
	once   sync.Once
	ping   time.Duration
}

func newClient(userID int64, conn *wsx.Conn, ping time.Duration) *client {
	return &client{
		userID: userID,
		conn:   conn,
		send:   make(chan []byte, 64),
		done:   make(chan struct{}),
		ping:   ping,
	}
}

func (c *client) enqueue(payload []byte) bool {
	select {
	case <-c.done:
		return false
	default:
	}
	select {
	case c.send <- payload:
		return true
	default:
		// 发送队列满：客户端读得太慢，主动断开，等它重连后按 id 拉历史。
		// 异步关闭：stop 里可能等在写锁上（慢客户端），不能阻塞 Pub/Sub 订阅协程。
		slog.Warn("WebSocket 发送队列已满，断开连接", "userId", c.userID)
		wsSlowDisconnects.Inc()
		go c.stop(wsx.CloseGoingAway, "发送过慢")
		return false
	}
}

func (c *client) sendJSON(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		return false
	}
	return c.enqueue(b)
}

// writeLoop 独占写端：业务消息与 ping 不会交错，保持帧边界。
func (c *client) writeLoop(ctx context.Context) {
	ticker := time.NewTicker(c.ping)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			c.stop(wsx.CloseGoingAway, "服务停机")
			return
		case <-c.done:
			return
		case payload := <-c.send:
			if err := c.conn.WriteJSON(payload); err != nil {
				c.stop(wsx.CloseInternalError, "写失败")
				return
			}
		case <-ticker.C:
			if err := c.conn.Ping(); err != nil {
				c.stop(wsx.CloseInternalError, "ping 失败")
				return
			}
		}
	}
}

func (c *client) stop(code int, text string) {
	c.once.Do(func() {
		close(c.done)
		if c.conn != nil {
			_ = c.conn.CloseWith(code, text)
		}
	})
}

// hub 本副本的连接注册表。分布式投递的分工：
// 每个副本只持有连到自己的连接；跨副本由 Redis Pub/Sub 广播，各副本各自投递本地连接。
type hub struct {
	mu    sync.RWMutex
	conns map[int64]map[*client]struct{}
}

func newHub() *hub {
	return &hub{conns: make(map[int64]map[*client]struct{})}
}

func (h *hub) add(c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.conns[c.userID]
	if set == nil {
		set = make(map[*client]struct{})
		h.conns[c.userID] = set
	}
	set[c] = struct{}{}
	wsConnections.Inc()
}

func (h *hub) remove(c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.conns[c.userID]
	if _, ok := set[c]; !ok {
		return
	}
	delete(set, c)
	if len(set) == 0 {
		delete(h.conns, c.userID)
	}
	wsConnections.Dec()
}

// deliver 把已序列化的帧投给该用户在本副本的所有连接，返回成功入队的连接数。
func (h *hub) deliver(userID int64, payload []byte) int {
	h.mu.RLock()
	set := h.conns[userID]
	targets := make([]*client, 0, len(set))
	for c := range set {
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	n := 0
	for _, c := range targets {
		if c.enqueue(payload) {
			n++
		}
	}
	return n
}

// deliverMany 一次读锁批量投递给多个用户的本机连接（群消息扇出用），避免 500 次加锁。
func (h *hub) deliverMany(userIDs []int64, payload []byte) int {
	h.mu.RLock()
	targets := make([]*client, 0)
	for _, uid := range userIDs {
		for c := range h.conns[uid] {
			targets = append(targets, c)
		}
	}
	h.mu.RUnlock()
	n := 0
	for _, c := range targets {
		if c.enqueue(payload) {
			n++
		}
	}
	return n
}

func (h *hub) closeAll(code int, text string) {
	h.mu.RLock()
	all := make([]*client, 0, len(h.conns))
	for _, set := range h.conns {
		for c := range set {
			all = append(all, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range all {
		c.stop(code, text)
	}
}

func (h *hub) size() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n := 0
	for _, set := range h.conns {
		n += len(set)
	}
	return n
}
