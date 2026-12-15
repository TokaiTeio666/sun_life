package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"hmdp/pkg/common"
	"hmdp/pkg/web"
	"hmdp/pkg/wsx"
)

type handler struct {
	svc       *service
	store     *store
	auth      *web.Auth
	hub       *hub
	users     *userDirectory
	wsOptions wsx.Options
}

func (h *handler) routes(rt *web.Router) {
	rt.Login("POST /im/messages", h.send)
	rt.Login("GET /im/messages", h.history)
	rt.Login("GET /im/conversations", h.conversations)
	rt.Login("POST /im/conversations/{peerId}/read", h.markRead)
	rt.Login("GET /im/unread", h.unread)

	rt.Login("POST /im/groups", h.createGroup)
	rt.Login("GET /im/groups", h.listGroups)
	rt.Login("GET /im/groups/{groupId}", h.getGroup)
	rt.Login("GET /im/groups/{groupId}/members", h.listGroupMembers)
	rt.Login("POST /im/groups/{groupId}/members", h.addGroupMembers)
	rt.Login("DELETE /im/groups/{groupId}/members/{userId}", h.kickGroupMember)
	rt.Login("POST /im/groups/{groupId}/leave", h.leaveGroup)
	rt.Login("POST /im/groups/{groupId}/owner", h.transferGroupOwner)
	rt.Login("POST /im/groups/{groupId}/dissolve", h.dissolveGroup)
	rt.Login("POST /im/groups/{groupId}/messages", h.sendGroupMessage)
	rt.Login("GET /im/groups/{groupId}/messages", h.groupHistory)
	rt.Login("POST /im/groups/{groupId}/read", h.markGroupRead)
	rt.Login("POST /im/groups/{groupId}/read-counts", h.groupReadCounts)
	rt.Login("GET /im/groups/{groupId}/messages/{messageId}/reads", h.groupReadList)
	// /im/ws 在 main 里用 rt.Raw 注册：WebSocket 握手需要 Hijack，且长连接不能计入 HTTP 耗时指标
}

// ---------------------------------------------------------------- HTTP

type sendRequest struct {
	ToUserID    int64  `json:"toUserId"`
	Content     string `json:"content"`
	ClientMsgID string `json:"clientMsgId"`
}

func (h *handler) send(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	var req sendRequest
	if err := web.DecodeJSON(r, &req); err != nil {
		return nil, err
	}
	msg, duplicate, err := h.svc.Send(r.Context(), web.CurrentUser(r).ID, req.ToUserID, req.Content, req.ClientMsgID)
	if err != nil {
		if msg, ok := asValidation(err); ok {
			return common.Fail(msg), nil
		}
		return nil, err
	}
	return common.OK(struct {
		Message   Message `json:"message"`
		Duplicate bool    `json:"duplicate"`
	}{msg, duplicate}), nil
}

type conversationView struct {
	Peer common.UserDTO `json:"peer"`
	Conversation
}

func (h *handler) conversations(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	limit, err := web.QueryInt(r, "limit", h.svc.convMax)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = h.svc.convMax
	}
	list, err := h.store.Conversations(r.Context(), web.CurrentUser(r).ID, limit)
	if err != nil {
		return nil, err
	}
	ids := make([]int64, len(list))
	for i := range list {
		ids[i] = list[i].PeerID
	}
	// 用户信息是「尽力而为」：user-service 不可用时仍返回会话，昵称用占位
	users := h.users.Users(r.Context(), ids)
	out := make([]conversationView, len(list))
	for i, c := range list {
		u, ok := users[c.PeerID]
		if !ok {
			u = placeholderUser(c.PeerID)
		}
		out[i] = conversationView{Peer: u, Conversation: c}
	}
	return common.OK(out), nil
}

func (h *handler) history(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	peerID, err := web.QueryInt64Required(r, "peerId")
	if err != nil {
		return nil, err
	}
	beforeID, err := web.QueryInt64(r, "beforeId", 0)
	if err != nil {
		return nil, err
	}
	limit, err := web.QueryInt(r, "limit", h.svc.history)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		limit = h.svc.history
	}
	list, hasMore, nextBefore, err := h.store.History(r.Context(), web.CurrentUser(r).ID, peerID, beforeID, limit)
	if err != nil {
		return nil, err
	}
	return common.OK(struct {
		List       []Message `json:"list"`
		HasMore    bool      `json:"hasMore"`
		NextBefore int64     `json:"nextBefore,omitempty"`
	}{list, hasMore, nextBefore}), nil
}

func (h *handler) markRead(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	peerID, err := web.PathInt64(r, "peerId")
	if err != nil {
		return nil, err
	}
	if _, err := h.svc.MarkRead(r.Context(), web.CurrentUser(r).ID, peerID); err != nil {
		if msg, ok := asValidation(err); ok {
			return common.Fail(msg), nil
		}
		return nil, err
	}
	return common.OKEmpty(), nil
}

func (h *handler) unread(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	private, group, err := h.svc.UnreadTotals(r.Context(), web.CurrentUser(r).ID)
	if err != nil {
		return nil, err
	}
	return common.OK(struct {
		Total   int64 `json:"total"`
		Private int64 `json:"private"`
		Group   int64 `json:"group"`
	}{Total: private + group, Private: private, Group: group}), nil
}

// ---------------------------------------------------------------- WebSocket

type wsCommand struct {
	Type              string `json:"type"`
	ToUserID          int64  `json:"toUserId"`
	PeerID            int64  `json:"peerId"`
	GroupID           int64  `json:"groupId"`
	LastReadMessageID int64  `json:"lastReadMessageId"`
	Content           string `json:"content"`
	ClientMsgID       string `json:"clientMsgId"`
}

func (h *handler) websocket(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	// 浏览器 WebSocket API 不能设置请求头：token 通过 query 传；同时兼容命令行客户端走 Authorization 头
	token := r.URL.Query().Get("token")
	if token == "" {
		token = r.Header.Get("authorization")
	}
	user := h.auth.Lookup(ctx, token)
	if user == nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	conn, err := wsx.Upgrade(w, r, h.wsOptions)
	if err != nil {
		slog.WarnContext(ctx, "WebSocket 握手失败", "userId", user.ID, "err", err)
		return
	}
	c := newClient(user.ID, conn, h.wsOptions.ReadTimeout/3)
	h.hub.add(c)
	defer func() {
		h.hub.remove(c)
		c.stop(wsx.CloseNormal, "")
	}()
	go c.writeLoop(ctx)
	slog.InfoContext(ctx, "WebSocket 已连接", "userId", user.ID, "online", h.hub.size())

	privateUnread, groupUnread, _ := h.svc.UnreadTotals(ctx, user.ID)
	c.sendJSON(map[string]any{
		"type":          "ready",
		"userId":        user.ID,
		"unread":        privateUnread,
		"privateUnread": privateUnread,
		"groupUnread":   groupUnread,
		"totalUnread":   privateUnread + groupUnread,
	})

	for {
		opcode, payload, err := conn.ReadMessage()
		if err != nil {
			if !errors.Is(err, wsx.ErrClosed) {
				slog.DebugContext(ctx, "WebSocket 读结束", "userId", user.ID, "err", err)
			}
			return
		}
		if opcode != wsx.OpText {
			continue
		}
		var cmd wsCommand
		if err := json.Unmarshal(payload, &cmd); err != nil {
			c.sendJSON(map[string]any{"type": "error", "errorMsg": "消息格式错误"})
			continue
		}
		switch cmd.Type {
		case "send":
			h.wsSend(ctx, c, user.ID, cmd)
		case "read":
			h.wsRead(ctx, c, user.ID, cmd.PeerID)
		case "group_send":
			h.wsGroupSend(ctx, c, user.ID, cmd)
		case "group_read":
			h.wsGroupRead(ctx, c, user.ID, cmd)
		case "ping":
			c.sendJSON(map[string]any{"type": "pong"})
		default:
			c.sendJSON(map[string]any{"type": "error", "errorMsg": "未知指令: " + cmd.Type})
		}
	}
}

func (h *handler) wsSend(ctx context.Context, c *client, meID int64, cmd wsCommand) {
	msg, duplicate, err := h.svc.Send(ctx, meID, cmd.ToUserID, cmd.Content, cmd.ClientMsgID)
	if err != nil {
		if text, ok := asValidation(err); ok {
			c.sendJSON(map[string]any{"type": "error", "clientMsgId": cmd.ClientMsgID, "errorMsg": text})
			return
		}
		slog.ErrorContext(ctx, "WebSocket 发送私信失败", "userId", meID, "err", err)
		c.sendJSON(map[string]any{"type": "error", "clientMsgId": cmd.ClientMsgID, "errorMsg": "服务器异常"})
		return
	}
	c.sendJSON(map[string]any{"type": "ack", "clientMsgId": cmd.ClientMsgID, "message": msg, "duplicate": duplicate})
}

func (h *handler) wsRead(ctx context.Context, c *client, meID, peerID int64) {
	n, err := h.svc.MarkRead(ctx, meID, peerID)
	if err != nil {
		if text, ok := asValidation(err); ok {
			c.sendJSON(map[string]any{"type": "error", "errorMsg": text})
			return
		}
		slog.ErrorContext(ctx, "WebSocket 标记已读失败", "userId", meID, "peerId", peerID, "err", err)
		c.sendJSON(map[string]any{"type": "error", "errorMsg": "服务器异常"})
		return
	}
	c.sendJSON(map[string]any{"type": "read", "peerId": peerID, "marked": n})
}

func asValidation(err error) (string, bool) {
	var ve validationError
	if errors.As(err, &ve) {
		return ve.msg, true
	}
	return "", false
}
