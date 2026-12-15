package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"hmdp/pkg/common"
	"hmdp/pkg/web"
)

func (h *handler) failOrErr(err error) (*common.Result, error) {
	if msg, ok := asValidation(err); ok {
		return common.Fail(msg), nil
	}
	return nil, err
}

func decodeOptionalJSON(r *http.Request, v any) error {
	if r.Body == nil {
		return nil
	}
	err := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20)).Decode(v)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return web.BadRequest("请求体格式错误: %v", err)
	}
	return nil
}

// ---------------------------------------------------------------- 群与成员

type createGroupRequest struct {
	Name      string  `json:"name"`
	MemberIDs []int64 `json:"memberIds"`
}

func (h *handler) createGroup(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	var req createGroupRequest
	if err := web.DecodeJSON(r, &req); err != nil {
		return nil, err
	}
	g, err := h.svc.CreateGroup(r.Context(), web.CurrentUser(r).ID, req.Name, req.MemberIDs)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(g), nil
}

func (h *handler) listGroups(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	limit, err := web.QueryInt(r, "limit", h.svc.convMax)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = h.svc.convMax
	}
	if limit <= 0 {
		limit = 50
	}
	list, err := h.svc.ListGroups(r.Context(), web.CurrentUser(r).ID, limit)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(list), nil
}

func (h *handler) getGroup(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	g, err := h.svc.GetGroup(r.Context(), groupID, web.CurrentUser(r).ID)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(g), nil
}

func (h *handler) listGroupMembers(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	cursor, err := web.QueryInt64(r, "cursor", 0)
	if err != nil {
		return nil, err
	}
	limit, err := web.QueryInt(r, "limit", 100)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	list, hasMore, next, err := h.svc.ListGroupMembers(r.Context(), groupID, web.CurrentUser(r).ID, cursor, limit)
	if err != nil {
		return h.failOrErr(err)
	}
	ids := make([]int64, len(list))
	for i := range list {
		ids[i] = list[i].UserID
	}
	users := h.users.Users(r.Context(), ids)
	for i := range list {
		u, ok := users[list[i].UserID]
		if !ok {
			u = placeholderUser(list[i].UserID)
		}
		list[i].User = u
	}
	return common.OK(struct {
		List       []GroupMember `json:"list"`
		HasMore    bool          `json:"hasMore"`
		NextCursor int64         `json:"nextCursor,omitempty"`
	}{list, hasMore, next}), nil
}

type addGroupMembersRequest struct {
	UserIDs []int64 `json:"userIds"`
}

func (h *handler) addGroupMembers(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	var req addGroupMembersRequest
	if err := web.DecodeJSON(r, &req); err != nil {
		return nil, err
	}
	g, err := h.svc.AddMembers(r.Context(), groupID, web.CurrentUser(r).ID, req.UserIDs)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(g), nil
}

func (h *handler) kickGroupMember(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	targetID, err := web.PathInt64(r, "userId")
	if err != nil {
		return nil, err
	}
	res, err := h.svc.KickMember(r.Context(), groupID, web.CurrentUser(r).ID, targetID)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(res), nil
}

func (h *handler) leaveGroup(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	res, err := h.svc.LeaveGroup(r.Context(), groupID, web.CurrentUser(r).ID)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(res), nil
}

type transferGroupOwnerRequest struct {
	UserID int64 `json:"userId"`
}

func (h *handler) transferGroupOwner(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	var req transferGroupOwnerRequest
	if err := web.DecodeJSON(r, &req); err != nil {
		return nil, err
	}
	g, err := h.svc.TransferOwner(r.Context(), groupID, web.CurrentUser(r).ID, req.UserID)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(g), nil
}

func (h *handler) dissolveGroup(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	if err := h.svc.DissolveGroup(r.Context(), groupID, web.CurrentUser(r).ID); err != nil {
		return h.failOrErr(err)
	}
	return common.OKEmpty(), nil
}

// ---------------------------------------------------------------- 群消息与已读

type groupSendRequest struct {
	Content     string `json:"content"`
	ClientMsgID string `json:"clientMsgId"`
}

func (h *handler) sendGroupMessage(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	var req groupSendRequest
	if err := web.DecodeJSON(r, &req); err != nil {
		return nil, err
	}
	msg, duplicate, err := h.svc.SendGroup(r.Context(), groupID, web.CurrentUser(r).ID, req.Content, req.ClientMsgID)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(struct {
		Message   GroupMessage `json:"message"`
		Duplicate bool         `json:"duplicate"`
	}{msg, duplicate}), nil
}

func (h *handler) groupHistory(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	beforeID, err := web.QueryInt64(r, "beforeId", 0)
	if err != nil {
		return nil, err
	}
	afterID, err := web.QueryInt64(r, "afterId", 0)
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
	res, err := h.svc.GroupHistory(r.Context(), groupID, web.CurrentUser(r).ID, beforeID, afterID, limit)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(res), nil
}

type groupReadRequest struct {
	LastReadMessageID int64 `json:"lastReadMessageId"`
}

func (h *handler) markGroupRead(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	var req groupReadRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		return nil, err
	}
	res, err := h.svc.MarkGroupRead(r.Context(), groupID, web.CurrentUser(r).ID, req.LastReadMessageID)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(res), nil
}

type groupReadCountsRequest struct {
	MessageIDs []int64 `json:"messageIds"`
}

func (h *handler) groupReadCounts(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	var req groupReadCountsRequest
	if err := web.DecodeJSON(r, &req); err != nil {
		return nil, err
	}
	list, err := h.svc.GroupReadCounts(r.Context(), groupID, web.CurrentUser(r).ID, req.MessageIDs)
	if err != nil {
		return h.failOrErr(err)
	}
	return common.OK(list), nil
}

func (h *handler) groupReadList(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	groupID, err := web.PathInt64(r, "groupId")
	if err != nil {
		return nil, err
	}
	messageID, err := web.PathInt64(r, "messageId")
	if err != nil {
		return nil, err
	}
	typ := r.URL.Query().Get("type")
	cursor, err := web.QueryInt64(r, "cursor", 0)
	if err != nil {
		return nil, err
	}
	limit, err := web.QueryInt(r, "limit", 50)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	res, err := h.svc.GroupReadList(r.Context(), groupID, web.CurrentUser(r).ID, messageID, typ, cursor, limit)
	if err != nil {
		return h.failOrErr(err)
	}
	ids := make([]int64, len(res.List))
	for i := range res.List {
		ids[i] = res.List[i].UserID
	}
	users := h.users.Users(r.Context(), ids)
	for i := range res.List {
		u, ok := users[res.List[i].UserID]
		if !ok {
			u = placeholderUser(res.List[i].UserID)
		}
		res.List[i].User = u
	}
	return common.OK(res), nil
}

// ---------------------------------------------------------------- WebSocket 群指令

func (h *handler) wsGroupSend(ctx context.Context, c *client, meID int64, cmd wsCommand) {
	msg, duplicate, err := h.svc.SendGroup(ctx, cmd.GroupID, meID, cmd.Content, cmd.ClientMsgID)
	if err != nil {
		if text, ok := asValidation(err); ok {
			c.sendJSON(map[string]any{"type": "error", "clientMsgId": cmd.ClientMsgID, "errorMsg": text})
			return
		}
		slog.ErrorContext(ctx, "WebSocket 发送群消息失败", "userId", meID, "groupId", cmd.GroupID, "err", err)
		c.sendJSON(map[string]any{"type": "error", "clientMsgId": cmd.ClientMsgID, "errorMsg": "服务器异常"})
		return
	}
	c.sendJSON(map[string]any{"type": "ack", "clientMsgId": cmd.ClientMsgID, "message": msg, "duplicate": duplicate})
}

func (h *handler) wsGroupRead(ctx context.Context, c *client, meID int64, cmd wsCommand) {
	res, err := h.svc.MarkGroupRead(ctx, cmd.GroupID, meID, cmd.LastReadMessageID)
	if err != nil {
		if text, ok := asValidation(err); ok {
			c.sendJSON(map[string]any{"type": "error", "errorMsg": text})
			return
		}
		slog.ErrorContext(ctx, "WebSocket 标记群已读失败", "userId", meID, "groupId", cmd.GroupID, "err", err)
		c.sendJSON(map[string]any{"type": "error", "errorMsg": "服务器异常"})
		return
	}
	if !res.Advanced {
		// 游标推进时 service 已通过本人频道广播 group_read；未推进时直接回执当前连接
		c.sendJSON(map[string]any{
			"type":                      "group_read",
			"groupId":                   res.GroupID,
			"userId":                    meID,
			"previousLastReadMessageId": res.PreviousLastReadMessageID,
			"lastReadMessageId":         res.LastReadMessageID,
			"advanced":                  false,
		})
	}
}
