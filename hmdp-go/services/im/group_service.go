package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	rlSendUserRate       = 5.0
	rlSendUserBurst      = 10
	rlSendUserGroupRate  = 2.0
	rlSendUserGroupBurst = 5
	rlSendGroupRate      = 50.0
	rlSendGroupBurst     = 100
	rlReadRate           = 2.0
	rlReadBurst          = 5
	rlReadTotalRate      = 10.0
	rlReadTotalBurst     = 20
	rlReadCountsRate     = 10.0
	rlReadCountsBurst    = 20
	rlReadListRate       = 10.0
	rlReadListBurst      = 20
)

func wrapGroupErr(err error) error {
	if err == nil {
		return nil
	}
	var ve validationError
	if errors.As(err, &ve) {
		return err
	}
	switch {
	case errors.Is(err, errGroupUnavailable):
		return validationError{"群不存在或无权访问"}
	case errors.Is(err, errGroupDissolved):
		return validationError{"群已解散"}
	case errors.Is(err, errNotMember):
		return validationError{"你不在该群聊中"}
	case errors.Is(err, errPermissionDenied):
		return validationError{"无权限执行该操作"}
	case errors.Is(err, errCannotKickOwner):
		return validationError{"不能踢出群主"}
	case errors.Is(err, errOwnerCannotLeave):
		return validationError{"群主请先转让群主或解散群"}
	case errors.Is(err, errTargetNotMember):
		return validationError{"目标用户不在群中"}
	case errors.Is(err, errMessageNotFound):
		return validationError{"消息不存在或不属于该群"}
	case errors.Is(err, errInvalidReadTarget):
		return validationError{"已读消息不属于该群"}
	default:
		return err
	}
}

func (s *service) normalizeGroupName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", validationError{"群名不能为空"}
	}
	if strings.ContainsRune(name, 0) {
		return "", validationError{"群名包含非法字符"}
	}
	if utf8.RuneCountInString(name) > 64 {
		return "", validationError{"群名过长"}
	}
	return name, nil
}

func normalizeIDs(ids []int64) []int64 {
	out := make([]int64, 0, len(ids))
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func (s *service) allow(ctx context.Context, key string, rate float64, burst int) bool {
	return s.limiter.Allow(ctx, key, rate, burst)
}

func classifyGroupSendErr(err error) string {
	if errors.Is(err, errNotMember) || errors.Is(err, errGroupUnavailable) {
		return "not_member"
	}
	if errors.Is(err, errGroupDissolved) {
		return "rejected"
	}
	var ve validationError
	if errors.As(err, &ve) {
		return "rejected"
	}
	return "error"
}

func classifyGroupReadErr(err error) string {
	var ve validationError
	if errors.As(err, &ve) || errors.Is(err, errGroupDissolved) {
		return "rejected"
	}
	if errors.Is(err, errGroupUnavailable) || errors.Is(err, errNotMember) || errors.Is(err, errInvalidReadTarget) {
		return "rejected"
	}
	return "error"
}

// ---------------------------------------------------------------- 群与成员

func (s *service) CreateGroup(ctx context.Context, ownerID int64, name string, memberIDs []int64) (Group, error) {
	name, err := s.normalizeGroupName(name)
	if err != nil {
		return Group{}, err
	}
	ids := normalizeIDs(memberIDs)
	members := make([]int64, 0, len(ids)+1)
	seen := map[int64]struct{}{ownerID: {}}
	members = append(members, ownerID)
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		members = append(members, id)
	}
	if len(members) > s.groupMax() {
		return Group{}, validationError{fmt.Sprintf("群成员不能超过 %d 人", s.groupMax())}
	}
	g, err := s.store.CreateGroup(ctx, ownerID, name, members)
	if err != nil {
		return Group{}, wrapGroupErr(err)
	}
	return g, nil
}

func (s *service) ListGroups(ctx context.Context, userID int64, limit int) ([]Group, error) {
	start := time.Now()
	list, err := s.store.ListMyGroups(ctx, userID, limit)
	groupUnreadSeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		return nil, wrapGroupErr(err)
	}
	return list, nil
}

func (s *service) GetGroup(ctx context.Context, groupID, userID int64) (Group, error) {
	g, err := s.store.GetGroup(ctx, groupID, userID)
	if err != nil {
		return Group{}, wrapGroupErr(err)
	}
	return g, nil
}

func (s *service) ListGroupMembers(ctx context.Context, groupID, viewerID, afterUserID int64, limit int) ([]GroupMember, bool, int64, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	list, hasMore, next, err := s.store.ListGroupMembers(ctx, groupID, viewerID, afterUserID, limit)
	if err != nil {
		return nil, false, 0, wrapGroupErr(err)
	}
	return list, hasMore, next, nil
}

func (s *service) AddMembers(ctx context.Context, groupID, operatorID int64, userIDs []int64) (Group, error) {
	ids := normalizeIDs(userIDs)
	if len(ids) == 0 {
		return Group{}, validationError{"请提供要添加的用户"}
	}
	g, added, err := s.store.AddGroupMembers(ctx, groupID, operatorID, ids, s.groupMax())
	if err != nil {
		return Group{}, wrapGroupErr(err)
	}
	if len(added) > 0 && s.rt != nil {
		s.rt.publishGroupMembership(ctx, groupID, added, "added", g.MemberCount)
	}
	return g, nil
}

func (s *service) KickMember(ctx context.Context, groupID, operatorID, targetID int64) (GroupMemberChangeResult, error) {
	if targetID <= 0 {
		return GroupMemberChangeResult{}, validationError{"目标用户不正确"}
	}
	res, err := s.store.RemoveMember(ctx, groupID, operatorID, targetID, false)
	if err != nil {
		return GroupMemberChangeResult{}, wrapGroupErr(err)
	}
	if s.rt != nil {
		s.rt.publishGroupMembership(ctx, groupID, []int64{targetID}, "removed", res.MemberCount)
	}
	return res, nil
}

func (s *service) LeaveGroup(ctx context.Context, groupID, userID int64) (GroupMemberChangeResult, error) {
	res, err := s.store.RemoveMember(ctx, groupID, userID, userID, true)
	if err != nil {
		return GroupMemberChangeResult{}, wrapGroupErr(err)
	}
	if s.rt != nil {
		s.rt.publishGroupMembership(ctx, groupID, []int64{userID}, "removed", res.MemberCount)
	}
	return res, nil
}

func (s *service) TransferOwner(ctx context.Context, groupID, operatorID, newOwnerID int64) (Group, error) {
	if newOwnerID <= 0 {
		return Group{}, validationError{"新群主不能为空"}
	}
	if newOwnerID == operatorID {
		return Group{}, validationError{"不能转让给自己"}
	}
	if err := s.store.TransferOwner(ctx, groupID, operatorID, newOwnerID); err != nil {
		return Group{}, wrapGroupErr(err)
	}
	g, err := s.store.GetGroup(ctx, groupID, operatorID)
	if err != nil {
		return Group{}, wrapGroupErr(err)
	}
	return g, nil
}

func (s *service) DissolveGroup(ctx context.Context, groupID, operatorID int64) error {
	members, err := s.store.DissolveGroup(ctx, groupID, operatorID)
	if err != nil {
		return wrapGroupErr(err)
	}
	if s.rt != nil && len(members) > 0 {
		s.rt.publishGroupMembership(ctx, groupID, members, "dissolved", 0)
	}
	return nil
}

// ---------------------------------------------------------------- 群消息

func (s *service) SendGroup(ctx context.Context, groupID, fromID int64, content, clientMsgID string) (GroupMessage, bool, error) {
	start := time.Now()
	defer func() { groupSendSeconds.Observe(time.Since(start).Seconds()) }()

	content, err := s.normalizeContent(content, clientMsgID)
	if err != nil {
		groupMessages.WithLabelValues("rejected").Inc()
		return GroupMessage{}, false, err
	}
	clientMsgID = strings.TrimSpace(clientMsgID)
	if !s.allow(ctx, fmt.Sprintf("im:rl:send:user:%d", fromID), rlSendUserRate, rlSendUserBurst) ||
		!s.allow(ctx, fmt.Sprintf("im:rl:send:ug:%d:%d", fromID, groupID), rlSendUserGroupRate, rlSendUserGroupBurst) ||
		!s.allow(ctx, fmt.Sprintf("im:rl:send:group:%d", groupID), rlSendGroupRate, rlSendGroupBurst) {
		groupMessages.WithLabelValues("rate_limited").Inc()
		return GroupMessage{}, false, validationError{"发送过于频繁，请稍后再试"}
	}
	msg, duplicate, err := s.store.SendGroupMessage(ctx, groupID, fromID, content, clientMsgID)
	if err != nil {
		groupMessages.WithLabelValues(classifyGroupSendErr(err)).Inc()
		return GroupMessage{}, false, wrapGroupErr(err)
	}
	if duplicate {
		groupMessages.WithLabelValues("duplicate").Inc()
		return msg, true, nil
	}
	groupMessages.WithLabelValues("sent").Inc()

	if s.rt != nil {
		memberIDs, err := s.store.ActiveMemberIDs(ctx, groupID)
		if err != nil {
			slog.WarnContext(ctx, "查询群成员失败，跳过实时广播", "groupId", groupID, "messageId", msg.ID, "err", err)
		} else if len(memberIDs) > 0 {
			s.rt.publishGroupMessage(ctx, groupID, memberIDs, msg)
		}
	}
	return msg, false, nil
}

func (s *service) GroupHistory(ctx context.Context, groupID, viewerID, beforeID, afterID int64, limit int) (GroupHistoryResult, error) {
	if beforeID > 0 && afterID > 0 {
		return GroupHistoryResult{}, validationError{"beforeId 和 afterId 不能同时指定"}
	}
	if limit <= 0 || limit > 100 {
		limit = s.history
	}
	if limit <= 0 {
		limit = 20
	}
	res, err := s.store.GroupHistory(ctx, groupID, viewerID, beforeID, afterID, limit)
	if err != nil {
		return GroupHistoryResult{}, wrapGroupErr(err)
	}
	start := time.Now()
	cursors, err := s.store.GroupMemberCursors(ctx, groupID)
	if err != nil {
		return GroupHistoryResult{}, err
	}
	applyReadCounts(res.List, cursors, viewerID, s.readVisibility())
	groupReadCountSeconds.Observe(time.Since(start).Seconds())
	return res, nil
}

func (s *service) MarkGroupRead(ctx context.Context, groupID, userID, targetID int64) (GroupReadResult, error) {
	if !s.allow(ctx, fmt.Sprintf("im:rl:read:ug:%d:%d", userID, groupID), rlReadRate, rlReadBurst) ||
		!s.allow(ctx, fmt.Sprintf("im:rl:read:user:%d", userID), rlReadTotalRate, rlReadTotalBurst) {
		groupReads.WithLabelValues("rate_limited").Inc()
		return GroupReadResult{}, validationError{"操作过于频繁，请稍后再试"}
	}
	res, err := s.store.MarkGroupRead(ctx, groupID, userID, targetID)
	if err != nil {
		groupReads.WithLabelValues(classifyGroupReadErr(err)).Inc()
		return GroupReadResult{}, wrapGroupErr(err)
	}
	if res.Advanced {
		groupReads.WithLabelValues("advanced").Inc()
		if s.rt != nil {
			s.rt.publishGroupRead(ctx, groupID, userID, res.PreviousLastReadMessageID, res.LastReadMessageID)
		}
	} else {
		groupReads.WithLabelValues("noop").Inc()
	}
	return res, nil
}

func (s *service) GroupReadCounts(ctx context.Context, groupID, viewerID int64, messageIDs []int64) ([]MessageReadCount, error) {
	if len(messageIDs) == 0 {
		return nil, validationError{"messageIds 不能为空"}
	}
	if len(messageIDs) > 50 {
		return nil, validationError{"一次最多查询 50 条消息"}
	}
	if !s.allow(ctx, fmt.Sprintf("im:rl:counts:user:%d", viewerID), rlReadCountsRate, rlReadCountsBurst) {
		return nil, validationError{"操作过于频繁，请稍后再试"}
	}
	start := time.Now()
	list, err := s.store.GroupReadCounts(ctx, groupID, viewerID, messageIDs)
	groupReadCountSeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		return nil, wrapGroupErr(err)
	}
	return list, nil
}

func (s *service) GroupReadList(ctx context.Context, groupID, viewerID, messageID int64, typ string, cursor int64, limit int) (ReadList, error) {
	if typ == "" {
		typ = "read"
	}
	if typ != "read" && typ != "unread" {
		return ReadList{}, validationError{"type 只能是 read 或 unread"}
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if !s.allow(ctx, fmt.Sprintf("im:rl:readers:user:%d", viewerID), rlReadListRate, rlReadListBurst) {
		return ReadList{}, validationError{"操作过于频繁，请稍后再试"}
	}
	start := time.Now()
	res, err := s.store.GroupReadList(ctx, groupID, viewerID, messageID, typ, cursor, limit)
	groupReadCountSeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		return ReadList{}, wrapGroupErr(err)
	}
	return res, nil
}

// UnreadTotals 私信未读 + 群未读。
func (s *service) UnreadTotals(ctx context.Context, userID int64) (private, group int64, err error) {
	private, err = s.store.UnreadTotal(ctx, userID)
	if err != nil {
		return 0, 0, err
	}
	start := time.Now()
	group, err = s.store.GroupUnreadTotal(ctx, userID)
	groupUnreadSeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		return 0, 0, err
	}
	return private, group, nil
}

func (s *service) GroupMemberDrift(ctx context.Context) (int64, error) {
	return s.store.GroupMemberCountDrift(ctx)
}
