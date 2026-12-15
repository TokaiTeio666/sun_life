package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var (
	errGroupUnavailable  = errors.New("群不存在或无权访问")
	errGroupDissolved    = errors.New("群已解散")
	errNotMember         = errors.New("你不在该群聊中")
	errPermissionDenied  = errors.New("无权限执行该操作")
	errCannotKickOwner   = errors.New("不能踢出群主")
	errOwnerCannotLeave  = errors.New("群主请先转让群主或解散群")
	errTargetNotMember   = errors.New("目标用户不在群中")
	errMessageNotFound   = errors.New("消息不存在或不属于该群")
	errInvalidReadTarget = errors.New("已读消息不属于该群")
)

const (
	defaultGroupMaxMembers = 500
	defaultReadVisibility  = "own"
	maxGroupMessageLength  = 1000
)

func unreadCap(cnt int64) (int32, bool) {
	if cnt > 100 {
		return 100, true
	}
	return int32(cnt), false
}

func (s *store) requireActiveMember(ctx context.Context, groupID, userID int64) error {
	var status int16
	err := s.db.QueryRow(ctx, `SELECT status FROM tb_im_group WHERE id = $1`, groupID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return errGroupUnavailable
	}
	if err != nil {
		return err
	}
	if status != 1 {
		return errGroupDissolved
	}
	var one int
	err = s.db.QueryRow(ctx, `
		SELECT 1 FROM tb_im_group_member
		WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, userID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return errGroupUnavailable
	}
	return err
}

// CreateGroup 创建群并写入初始成员（memberIDs 已由 service 去重且包含 owner）。
func (s *store) CreateGroup(ctx context.Context, ownerID int64, name string, memberIDs []int64) (Group, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Group{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	g := Group{Name: name, OwnerID: ownerID, MemberCount: int32(len(memberIDs)), MyRole: "owner"}
	err = tx.QueryRow(ctx, `
		INSERT INTO tb_im_group (name, owner_id, member_count)
		VALUES ($1, $2, $3)
		RETURNING id, COALESCE(avatar, ''), create_time`,
		name, ownerID, len(memberIDs)).Scan(&g.ID, &g.Avatar, &g.CreateTime)
	if err != nil {
		return Group{}, err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO tb_im_group_member (group_id, user_id, join_message_id, last_read_message_id)
		SELECT $1, uid, 0, 0 FROM unnest($2::bigint[]) AS uid`, g.ID, memberIDs)
	if err != nil {
		return Group{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Group{}, err
	}
	return g, nil
}

// GetGroup 查询当前用户可见的群详情（active 成员）。
func (s *store) GetGroup(ctx context.Context, groupID, userID int64) (Group, error) {
	var status int16
	err := s.db.QueryRow(ctx, `SELECT status FROM tb_im_group WHERE id = $1`, groupID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return Group{}, errGroupUnavailable
	}
	if err != nil {
		return Group{}, err
	}
	if status != 1 {
		return Group{}, errGroupDissolved
	}

	var g Group
	var role int16
	var unread int64
	err = s.db.QueryRow(ctx, `
		SELECT g.id, g.name, COALESCE(g.avatar, ''), g.owner_id, g.member_count,
		       m.role, m.last_read_message_id,
		       COALESCE(lm.id, 0), COALESCE(lm.from_id, 0), COALESCE(lm.content, ''),
		       COALESCE(lm.create_time, g.create_time), g.create_time,
		       COALESCE(u.cnt, 0)
		FROM tb_im_group g
		JOIN tb_im_group_member m ON m.group_id = g.id AND m.user_id = $2 AND m.status = 1
		LEFT JOIN LATERAL (
			SELECT id, from_id, content, create_time
			FROM tb_im_group_message
			WHERE group_id = g.id AND msg_type < 100
			ORDER BY id DESC LIMIT 1
		) lm ON true
		LEFT JOIN LATERAL (
			SELECT count(*) AS cnt FROM (
				SELECT 1 FROM tb_im_group_message
				WHERE group_id = g.id AND id > m.last_read_message_id
				  AND from_id <> m.user_id AND msg_type < 100
				ORDER BY id DESC LIMIT 101
			) x
		) u ON true
		WHERE g.id = $1 AND g.status = 1`, groupID, userID).
		Scan(&g.ID, &g.Name, &g.Avatar, &g.OwnerID, &g.MemberCount, &role, &g.LastReadMessageID,
			&g.LastMessageID, &g.LastSenderID, &g.LastContent, &g.LastTime, &g.CreateTime, &unread)
	if errors.Is(err, pgx.ErrNoRows) {
		return Group{}, errGroupUnavailable
	}
	if err != nil {
		return Group{}, err
	}
	g.MyRole = roleName(g.OwnerID, userID, role)
	g.Unread, g.UnreadCapped = unreadCap(unread)
	return g, nil
}

// ListMyGroups 我加入的群：每个群取最近一条用户消息 + 有界未读数。
func (s *store) ListMyGroups(ctx context.Context, userID int64, limit int) ([]Group, error) {
	rows, err := s.db.Query(ctx, `
		SELECT g.id, g.name, COALESCE(g.avatar, ''), g.owner_id, g.member_count,
		       m.role, m.last_read_message_id,
		       COALESCE(lm.id, 0), COALESCE(lm.from_id, 0), COALESCE(lm.content, ''),
		       COALESCE(lm.create_time, g.create_time), g.create_time,
		       COALESCE(u.cnt, 0)
		FROM tb_im_group_member m
		JOIN tb_im_group g ON g.id = m.group_id AND g.status = 1
		LEFT JOIN LATERAL (
			SELECT id, from_id, content, create_time
			FROM tb_im_group_message
			WHERE group_id = g.id AND msg_type < 100
			ORDER BY id DESC LIMIT 1
		) lm ON true
		LEFT JOIN LATERAL (
			SELECT count(*) AS cnt FROM (
				SELECT 1 FROM tb_im_group_message
				WHERE group_id = g.id AND id > m.last_read_message_id
				  AND from_id <> m.user_id AND msg_type < 100
				ORDER BY id DESC LIMIT 101
			) x
		) u ON true
		WHERE m.user_id = $1 AND m.status = 1
		ORDER BY COALESCE(lm.create_time, g.create_time) DESC, g.id DESC
		LIMIT $2`, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Group, 0, limit)
	for rows.Next() {
		var g Group
		var role int16
		var unread int64
		if err := rows.Scan(&g.ID, &g.Name, &g.Avatar, &g.OwnerID, &g.MemberCount,
			&role, &g.LastReadMessageID,
			&g.LastMessageID, &g.LastSenderID, &g.LastContent, &g.LastTime, &g.CreateTime,
			&unread); err != nil {
			return nil, err
		}
		g.MyRole = roleName(g.OwnerID, userID, role)
		g.Unread, g.UnreadCapped = unreadCap(unread)
		out = append(out, g)
	}
	return out, rows.Err()
}

// ListGroupMembers 分页查询 active 成员。
func (s *store) ListGroupMembers(ctx context.Context, groupID, viewerID, afterUserID int64, limit int) ([]GroupMember, bool, int64, error) {
	if err := s.requireActiveMember(ctx, groupID, viewerID); err != nil {
		return nil, false, 0, err
	}
	rows, err := s.db.Query(ctx, `
		SELECT m.user_id, m.role, m.join_message_id, m.last_read_message_id, m.join_time, g.owner_id
		FROM tb_im_group_member m
		JOIN tb_im_group g ON g.id = m.group_id AND g.status = 1
		WHERE m.group_id = $1 AND m.status = 1 AND m.user_id > $2
		ORDER BY m.user_id ASC
		LIMIT $3`, groupID, afterUserID, limit+1)
	if err != nil {
		return nil, false, 0, err
	}
	defer rows.Close()
	out := make([]GroupMember, 0, limit)
	for rows.Next() {
		var m GroupMember
		var ownerID int64
		if err := rows.Scan(&m.UserID, &m.Role, &m.JoinMessageID, &m.LastReadMessageID, &m.JoinTime, &ownerID); err != nil {
			return nil, false, 0, err
		}
		m.IsOwner = m.UserID == ownerID
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, false, 0, err
	}
	hasMore := len(out) > limit
	if hasMore {
		out = out[:limit]
	}
	nextCursor := int64(0)
	if len(out) > 0 {
		nextCursor = out[len(out)-1].UserID
	}
	return out, hasMore, nextCursor, nil
}

// AddGroupMembers 加人/重新入群。锁群行串行化成员变更，净新增超过上限整批拒绝。
func (s *store) AddGroupMembers(ctx context.Context, groupID, operatorID int64, userIDs []int64, maxMembers int) (Group, []int64, error) {
	if maxMembers <= 0 || maxMembers > defaultGroupMaxMembers {
		maxMembers = defaultGroupMaxMembers
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Group{}, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var g Group
	var status int16
	err = tx.QueryRow(ctx, `
		SELECT name, COALESCE(avatar, ''), owner_id, member_count, status
		FROM tb_im_group WHERE id = $1 FOR UPDATE`, groupID).
		Scan(&g.Name, &g.Avatar, &g.OwnerID, &g.MemberCount, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return Group{}, nil, errGroupUnavailable
	}
	if err != nil {
		return Group{}, nil, err
	}
	if status != 1 {
		return Group{}, nil, errGroupDissolved
	}
	g.ID = groupID

	var opRole int16
	err = tx.QueryRow(ctx, `
		SELECT role FROM tb_im_group_member
		WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, operatorID).Scan(&opRole)
	if errors.Is(err, pgx.ErrNoRows) {
		return Group{}, nil, errPermissionDenied
	}
	if err != nil {
		return Group{}, nil, err
	}
	if operatorID != g.OwnerID && opRole != 1 {
		return Group{}, nil, errPermissionDenied
	}
	g.MyRole = roleName(g.OwnerID, operatorID, opRole)

	var activeCount int
	if err = tx.QueryRow(ctx, `
		SELECT count(*) FROM tb_im_group_member WHERE group_id = $1 AND status = 1`, groupID).Scan(&activeCount); err != nil {
		return Group{}, nil, err
	}

	existing := make(map[int64]int16)
	rows, err := tx.Query(ctx, `
		SELECT user_id, status FROM tb_im_group_member
		WHERE group_id = $1 AND user_id = ANY($2)`, groupID, userIDs)
	if err != nil {
		return Group{}, nil, err
	}
	for rows.Next() {
		var uid int64
		var st int16
		if err := rows.Scan(&uid, &st); err != nil {
			rows.Close()
			return Group{}, nil, err
		}
		existing[uid] = st
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return Group{}, nil, err
	}
	rows.Close()

	toAdd := make([]int64, 0, len(userIDs))
	for _, uid := range userIDs {
		if st, ok := existing[uid]; ok && st == 1 {
			continue
		}
		toAdd = append(toAdd, uid)
	}
	if len(toAdd) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return Group{}, nil, err
		}
		g.MemberCount = int32(activeCount)
		return g, nil, nil
	}
	if activeCount+len(toAdd) > maxMembers {
		remaining := maxMembers - activeCount
		if remaining < 0 {
			remaining = 0
		}
		return Group{}, nil, validationError{fmt.Sprintf("群成员已达上限（%d 人），当前最多还能添加 %d 人", maxMembers, remaining)}
	}

	var maxMsgID int64
	if err = tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(id), 0) FROM tb_im_group_message WHERE group_id = $1`, groupID).Scan(&maxMsgID); err != nil {
		return Group{}, nil, err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO tb_im_group_member
			(group_id, user_id, role, status, join_message_id, last_read_message_id, join_time, leave_time)
		SELECT $1, uid, 0, 1, $3, $3, LOCALTIMESTAMP, NULL
		FROM unnest($2::bigint[]) AS uid
		ON CONFLICT (group_id, user_id) DO UPDATE SET
			role = 0,
			status = 1,
			join_message_id = EXCLUDED.join_message_id,
			last_read_message_id = EXCLUDED.last_read_message_id,
			join_time = LOCALTIMESTAMP,
			leave_time = NULL`, groupID, toAdd, maxMsgID)
	if err != nil {
		return Group{}, nil, err
	}
	newCount := activeCount + len(toAdd)
	if _, err = tx.Exec(ctx, `
		UPDATE tb_im_group SET member_count = $2 WHERE id = $1`, groupID, newCount); err != nil {
		return Group{}, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Group{}, nil, err
	}
	g.MemberCount = int32(newCount)
	return g, toAdd, nil
}

// RemoveMember 踢人或退群（leave=true 表示本人退群）。返回更新后的成员数。
func (s *store) RemoveMember(ctx context.Context, groupID, operatorID, targetID int64, leave bool) (GroupMemberChangeResult, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return GroupMemberChangeResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var ownerID int64
	var status int16
	err = tx.QueryRow(ctx, `
		SELECT owner_id, status FROM tb_im_group WHERE id = $1 FOR UPDATE`, groupID).Scan(&ownerID, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return GroupMemberChangeResult{}, errGroupUnavailable
	}
	if err != nil {
		return GroupMemberChangeResult{}, err
	}
	if status != 1 {
		return GroupMemberChangeResult{}, errGroupDissolved
	}

	action := "removed"
	if leave {
		action = "left"
		if operatorID != targetID {
			return GroupMemberChangeResult{}, errPermissionDenied
		}
		if targetID == ownerID {
			return GroupMemberChangeResult{}, errOwnerCannotLeave
		}
	} else {
		if targetID == ownerID {
			return GroupMemberChangeResult{}, errCannotKickOwner
		}
		var opRole int16
		err = tx.QueryRow(ctx, `
			SELECT role FROM tb_im_group_member
			WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, operatorID).Scan(&opRole)
		if errors.Is(err, pgx.ErrNoRows) {
			return GroupMemberChangeResult{}, errPermissionDenied
		}
		if err != nil {
			return GroupMemberChangeResult{}, err
		}
		if operatorID != ownerID && opRole != 1 {
			return GroupMemberChangeResult{}, errPermissionDenied
		}
	}

	tag, err := tx.Exec(ctx, `
		UPDATE tb_im_group_member SET status = 0, leave_time = LOCALTIMESTAMP
		WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, targetID)
	if err != nil {
		return GroupMemberChangeResult{}, err
	}
	if tag.RowsAffected() == 0 {
		if leave {
			return GroupMemberChangeResult{}, validationError{"你不在该群聊中"}
		}
		return GroupMemberChangeResult{}, errTargetNotMember
	}

	var newCount int
	if err = tx.QueryRow(ctx, `
		SELECT count(*) FROM tb_im_group_member WHERE group_id = $1 AND status = 1`, groupID).Scan(&newCount); err != nil {
		return GroupMemberChangeResult{}, err
	}
	if _, err = tx.Exec(ctx, `
		UPDATE tb_im_group SET member_count = $2 WHERE id = $1`, groupID, newCount); err != nil {
		return GroupMemberChangeResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return GroupMemberChangeResult{}, err
	}
	return GroupMemberChangeResult{
		GroupID:     groupID,
		UserID:      targetID,
		Action:      action,
		MemberCount: int32(newCount),
	}, nil
}

// TransferOwner 转让群主，只改 tb_im_group.owner_id。
func (s *store) TransferOwner(ctx context.Context, groupID, operatorID, newOwnerID int64) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var ownerID int64
	var status int16
	err = tx.QueryRow(ctx, `
		SELECT owner_id, status FROM tb_im_group WHERE id = $1 FOR UPDATE`, groupID).Scan(&ownerID, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return errGroupUnavailable
	}
	if err != nil {
		return err
	}
	if status != 1 {
		return errGroupDissolved
	}
	if operatorID != ownerID {
		return errPermissionDenied
	}
	var one int
	err = tx.QueryRow(ctx, `
		SELECT 1 FROM tb_im_group_member
		WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, newOwnerID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return errTargetNotMember
	}
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE tb_im_group SET owner_id = $2 WHERE id = $1`, groupID, newOwnerID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// DissolveGroup 群主解散群，返回解散前的 active 成员 ID（用于发通知帧）。
func (s *store) DissolveGroup(ctx context.Context, groupID, operatorID int64) ([]int64, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var ownerID int64
	var status int16
	err = tx.QueryRow(ctx, `
		SELECT owner_id, status FROM tb_im_group WHERE id = $1 FOR UPDATE`, groupID).Scan(&ownerID, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errGroupUnavailable
	}
	if err != nil {
		return nil, err
	}
	if status != 1 {
		return nil, errGroupDissolved
	}
	if operatorID != ownerID {
		return nil, errPermissionDenied
	}
	rows, err := tx.Query(ctx, `
		SELECT user_id FROM tb_im_group_member WHERE group_id = $1 AND status = 1`, groupID)
	if err != nil {
		return nil, err
	}
	var members []int64
	for rows.Next() {
		var uid int64
		if err := rows.Scan(&uid); err != nil {
			rows.Close()
			return nil, err
		}
		members = append(members, uid)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if _, err = tx.Exec(ctx, `UPDATE tb_im_group SET status = 0, member_count = 0 WHERE id = $1`, groupID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `
		UPDATE tb_im_group_member SET status = 0, leave_time = LOCALTIMESTAMP
		WHERE group_id = $1 AND status = 1`, groupID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return members, nil
}

// SendGroupMessage 发送群消息：只插 1 行，不更新群汇总行、不写成员行。
// 群行 FOR SHARE 与成员变更的 FOR UPDATE 互斥：并发发送之间不阻塞，但入群边界与在途发送线性化。
func (s *store) SendGroupMessage(ctx context.Context, groupID, fromID int64, content, clientMsgID string) (GroupMessage, bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return GroupMessage{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var status int16
	err = tx.QueryRow(ctx, `
		SELECT status FROM tb_im_group WHERE id = $1 FOR SHARE`, groupID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return GroupMessage{}, false, errGroupUnavailable
	}
	if err != nil {
		return GroupMessage{}, false, err
	}
	if status != 1 {
		return GroupMessage{}, false, errGroupDissolved
	}
	var one int
	err = tx.QueryRow(ctx, `
		SELECT 1 FROM tb_im_group_member
		WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, fromID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return GroupMessage{}, false, errNotMember
	}
	if err != nil {
		return GroupMessage{}, false, err
	}

	const insertSQL = `
		INSERT INTO tb_im_group_message (group_id, from_id, content, client_msg_id)
		VALUES ($1, $2, $3, NULLIF($4, ''))
		ON CONFLICT (group_id, from_id, client_msg_id) WHERE client_msg_id IS NOT NULL DO NOTHING
		RETURNING id, group_id, from_id, content, msg_type, COALESCE(client_msg_id, ''), create_time`
	var msg GroupMessage
	err = tx.QueryRow(ctx, insertSQL, groupID, fromID, content, clientMsgID).
		Scan(&msg.ID, &msg.GroupID, &msg.FromID, &msg.Content, &msg.MsgType, &msg.ClientMsgID, &msg.CreateTime)
	duplicate := false
	if errors.Is(err, pgx.ErrNoRows) {
		duplicate = true
		err = tx.QueryRow(ctx, `
			SELECT id, group_id, from_id, content, msg_type, COALESCE(client_msg_id, ''), create_time
			FROM tb_im_group_message
			WHERE group_id = $1 AND from_id = $2 AND client_msg_id = $3`,
			groupID, fromID, clientMsgID).
			Scan(&msg.ID, &msg.GroupID, &msg.FromID, &msg.Content, &msg.MsgType, &msg.ClientMsgID, &msg.CreateTime)
	}
	if err != nil {
		return GroupMessage{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return GroupMessage{}, false, err
	}
	return msg, duplicate, nil
}

// ActiveMemberIDs 当前 active 成员 ID（≤500，用于群广播 envelope）。
func (s *store) ActiveMemberIDs(ctx context.Context, groupID int64) ([]int64, error) {
	rows, err := s.db.Query(ctx, `
		SELECT m.user_id
		FROM tb_im_group_member m
		JOIN tb_im_group g ON g.id = m.group_id AND g.status = 1
		WHERE m.group_id = $1 AND m.status = 1
		ORDER BY m.user_id`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0, 64)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// GroupHistory 群历史/增量。afterID > 0 时向下追新（正序）；否则按 beforeID 向上翻页后反转为正序。
func (s *store) GroupHistory(ctx context.Context, groupID, viewerID, beforeID, afterID int64, limit int) (GroupHistoryResult, error) {
	if err := s.requireActiveMember(ctx, groupID, viewerID); err != nil {
		return GroupHistoryResult{}, err
	}
	const selectCols = `id, group_id, from_id, content, msg_type, COALESCE(client_msg_id, ''), create_time`
	out := GroupHistoryResult{List: make([]GroupMessage, 0, limit)}

	if afterID > 0 {
		rows, err := s.db.Query(ctx, `
			SELECT `+selectCols+`
			FROM tb_im_group_message
			WHERE group_id = $1 AND id > $2
			ORDER BY id ASC
			LIMIT $3`, groupID, afterID, limit+1)
		if err != nil {
			return GroupHistoryResult{}, err
		}
		defer rows.Close()
		for rows.Next() {
			var m GroupMessage
			if err := rows.Scan(&m.ID, &m.GroupID, &m.FromID, &m.Content, &m.MsgType, &m.ClientMsgID, &m.CreateTime); err != nil {
				return GroupHistoryResult{}, err
			}
			out.List = append(out.List, m)
		}
		if err := rows.Err(); err != nil {
			return GroupHistoryResult{}, err
		}
		if len(out.List) > limit {
			out.HasMore = true
			out.List = out.List[:limit]
		}
		if len(out.List) > 0 {
			out.NextBefore = out.List[0].ID
			out.NextAfter = out.List[len(out.List)-1].ID
		}
		return out, nil
	}

	rows, err := s.db.Query(ctx, `
		SELECT `+selectCols+`
		FROM tb_im_group_message
		WHERE group_id = $1 AND ($2 = 0 OR id < $2)
		ORDER BY id DESC
		LIMIT $3`, groupID, beforeID, limit+1)
	if err != nil {
		return GroupHistoryResult{}, err
	}
	defer rows.Close()
	desc := make([]GroupMessage, 0, limit+1)
	for rows.Next() {
		var m GroupMessage
		if err := rows.Scan(&m.ID, &m.GroupID, &m.FromID, &m.Content, &m.MsgType, &m.ClientMsgID, &m.CreateTime); err != nil {
			return GroupHistoryResult{}, err
		}
		desc = append(desc, m)
	}
	if err := rows.Err(); err != nil {
		return GroupHistoryResult{}, err
	}
	if len(desc) > limit {
		out.HasMore = true
		desc = desc[:limit]
	}
	out.List = make([]GroupMessage, len(desc))
	for i := range desc {
		out.List[len(desc)-1-i] = desc[i]
	}
	if len(out.List) > 0 {
		out.NextBefore = out.List[0].ID
		out.NextAfter = out.List[len(out.List)-1].ID
	}
	return out, nil
}

// GroupMemberCursors 群内 active 成员的游标快照（≤500 行）。
func (s *store) GroupMemberCursors(ctx context.Context, groupID int64) ([]groupCursor, error) {
	rows, err := s.db.Query(ctx, `
		SELECT user_id, join_message_id, last_read_message_id
		FROM tb_im_group_member
		WHERE group_id = $1 AND status = 1
		ORDER BY user_id`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]groupCursor, 0, 64)
	for rows.Next() {
		var c groupCursor
		if err := rows.Scan(&c.UserID, &c.JoinMessageID, &c.LastReadMessageID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// MarkGroupRead 单调推进已读水位。targetID 为 0 时标到当前群最新消息。
func (s *store) MarkGroupRead(ctx context.Context, groupID, userID, targetID int64) (GroupReadResult, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return GroupReadResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var current int64
	var status int16
	err = tx.QueryRow(ctx, `
		SELECT m.last_read_message_id, g.status
		FROM tb_im_group_member m
		JOIN tb_im_group g ON g.id = m.group_id
		WHERE m.group_id = $1 AND m.user_id = $2 AND m.status = 1
		FOR UPDATE OF m`, groupID, userID).Scan(&current, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return GroupReadResult{}, errGroupUnavailable
	}
	if err != nil {
		return GroupReadResult{}, err
	}
	if status != 1 {
		return GroupReadResult{}, errGroupDissolved
	}

	target := targetID
	if target <= 0 {
		if err := tx.QueryRow(ctx, `
			SELECT COALESCE(MAX(id), 0) FROM tb_im_group_message WHERE group_id = $1`, groupID).Scan(&target); err != nil {
			return GroupReadResult{}, err
		}
	} else {
		var one int
		err = tx.QueryRow(ctx, `
			SELECT 1 FROM tb_im_group_message WHERE id = $1 AND group_id = $2`, target, groupID).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return GroupReadResult{}, errInvalidReadTarget
		}
		if err != nil {
			return GroupReadResult{}, err
		}
	}

	if target <= current {
		if err := tx.Commit(ctx); err != nil {
			return GroupReadResult{}, err
		}
		return GroupReadResult{
			GroupID:                   groupID,
			PreviousLastReadMessageID: current,
			LastReadMessageID:         current,
			Advanced:                  false,
		}, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE tb_im_group_member SET last_read_message_id = $3
		WHERE group_id = $1 AND user_id = $2 AND status = 1`, groupID, userID, target); err != nil {
		return GroupReadResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return GroupReadResult{}, err
	}
	return GroupReadResult{
		GroupID:                   groupID,
		PreviousLastReadMessageID: current,
		LastReadMessageID:         target,
		Advanced:                  true,
	}, nil
}

// GroupReadCounts 批量计算消息已读/未读/受众数量（不返回身份）。
func (s *store) GroupReadCounts(ctx context.Context, groupID, viewerID int64, messageIDs []int64) ([]MessageReadCount, error) {
	if err := s.requireActiveMember(ctx, groupID, viewerID); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(ctx, `
		SELECT id, from_id, msg_type
		FROM tb_im_group_message
		WHERE group_id = $1 AND id = ANY($2)`, groupID, messageIDs)
	if err != nil {
		return nil, err
	}
	type meta struct {
		fromID  int64
		msgType int16
	}
	found := make(map[int64]meta, len(messageIDs))
	for rows.Next() {
		var id int64
		var m meta
		if err := rows.Scan(&id, &m.fromID, &m.msgType); err != nil {
			rows.Close()
			return nil, err
		}
		found[id] = m
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	unique := make([]int64, 0, len(messageIDs))
	seen := make(map[int64]struct{}, len(messageIDs))
	for _, id := range messageIDs {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
		if _, ok := found[id]; !ok {
			return nil, errMessageNotFound
		}
		if found[id].msgType >= 100 {
			return nil, validationError{"系统消息不支持已读状态"}
		}
	}
	cursors, err := s.GroupMemberCursors(ctx, groupID)
	if err != nil {
		return nil, err
	}
	out := make([]MessageReadCount, 0, len(unique))
	for _, id := range unique {
		m := found[id]
		read, audience := countAudience(cursors, id, m.fromID)
		out = append(out, MessageReadCount{
			MessageID:     id,
			ReadCount:     read,
			UnreadCount:   audience - read,
			AudienceCount: audience,
		})
	}
	return out, nil
}

// GroupReadList 查看某条消息的已读/未读名单（仅发送者/群主/管理员）。
func (s *store) GroupReadList(ctx context.Context, groupID, viewerID, messageID int64, typ string, cursor int64, limit int) (ReadList, error) {
	if err := s.requireActiveMember(ctx, groupID, viewerID); err != nil {
		return ReadList{}, err
	}
	var ownerID int64
	var role int16
	err := s.db.QueryRow(ctx, `
		SELECT g.owner_id, m.role
		FROM tb_im_group g
		JOIN tb_im_group_member m ON m.group_id = g.id AND m.user_id = $2 AND m.status = 1
		WHERE g.id = $1 AND g.status = 1`, groupID, viewerID).Scan(&ownerID, &role)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReadList{}, errGroupUnavailable
	}
	if err != nil {
		return ReadList{}, err
	}
	var msg GroupMessage
	err = s.db.QueryRow(ctx, `
		SELECT id, group_id, from_id, content, msg_type, COALESCE(client_msg_id, ''), create_time
		FROM tb_im_group_message WHERE id = $1 AND group_id = $2`, messageID, groupID).
		Scan(&msg.ID, &msg.GroupID, &msg.FromID, &msg.Content, &msg.MsgType, &msg.ClientMsgID, &msg.CreateTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReadList{}, errMessageNotFound
	}
	if err != nil {
		return ReadList{}, err
	}
	if msg.MsgType >= 100 {
		return ReadList{}, validationError{"系统消息不支持已读状态"}
	}
	if viewerID != msg.FromID && viewerID != ownerID && role != 1 {
		return ReadList{}, errPermissionDenied
	}
	cursors, err := s.GroupMemberCursors(ctx, groupID)
	if err != nil {
		return ReadList{}, err
	}
	return buildReadList(msg, cursors, typ, cursor, limit), nil
}

// GroupUnreadTotal 所有群的有界未读总数（每群最多计 100 条）。
func (s *store) GroupUnreadTotal(ctx context.Context, userID int64) (int64, error) {
	var total int64
	err := s.db.QueryRow(ctx, `
		SELECT COALESCE(SUM(u.cnt), 0)
		FROM tb_im_group_member m
		JOIN tb_im_group g ON g.id = m.group_id AND g.status = 1
		LEFT JOIN LATERAL (
			SELECT count(*) AS cnt FROM (
				SELECT 1 FROM tb_im_group_message
				WHERE group_id = g.id AND id > m.last_read_message_id
				  AND from_id <> m.user_id AND msg_type < 100
				ORDER BY id DESC LIMIT 100
			) x
		) u ON true
		WHERE m.user_id = $1 AND m.status = 1`, userID).Scan(&total)
	return total, err
}

// GroupMemberCountDrift 巡检 member_count 与 active 成员行数不一致的群数。
func (s *store) GroupMemberCountDrift(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRow(ctx, `
		SELECT count(*) FROM tb_im_group g
		WHERE g.status = 1
		  AND g.member_count <> (
			SELECT count(*) FROM tb_im_group_member m
			WHERE m.group_id = g.id AND m.status = 1
		  )`).Scan(&n)
	return n, err
}
