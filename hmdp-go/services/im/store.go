package main

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hmdp/pkg/common"
)

// Message 一条私信。createTime 用项目统一的 LocalTime（"2006-01-02T15:04:05"）。
type Message struct {
	ID          int64            `json:"id"`
	FromID      int64            `json:"fromId"`
	ToID        int64            `json:"toId"`
	Content     string           `json:"content"`
	ClientMsgID string           `json:"clientMsgId,omitempty"`
	IsRead      bool             `json:"isRead"`
	CreateTime  common.LocalTime `json:"createTime"`
}

// Conversation 会话列表项。Peer 的昵称头像由 handler 用 user-service 内部接口补全。
type Conversation struct {
	PeerID        int64            `json:"peerId"`
	LastMessageID int64            `json:"lastMessageId"`
	LastContent   string           `json:"lastContent"`
	LastTime      common.LocalTime `json:"lastTime"`
	Unread        int32            `json:"unread"`
}

type store struct {
	db *pgxpool.Pool
}

// Send 在一个事务里写入消息并维护双方的会话行。
//
// 幂等：同一 (fromID, clientMsgID) 重复提交时返回已存在的消息，duplicate=true，不会重复计数。
// 死锁规避：两个会话行按 owner_id 升序更新，A→B 与 B→A 并发时加锁顺序一致。
func (s *store) Send(ctx context.Context, fromID, toID int64, content, clientMsgID string) (Message, bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Message{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const insertSQL = `
		INSERT INTO tb_im_message (from_id, to_id, content, client_msg_id)
		VALUES ($1, $2, $3, NULLIF($4, ''))
		ON CONFLICT (from_id, client_msg_id) WHERE client_msg_id IS NOT NULL DO NOTHING
		RETURNING id, from_id, to_id, content, COALESCE(client_msg_id, ''), is_read, create_time`

	var msg Message
	err = tx.QueryRow(ctx, insertSQL, fromID, toID, content, clientMsgID).
		Scan(&msg.ID, &msg.FromID, &msg.ToID, &msg.Content, &msg.ClientMsgID, &msg.IsRead, &msg.CreateTime)
	duplicate := false
	if errors.Is(err, pgx.ErrNoRows) {
		// 幂等重试：返回第一次写入的那条
		duplicate = true
		err = tx.QueryRow(ctx, `
			SELECT id, from_id, to_id, content, COALESCE(client_msg_id, ''), is_read, create_time
			FROM tb_im_message WHERE from_id = $1 AND client_msg_id = $2`, fromID, clientMsgID).
			Scan(&msg.ID, &msg.FromID, &msg.ToID, &msg.Content, &msg.ClientMsgID, &msg.IsRead, &msg.CreateTime)
	}
	if err != nil {
		return Message{}, false, err
	}

	if !duplicate {
		const upsertSQL = `
			INSERT INTO tb_im_conversation (owner_id, peer_id, last_message_id, last_content, last_time, unread)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (owner_id, peer_id) DO UPDATE SET
				last_message_id = EXCLUDED.last_message_id,
				last_content    = EXCLUDED.last_content,
				last_time       = EXCLUDED.last_time,
				unread          = CASE WHEN $7 THEN tb_im_conversation.unread + 1
				                       ELSE tb_im_conversation.unread END,
				update_time     = LOCALTIMESTAMP`
		// 发送方：最近消息更新，未读数不变；接收方：未读数 +1
		if fromID < toID {
			if _, err = tx.Exec(ctx, upsertSQL, fromID, toID, msg.ID, msg.Content, msg.CreateTime, 0, false); err != nil {
				return Message{}, false, err
			}
			if _, err = tx.Exec(ctx, upsertSQL, toID, fromID, msg.ID, msg.Content, msg.CreateTime, 1, true); err != nil {
				return Message{}, false, err
			}
		} else {
			if _, err = tx.Exec(ctx, upsertSQL, toID, fromID, msg.ID, msg.Content, msg.CreateTime, 1, true); err != nil {
				return Message{}, false, err
			}
			if _, err = tx.Exec(ctx, upsertSQL, fromID, toID, msg.ID, msg.Content, msg.CreateTime, 0, false); err != nil {
				return Message{}, false, err
			}
		}
	}

	return msg, duplicate, tx.Commit(ctx)
}

// Conversations 按最近消息时间倒序返回会话列表。
func (s *store) Conversations(ctx context.Context, ownerID int64, limit int) ([]Conversation, error) {
	rows, err := s.db.Query(ctx, `
		SELECT peer_id, last_message_id, last_content, last_time, unread
		FROM tb_im_conversation
		WHERE owner_id = $1
		ORDER BY last_time DESC, peer_id DESC
		LIMIT $2`, ownerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Conversation, 0, limit)
	for rows.Next() {
		var c Conversation
		if err := rows.Scan(&c.PeerID, &c.LastMessageID, &c.LastContent, &c.LastTime, &c.Unread); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// History 两人之间的消息，按 id 倒序取 limit 条后反转为时间正序。
// beforeID > 0 时只取更早的消息（向上翻页）；hasMore 表示还有更早的。
func (s *store) History(ctx context.Context, meID, peerID, beforeID int64, limit int) (list []Message, hasMore bool, nextBefore int64, err error) {
	rows, err := s.db.Query(ctx, `
		SELECT id, from_id, to_id, content, COALESCE(client_msg_id, ''), is_read, create_time
		FROM tb_im_message
		WHERE ((from_id = $1 AND to_id = $2) OR (from_id = $2 AND to_id = $1))
		  AND ($3 = 0 OR id < $3)
		ORDER BY id DESC
		LIMIT $4`, meID, peerID, beforeID, limit+1)
	if err != nil {
		return nil, false, 0, err
	}
	defer rows.Close()
	desc := make([]Message, 0, limit+1)
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.FromID, &m.ToID, &m.Content, &m.ClientMsgID, &m.IsRead, &m.CreateTime); err != nil {
			return nil, false, 0, err
		}
		desc = append(desc, m)
	}
	if err := rows.Err(); err != nil {
		return nil, false, 0, err
	}
	if len(desc) > limit {
		hasMore = true
		desc = desc[:limit]
	}
	list = make([]Message, len(desc))
	for i := range desc {
		list[len(desc)-1-i] = desc[i]
	}
	if len(list) > 0 {
		nextBefore = list[0].ID
	}
	return list, hasMore, nextBefore, nil
}

// MarkRead 把 peer 发给 me 的未读消息标为已读，并清零会话未读数。返回本次标记的消息条数。
func (s *store) MarkRead(ctx context.Context, meID, peerID int64) (int64, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `
		UPDATE tb_im_message SET is_read = true
		WHERE to_id = $1 AND from_id = $2 AND is_read = false`, meID, peerID)
	if err != nil {
		return 0, err
	}
	if _, err = tx.Exec(ctx, `
		UPDATE tb_im_conversation SET unread = 0
		WHERE owner_id = $1 AND peer_id = $2`, meID, peerID); err != nil {
		return 0, err
	}
	return tag.RowsAffected(), tx.Commit(ctx)
}

// UnreadTotal 所有会话的未读总数（底部导航角标用）。
func (s *store) UnreadTotal(ctx context.Context, ownerID int64) (int64, error) {
	var n int64
	err := s.db.QueryRow(ctx,
		`SELECT COALESCE(SUM(unread), 0) FROM tb_im_conversation WHERE owner_id = $1`, ownerID).Scan(&n)
	return n, err
}
