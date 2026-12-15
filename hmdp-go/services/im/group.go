package main

import (
	"sort"

	"hmdp/pkg/common"
)

// ------------------------------------------------ 群聊 DTO

// Group 群信息 / 群列表项。MyRole 为 owner / admin / member。
type Group struct {
	ID                int64            `json:"id"`
	Name              string           `json:"name"`
	Avatar            string           `json:"avatar,omitempty"`
	OwnerID           int64            `json:"ownerId"`
	MemberCount       int32            `json:"memberCount"`
	MyRole            string           `json:"myRole,omitempty"`
	LastMessageID     int64            `json:"lastMessageId,omitempty"`
	LastSenderID      int64            `json:"lastSenderId,omitempty"`
	LastContent       string           `json:"lastContent,omitempty"`
	LastTime          common.LocalTime `json:"lastTime"`
	Unread            int32            `json:"unread"`
	UnreadCapped      bool             `json:"unreadCapped"`
	LastReadMessageID int64            `json:"lastReadMessageId"`
	CreateTime        common.LocalTime `json:"createTime"`
}

// GroupMessage 群消息。ReadCount / AudienceCount 只在历史接口按可见范围计算后填充。
type GroupMessage struct {
	ID            int64            `json:"id"`
	GroupID       int64            `json:"groupId"`
	FromID        int64            `json:"fromId"`
	Content       string           `json:"content"`
	MsgType       int16            `json:"msgType"`
	ClientMsgID   string           `json:"clientMsgId,omitempty"`
	CreateTime    common.LocalTime `json:"createTime"`
	ReadCount     *int32           `json:"readCount,omitempty"`
	AudienceCount *int32           `json:"audienceCount,omitempty"`
}

// GroupMember 群成员视图；User 由 handler 调 user-service 补全。
type GroupMember struct {
	UserID            int64            `json:"userId"`
	Role              int16            `json:"role"`
	IsOwner           bool             `json:"isOwner"`
	JoinMessageID     int64            `json:"joinMessageId"`
	LastReadMessageID int64            `json:"lastReadMessageId"`
	JoinTime          common.LocalTime `json:"joinTime"`
	User              common.UserDTO   `json:"user"`
}

// GroupMemberChangeResult 踢人/退群结果。
type GroupMemberChangeResult struct {
	GroupID     int64  `json:"groupId"`
	UserID      int64  `json:"userId"`
	Action      string `json:"action"`
	MemberCount int32  `json:"memberCount"`
}

// GroupReadResult 标记群已读结果。
type GroupReadResult struct {
	GroupID                   int64 `json:"groupId"`
	PreviousLastReadMessageID int64 `json:"previousLastReadMessageId"`
	LastReadMessageID         int64 `json:"lastReadMessageId"`
	Advanced                  bool  `json:"advanced"`
}

// MessageReadCount 单条消息的已读/受众数量（不含身份）。
type MessageReadCount struct {
	MessageID     int64 `json:"messageId"`
	ReadCount     int32 `json:"readCount"`
	UnreadCount   int32 `json:"unreadCount"`
	AudienceCount int32 `json:"audienceCount"`
}

// ReaderItem 已读/未读名单项。
type ReaderItem struct {
	UserID            int64          `json:"userId"`
	LastReadMessageID int64          `json:"lastReadMessageId"`
	User              common.UserDTO `json:"user"`
}

// ReadList 单条消息的已读/未读名单（分页）。
type ReadList struct {
	ReadCount     int32        `json:"readCount"`
	UnreadCount   int32        `json:"unreadCount"`
	AudienceCount int32        `json:"audienceCount"`
	List          []ReaderItem `json:"list"`
	HasMore       bool         `json:"hasMore"`
	NextCursor    int64        `json:"nextCursor,omitempty"`
}

// GroupHistoryResult 群历史/增量结果。
type GroupHistoryResult struct {
	List       []GroupMessage `json:"list"`
	HasMore    bool           `json:"hasMore"`
	NextBefore int64          `json:"nextBefore,omitempty"`
	NextAfter  int64          `json:"nextAfter,omitempty"`
}

// ------------------------------------------------ 已读计算（纯函数，单测覆盖）

// groupCursor 是某成员在群里的入群边界与已读水位。
type groupCursor struct {
	UserID            int64
	JoinMessageID     int64
	LastReadMessageID int64
}

// countAudience 计算消息 M 的受众数与已读人数：
// 受众 = active 成员中 user_id != 发送者 且 join_message_id < M.id 的人。
func countAudience(cursors []groupCursor, msgID, senderID int64) (read, audience int32) {
	for _, c := range cursors {
		if c.UserID == senderID || c.JoinMessageID >= msgID {
			continue
		}
		audience++
		if c.LastReadMessageID >= msgID {
			read++
		}
	}
	return read, audience
}

// applyReadCounts 给消息列表填充已读人数。
// visibility == "all" 时所有用户消息都填；默认 "own" 只填当前用户发送的消息。
func applyReadCounts(msgs []GroupMessage, cursors []groupCursor, viewerID int64, visibility string) {
	for i := range msgs {
		m := &msgs[i]
		if m.MsgType >= 100 {
			continue
		}
		if visibility != "all" && m.FromID != viewerID {
			continue
		}
		read, audience := countAudience(cursors, m.ID, m.FromID)
		r, a := read, audience
		m.ReadCount, m.AudienceCount = &r, &a
	}
}

// buildReadList 按已读/未读筛选受众名单，按 user_id 游标分页。
func buildReadList(msg GroupMessage, cursors []groupCursor, typ string, cursor int64, limit int) ReadList {
	if limit <= 0 {
		limit = 50
	}
	sorted := make([]groupCursor, len(cursors))
	copy(sorted, cursors)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].UserID < sorted[j].UserID })

	var readCount, unreadCount, audienceCount int32
	candidates := make([]groupCursor, 0, len(sorted))
	for _, c := range sorted {
		if c.UserID == msg.FromID || c.JoinMessageID >= msg.ID {
			continue
		}
		audienceCount++
		isRead := c.LastReadMessageID >= msg.ID
		if isRead {
			readCount++
		} else {
			unreadCount++
		}
		match := (typ == "read" && isRead) || (typ == "unread" && !isRead)
		if match && c.UserID > cursor {
			candidates = append(candidates, c)
		}
	}
	hasMore := len(candidates) > limit
	if hasMore {
		candidates = candidates[:limit]
	}
	items := make([]ReaderItem, 0, len(candidates))
	for _, c := range candidates {
		items = append(items, ReaderItem{UserID: c.UserID, LastReadMessageID: c.LastReadMessageID})
	}
	nextCursor := int64(0)
	if len(items) > 0 {
		nextCursor = items[len(items)-1].UserID
	}
	return ReadList{
		ReadCount:     readCount,
		UnreadCount:   unreadCount,
		AudienceCount: audienceCount,
		List:          items,
		HasMore:       hasMore,
		NextCursor:    nextCursor,
	}
}

func roleName(ownerID, userID int64, role int16) string {
	if userID == ownerID {
		return "owner"
	}
	if role == 1 {
		return "admin"
	}
	return "member"
}
