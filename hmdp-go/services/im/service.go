package main

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var messagesSent = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "hmdp_im_messages_total",
	Help: "私信发送结果（sent 新消息 / duplicate 幂等重试 / rejected 参数校验失败）",
}, []string{"result"})

func init() {
	for _, r := range []string{"sent", "duplicate", "rejected"} {
		messagesSent.WithLabelValues(r)
	}
}

// validationError 参数问题：handler 转成 success=false 的业务提示（HTTP 200），前端直接展示 errorMsg。
type validationError struct{ msg string }

func (e validationError) Error() string { return e.msg }

type service struct {
	store                 *store
	rt                    *realtime
	maxLen                int
	history               int
	convMax               int
	maxGroupMembers       int
	readReceiptVisibility string
	limiter               *rateLimiter
}

func (s *service) groupMax() int {
	if s.maxGroupMembers <= 0 || s.maxGroupMembers > defaultGroupMaxMembers {
		return defaultGroupMaxMembers
	}
	return s.maxGroupMembers
}

func (s *service) readVisibility() string {
	if s.readReceiptVisibility == "all" {
		return "all"
	}
	return defaultReadVisibility
}

func newService(st *store, rt *realtime, maxLen, history, convMax int) *service {
	return &service{store: st, rt: rt, maxLen: maxLen, history: history, convMax: convMax}
}

// Send 校验 → 落库（含会话未读数）→ 广播实时投递。
// 广播失败不回滚：消息已经持久化，接收方重连或下拉历史时能拿到。
func (s *service) Send(ctx context.Context, meID, toID int64, content, clientMsgID string) (Message, bool, error) {
	content, err := s.normalize(meID, toID, content, clientMsgID)
	if err != nil {
		messagesSent.WithLabelValues("rejected").Inc()
		return Message{}, false, err
	}
	msg, duplicate, err := s.store.Send(ctx, meID, toID, content, clientMsgID)
	if err != nil {
		return Message{}, false, err
	}
	if duplicate {
		messagesSent.WithLabelValues("duplicate").Inc()
		return msg, true, nil
	}
	messagesSent.WithLabelValues("sent").Inc()
	s.rt.publishMessage(ctx, msg)
	return msg, false, nil
}

func (s *service) normalize(meID, toID int64, content, clientMsgID string) (string, error) {
	if toID <= 0 {
		return "", validationError{"接收人不能为空"}
	}
	if toID == meID {
		return "", validationError{"不能给自己发私信"}
	}
	return s.normalizeContent(content, clientMsgID)
}

func (s *service) normalizeContent(content, clientMsgID string) (string, error) {
	content = strings.TrimSpace(content)
	clientMsgID = strings.TrimSpace(clientMsgID)
	if content == "" {
		return "", validationError{"消息内容不能为空"}
	}
	if strings.ContainsRune(content, 0) {
		return "", validationError{"消息内容包含非法字符"}
	}
	if n := utf8.RuneCountInString(content); n > s.maxLen {
		return "", validationError{"消息内容过长"}
	}
	if len(clientMsgID) > 64 {
		return "", validationError{"clientMsgId 过长"}
	}
	return content, nil
}

// MarkRead 标记与 peer 的会话已读，并通知同账号的其他设备。
func (s *service) MarkRead(ctx context.Context, meID, peerID int64) (int64, error) {
	if peerID <= 0 || peerID == meID {
		return 0, validationError{"会话参数错误"}
	}
	n, err := s.store.MarkRead(ctx, meID, peerID)
	if err != nil {
		return 0, err
	}
	if n > 0 {
		s.rt.publishRead(ctx, meID, peerID)
	}
	return n, nil
}
