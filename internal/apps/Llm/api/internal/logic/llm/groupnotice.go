package llm

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"IM2/internal/apps/Group/rpc/group"
	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Message/rpc/client/messagerpc"
	"IM2/internal/model"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
	tokenmanager "IM2/pkg/tokenManager"
)

var ErrNoticeLimit = errors.New("group notice selection exceeds limit")

func GroupNotice(ctx context.Context, s *svc.ServiceContext, req *types.GroupNoticeRequest) (llm.Llm_ForwardSummaryClient, error) {
	turns, err := noticeTurns(ctx, s, req)
	if err != nil {
		return nil, err
	}
	return s.LlmRpc.ForwardSummary(ctx, &llm.ForwardSummaryReq{Turns: turns, NoticeSessionId: req.SessionId})
}

// 仅按服务端会话确认群号和发起人权限。客户端不能提交正文、发言者或任意媒体地址。
func noticeTurns(ctx context.Context, s *svc.ServiceContext, req *types.GroupNoticeRequest) ([]*llm.ForwardTurn, error) {
	uid := tokenmanager.ExtractIDFromCtx(ctx)
	if uid == 0 || s.MessageRpc == nil || s.GroupRpc == nil || req.SessionId == "" || len(req.SessionId) > 128 || strings.Contains(req.SessionId, "*") || len(req.Messages) == 0 {
		return nil, errUnavailable
	}
	if len(req.Messages) > s.Config.GroupNoticeMaxMessages {
		return nil, ErrNoticeLimit
	}
	index := make(map[uint64]int, len(req.Messages))
	var prev int64
	for i, ref := range req.Messages {
		if ref.GetSeq() <= prev || ref.MsgId == "" || len(ref.MsgId) > 128 {
			return nil, errUnavailable
		}
		index[uint64(ref.Seq)] = i
		prev = ref.Seq
	}
	res, err := s.MessageRpc.GetSession(ctx, &messagerpc.GetSessionReq{SessionId: req.SessionId})
	session := res.GetSession()
	if err != nil || session.GetSessionId() != req.SessionId || session.Type != int32(model.SessionTypeGroup) {
		return nil, errUnavailable
	}
	gid, err := strconv.ParseUint(session.SessionKey, 10, 64)
	if err != nil || gid == 0 {
		return nil, errUnavailable
	}
	members, err := s.GroupRpc.GetGroupMemberIDs(ctx, &group.GetGroupMemberIDsReq{GroupId: gid})
	if err != nil {
		return nil, errUnavailable
	}
	allowed := false
	for _, member := range members.GetMembers() {
		if member.GetGroupId() == gid && member.UserId == uid {
			allowed = member.Role == group.GroupRole_GROUP_ROLE_OWNER || member.Role == group.GroupRole_GROUP_ROLE_ADMIN
			break
		}
	}
	if !allowed {
		return nil, errUnavailable
	}

	// 双边闭区间按 seq 降序返回。密集选区一页读完，稀疏选区直接跳到下一条尚缺的消息。
	turns := make([]*llm.ForwardTurn, len(req.Messages))
	senders := make([]uint64, len(turns))
	for end := len(turns) - 1; end >= 0; {
		if turns[end] != nil {
			end--
			continue
		}
		page, err := s.MessageRpc.GetHistory(ctx, &messagerpc.GetHistoryReq{
			SessionId: req.SessionId, StartSeq: req.Messages[0].Seq, EndSeq: req.Messages[end].Seq, Limit: int32(s.Config.GroupNoticeMaxMessages),
		})
		if err != nil {
			return nil, errUnavailable
		}
		for _, m := range page.GetMessages() {
			i, ok := index[m.GetSeq()]
			if !ok {
				continue
			}
			if m.SessionId != req.SessionId || m.MsgId != req.Messages[i].MsgId || m.Status == int32(message.MessageStatus_MESSAGE_STATUS_RECALLED) {
				return nil, errUnavailable
			}
			turn := &llm.ForwardTurn{}
			switch transport.MessageType(m.MsgType) {
			case transport.MessageType_GROUP_TEXT:
				turn.Text = strings.TrimSpace(m.Content)
				if turn.Text == "" {
					return nil, ErrNoText
				}
				if utf8.RuneCountInString(turn.Text) > 2048 {
					return nil, ErrNoticeLimit
				}
			case transport.MessageType_GROUP_IMAGE, transport.MessageType_GROUP_AUDIO:
				turn.MediaMsgId = m.MsgId
			default:
				return nil, errUnavailable
			}
			turns[i], senders[i] = turn, m.FromUserId
		}
		if turns[end] == nil {
			return nil, errUnavailable
		}
	}
	// 保留不同发言人的上下文，不向模型发送用户 ID、群昵称或本地备注。
	aliases := map[uint64]string{}
	for i, id := range senders {
		if aliases[id] == "" {
			aliases[id] = "发言人" + strconv.Itoa(len(aliases)+1)
		}
		turns[i].Speaker = aliases[id]
	}
	return turns, nil
}
