package llm

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Message/rpc/client/messagerpc"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
)

var ErrNoText = errors.New("no text to summarize")
var errUnavailable = errors.New("forward unavailable")

// Read the original snapshot from a verified session. Do not accept arbitrary
// model input or media references from the client.
func ForwardSummary(ctx context.Context, s *svc.ServiceContext, req *types.ForwardSummaryRequest) (llm.Llm_ForwardSummaryClient, error) {
	if req.Seq <= 0 || req.MsgId == "" || len(req.MsgId) > 128 || !canReadSession(ctx, s, req.SessionId) {
		return nil, errUnavailable
	}
	history, err := s.MessageRpc.GetHistory(ctx, &messagerpc.GetHistoryReq{
		SessionId: req.SessionId, StartSeq: req.Seq, EndSeq: req.Seq, Limit: 1,
	})
	if err != nil || len(history.GetMessages()) != 1 {
		return nil, errUnavailable
	}
	m := history.Messages[0]
	if m.GetSessionId() != req.SessionId || m.GetMsgId() != req.MsgId || m.GetSeq() != uint64(req.Seq) ||
		m.Status == int32(message.MessageStatus_MESSAGE_STATUS_RECALLED) ||
		(m.MsgType != int32(transport.MessageType_CHAT_FORWARD) && m.MsgType != int32(transport.MessageType_GROUP_FORWARD)) {
		return nil, errUnavailable
	}
	turns, err := forwardTurns(m.Extra)
	if err != nil {
		return nil, err
	}
	return s.LlmRpc.ForwardSummary(ctx, &llm.ForwardSummaryReq{Turns: turns})
}

func forwardTurns(extra []byte) ([]*llm.ForwardTurn, error) {
	var fields map[string]json.RawMessage
	var payload string
	var snapshot struct {
		Items []struct {
			Speaker string                `json:"sender_name"`
			Kind    transport.MessageType `json:"msg_type"`
			Content string                `json:"content"`
		} `json:"items"`
	}
	key := strconv.Itoa(int(message.MessageExtraKey_MESSAGE_EXTRA_KEY_FORWARD_PAYLOAD))
	if json.Unmarshal(extra, &fields) != nil || json.Unmarshal(fields[key], &payload) != nil ||
		json.Unmarshal([]byte(payload), &snapshot) != nil || len(snapshot.Items) > 50 {
		return nil, errUnavailable
	}
	turns := make([]*llm.ForwardTurn, 0, len(snapshot.Items))
	hasText := false
	for _, item := range snapshot.Items {
		text := strings.TrimSpace(item.Content)
		switch item.Kind {
		case transport.MessageType_CHAT_TEXT, transport.MessageType_GROUP_TEXT:
			if text == "" || text == "[聊天记录]" {
				continue
			}
			hasText = true
		case transport.MessageType_CHAT_FILE, transport.MessageType_GROUP_FILE:
			if text != "" && text != "[文件]" {
				hasText = true
			}
			text = "[文件] " + text
		case transport.MessageType_CHAT_STICKER, transport.MessageType_GROUP_STICKER:
			text = "[表情] " + text
		case transport.MessageType_CHAT_IMAGE, transport.MessageType_GROUP_IMAGE:
			text = "[图片]"
		case transport.MessageType_CHAT_VIDEO, transport.MessageType_GROUP_VIDEO:
			text = "[视频]"
		default:
			continue
		}
		if utf8.RuneCountInString(text) > 2048 || utf8.RuneCountInString(item.Speaker) > 128 {
			return nil, errUnavailable
		}
		turns = append(turns, &llm.ForwardTurn{Speaker: item.Speaker, Text: text})
	}
	if !hasText {
		return nil, ErrNoText
	}
	return turns, nil
}
