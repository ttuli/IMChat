package llm

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Message/rpc/message"
	msg "IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
	tokenmanager "IM2/pkg/tokenManager"
	"google.golang.org/grpc"
)

type summarySource struct {
	sessions
	m     *message.Message
	reads int
}

func (s *summarySource) GetHistory(context.Context, *message.GetHistoryReq, ...grpc.CallOption) (*message.GetHistoryResp, error) {
	s.reads++
	return &message.GetHistoryResp{Messages: []*message.Message{s.m}}, nil
}

func TestSummarySourceValidation(t *testing.T) {
	ctx := context.WithValue(context.Background(), tokenmanager.ContextKeyUserID, uint64(1))
	src := &summarySource{sessions: sessions{session: &message.Session{SessionId: "123", SessionKey: "2_3", Type: 1}}}
	service := &svc.ServiceContext{MessageRpc: src}
	req := &types.ForwardSummaryRequest{SessionId: "123", MsgId: "m", Seq: 32}
	if _, err := ForwardSummary(ctx, service, req); err == nil || src.reads != 0 {
		t.Fatal("history read before verifying membership")
	}
	src.session.SessionKey = "1_2"
	extra, _ := json.Marshal(map[string]string{"50": `{"items":[{"msg_type":100,"content":"不能泄露"}]}`})
	for _, alter := range []func(*message.Message){
		func(m *message.Message) { m.SessionId = "456" },
		func(m *message.Message) { m.MsgId = "x" },
		func(m *message.Message) { m.Seq++ },
		func(m *message.Message) { m.MsgType = int32(transport.MessageType_CHAT_TEXT) },
		func(m *message.Message) { m.Status = int32(msg.MessageStatus_MESSAGE_STATUS_RECALLED) },
	} {
		src.m = &message.Message{SessionId: "123", MsgId: "m", Seq: 32, MsgType: int32(transport.MessageType_CHAT_FORWARD), Extra: extra}
		alter(src.m)
		if _, err := ForwardSummary(ctx, service, req); !errors.Is(err, errUnavailable) {
			t.Fatal("accepted invalid source")
		}
	}
	if src.reads != 5 {
		t.Fatal("missing history checks")
	}
}

func TestSummaryNoText(t *testing.T) {
	extra, _ := json.Marshal(map[string]string{"50": `{"items":[{"msg_type":101,"content":"[图片]"},{"msg_type":100,"content":"[聊天记录]"}]}`})
	if _, err := forwardTurns(extra); !errors.Is(err, ErrNoText) {
		t.Fatal(err)
	}
}
