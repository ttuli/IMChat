package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"IM2/internal/apps/Group/rpc/client/grouprpc"
	"IM2/internal/apps/Group/rpc/group"
	"IM2/internal/apps/Llm/api/config"
	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/internal/bailiantest"
	"IM2/internal/apps/Message/rpc/message"
	"IM2/internal/model"
	msg "IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
	tokenmanager "IM2/pkg/tokenManager"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type noticeMembers struct {
	grouprpc.GroupRpc
	role group.GroupRole
}

func (m noticeMembers) GetGroupMemberIDs(_ context.Context, req *group.GetGroupMemberIDsReq, _ ...grpc.CallOption) (*group.GetGroupMemberIDsResp, error) {
	return &group.GetGroupMemberIDsResp{Members: []*group.GroupMember{{GroupId: req.GroupId, UserId: 1, Role: m.role, Nickname: "private-nickname"}}}, nil
}

type noticeHistory struct {
	summaryHistory
	reads int
	alter func(*message.Message)
}

func (h *noticeHistory) GetSession(context.Context, *message.GetSessionReq, ...grpc.CallOption) (*message.GetSessionResp, error) {
	return &message.GetSessionResp{Session: &message.Session{SessionId: "s", SessionKey: "12345678", Type: int32(model.SessionTypeGroup)}}, nil
}

func (h *noticeHistory) GetHistory(_ context.Context, req *message.GetHistoryReq, _ ...grpc.CallOption) (*message.GetHistoryResp, error) {
	h.reads++
	if h.reads > 2 || req.SessionId != "s" || req.StartSeq != 40 || req.Limit != 2 {
		return nil, fmt.Errorf("bad session or page")
	}
	row := func(seq uint64, text string) *message.Message {
		return &message.Message{SessionId: "s", MsgId: fmt.Sprint(seq), Seq: seq, FromUserId: seq, Content: text, MediaUrl: "private-url", MsgType: int32(transport.MessageType_GROUP_TEXT)}
	}
	if req.EndSeq == 42 {
		last := row(42, "改到周六")
		if h.alter != nil {
			h.alter(last)
		}
		return &message.GetHistoryResp{Messages: []*message.Message{last, row(41, "private-unselected")}}, nil
	}
	return &message.GetHistoryResp{Messages: []*message.Message{row(40, "周五开会")}}, nil
}

func runNotice(t *testing.T, s *svc.ServiceContext) string {
	t.Helper()
	payload, err := proto.Marshal(&types.GroupNoticeRequest{SessionId: "s", Messages: []*types.GroupNoticeSource{{MsgId: "40", Seq: 40}, {MsgId: "42", Seq: 42}}})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/ai/group/notice", bytes.NewReader(payload))
	r.Header.Set("Content-Type", "application/x-protobuf")
	w := httptest.NewRecorder()
	GroupNoticeHandler(s)(w, r.WithContext(context.WithValue(r.Context(), tokenmanager.ContextKeyUserID, uint64(1))))
	return w.Body.String()
}

func TestNoticeSelectedMessagesOnly(t *testing.T) {
	endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []struct{ Content string } }
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) != 2 || !strings.Contains(req.Messages[0].Content, "群公告") {
			t.Error("missing notice prompt")
			return
		}
		in := req.Messages[1].Content
		if strings.Contains(in, "private-") || !strings.Contains(in, "周五开会") || strings.Index(in, "改到周六") < strings.Index(in, "周五开会") {
			t.Errorf("unexpected model input %q", in)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"周六开会。"},"finish_reason":"stop"}]}`)
		fmt.Fprint(w, "\ndata: [DONE]\n\n")
	}))
	history := &noticeHistory{}
	got := runNotice(t, &svc.ServiceContext{Config: config.Config{GroupNoticeMaxMessages: 2}, MessageRpc: history, GroupRpc: noticeMembers{role: group.GroupRole_GROUP_ROLE_ADMIN}, LlmRpc: testLlmClient(t, endpoint)})
	if history.reads != 2 || !strings.Contains(got, "周六开会。") || !strings.Contains(got, "event: done") {
		t.Fatal(got)
	}
}

func TestNoticeRejectsInvalidSelections(t *testing.T) {
	for _, tc := range []struct {
		name         string
		role         group.GroupRole
		limit, reads int
		alter        func(*message.Message)
	}{
		{"member", group.GroupRole_GROUP_ROLE_MEMBER, 2, 0, nil},
		{"limit", group.GroupRole_GROUP_ROLE_OWNER, 1, 0, nil},
		{"recalled", group.GroupRole_GROUP_ROLE_OWNER, 2, 1, func(m *message.Message) { m.Status = int32(msg.MessageStatus_MESSAGE_STATUS_RECALLED) }},
		{"wrong session", group.GroupRole_GROUP_ROLE_OWNER, 2, 1, func(m *message.Message) { m.SessionId = "other" }},
		{"wrong ID", group.GroupRole_GROUP_ROLE_OWNER, 2, 1, func(m *message.Message) { m.MsgId = "other" }},
		{"system event", group.GroupRole_GROUP_ROLE_OWNER, 2, 1, func(m *message.Message) { m.MsgType = int32(transport.MessageType_GROUP_OP_NOTIFICATION) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &noticeHistory{alter: tc.alter}
			got := runNotice(t, &svc.ServiceContext{Config: config.Config{GroupNoticeMaxMessages: tc.limit}, MessageRpc: h, GroupRpc: noticeMembers{role: tc.role}})
			if h.reads != tc.reads || !strings.Contains(got, "event: error") {
				t.Fatalf("reads %d, got %s", h.reads, got)
			}
		})
	}
}
