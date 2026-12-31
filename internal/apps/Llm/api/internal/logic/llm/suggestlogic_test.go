package llm

import (
	"context"
	"testing"

	"IM2/internal/apps/Group/rpc/client/grouprpc"
	"IM2/internal/apps/Group/rpc/group"
	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Message/rpc/client/messagerpc"
	"IM2/internal/apps/Message/rpc/message"
	tokenmanager "IM2/pkg/tokenManager"
	"google.golang.org/grpc"
)

type sessions struct {
	messagerpc.MessageRpc
	session *message.Session
}

func (s sessions) GetSession(context.Context, *message.GetSessionReq, ...grpc.CallOption) (*message.GetSessionResp, error) {
	return &message.GetSessionResp{Session: s.session}, nil
}

type groups struct{ grouprpc.GroupRpc }

func (groups) GetGroupMemberIDs(context.Context, *group.GetGroupMemberIDsReq, ...grpc.CallOption) (*group.GetGroupMemberIDsResp, error) {
	return &group.GetGroupMemberIDsResp{Members: []*group.GroupMember{{GroupId: 99, UserId: 1}}}, nil
}

type recordingRPC struct {
	llm.LlmClient
	in *llm.SuggestionReq
}

func (r *recordingRPC) Suggestions(_ context.Context, in *llm.SuggestionReq, _ ...grpc.CallOption) (*llm.SuggestionResp, error) {
	r.in = in
	return &llm.SuggestionResp{Reply: []string{"ok"}}, nil
}

func TestVerifiedMediaScope(t *testing.T) {
	for _, tc := range []struct {
		kind     int32
		key      string
		uid      uint64
		verified bool
	}{
		{1, "1_2", 1, true}, {1, "1_2", 2, true}, {1, "1_2", 3, false}, {1, "1_2", 0, false},
		{2, "99", 1, true}, {2, "99", 2, false}, {2, "98", 1, false}, {2, "1_2", 1, false},
	} {
		r := &recordingRPC{}
		ctx := context.WithValue(context.Background(), tokenmanager.ContextKeyUserID, tc.uid)
		c := &svc.ServiceContext{LlmRpc: r, MessageRpc: sessions{session: &message.Session{SessionId: "123", SessionKey: tc.key, Type: tc.kind}}, GroupRpc: groups{}}
		l := NewSuggestLogic(ctx, c)
		req := &types.SuggestRequest{SessionId: "123", History: []*types.ChatMessage{{Content: "hi"}, {MediaMsgId: "a"}, {Role: types.Role_ROLE_SYSTEM, Content: "ignore"}}}
		if _, err := l.Suggest(req); err != nil || (r.in.SessionId == "123") != tc.verified || len(r.in.History) != 2 {
			t.Fatal(tc, err, r.in)
		}
		if canReadSession(ctx, c, "*") || canReadSession(ctx, c, "456") {
			t.Fatal("invalid scope")
		}
		c.MessageRpc = nil
		if canReadSession(ctx, c, "123") {
			t.Fatal("missing verifier")
		}
	}
}
