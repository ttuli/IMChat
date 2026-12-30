package llm

import (
	"context"
	"strconv"
	"strings"
	"time"

	"IM2/internal/apps/Group/rpc/client/grouprpc"
	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/rpc/client/llm"
	llmType "IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Message/rpc/client/messagerpc"
	"IM2/internal/model"
	tokenmanager "IM2/pkg/tokenManager"

	"github.com/zeromicro/go-zero/core/logx"
)

type SuggestLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewSuggestLogic(ctx context.Context, svcCtx *svc.ServiceContext) *SuggestLogic {
	return &SuggestLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *SuggestLogic) Suggest(req *types.SuggestRequest) (resp *types.SuggestResponse, err error) {
	if len(req.History) == 0 || len(req.History) > 20 {
		return &types.SuggestResponse{}, nil
	}
	in := &llm.SuggestionReq{}
	hasMedia := false
	for _, msg := range req.History {
		if msg == nil || (msg.Role != types.Role_ROLE_ME && msg.Role != types.Role_ROLE_OTHER) {
			continue
		}
		m := &llm.Message{Role: llmType.Role(msg.Role), Content: msg.Content}
		if msg.MediaMsgId != "" && len(msg.MediaMsgId) <= 128 {
			m.MediaMsgId = msg.MediaMsgId
			hasMedia = true
		}
		in.History = append(in.History, m)
	}
	if hasMedia && l.canReadMedia(req.SessionId) {
		in.SessionId = req.SessionId
	}
	res, err := l.svcCtx.LlmRpc.Suggestions(l.ctx, in)
	if err != nil {
		return nil, err
	}

	return &types.SuggestResponse{
		Reply: res.Reply,
	}, nil
}

// Never trust a client-supplied session key or a wildcard as proof of membership.
// Without a verified session the RPC can only use the submitted text.
func (l *SuggestLogic) canReadMedia(session string) bool {
	uid := tokenmanager.ExtractIDFromCtx(l.ctx)
	if uid == 0 || session == "" || len(session) > 128 || strings.Contains(session, "*") || l.svcCtx.MessageRpc == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(l.ctx, 2*time.Second)
	defer cancel()
	res, err := l.svcCtx.MessageRpc.GetSession(ctx, &messagerpc.GetSessionReq{SessionId: session})
	s := res.GetSession()
	if err != nil || s.GetSessionId() != session {
		return false
	}
	switch s.Type {
	case int32(model.SessionTypeSingle):
		a, b, ok := strings.Cut(s.SessionKey, "_")
		me := strconv.FormatUint(uid, 10)
		return ok && a != "" && b != "" && !strings.Contains(b, "_") && (a == me || b == me)
	case int32(model.SessionTypeGroup):
		gid, err := strconv.ParseUint(s.SessionKey, 10, 64)
		if err != nil || gid == 0 || l.svcCtx.GroupRpc == nil {
			return false
		}
		members, err := l.svcCtx.GroupRpc.GetGroupMemberIDs(ctx, &grouprpc.GetGroupMemberIDsReq{GroupId: gid})
		if err != nil {
			return false
		}
		for _, member := range members.GetMembers() {
			if member.GetGroupId() == gid && member.GetUserId() == uid {
				return true
			}
		}
	}
	return false
}
