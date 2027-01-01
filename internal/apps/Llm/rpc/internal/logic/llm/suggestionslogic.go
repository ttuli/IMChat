package llmlogic

import (
	"context"
	"slices"
	"strings"
	"time"

	"IM2/internal/apps/Llm/rpc/internal/media"
	"IM2/internal/apps/Llm/rpc/internal/service"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Llm/rpc/svc"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type SuggestionsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewSuggestionsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *SuggestionsLogic {
	return &SuggestionsLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *SuggestionsLogic) Suggestions(in *llm.SuggestionReq) (*llm.SuggestionResp, error) {
	if l.svcCtx.LlmService == nil {
		return nil, status.Error(codes.Unavailable, "suggestion provider is disabled")
	}
	if len(in.History) > 20 {
		return nil, status.Error(codes.InvalidArgument, "too many messages")
	}
	var entries map[string]svc.MediaEntry
	if in.SessionId != "" {
		var ids []string
		for _, m := range in.History {
			if id := m.GetMediaMsgId(); id != "" {
				ids = append(ids, id)
			}
		}
		if len(ids) > 0 {
			ctx, cancel := context.WithTimeout(l.ctx, 2*time.Second)
			entries, _ = l.svcCtx.MediaBatch(ctx, in.SessionId, ids)
			cancel()
		}
	}
	messages := buildHistory(in.History, entries)
	if len(messages) == 0 {
		return &llm.SuggestionResp{}, nil
	}

	reply, err := l.svcCtx.LlmService.Suggestions(l.ctx, messages)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "suggestion provider failed")
	}

	return &llm.SuggestionResp{
		Reply: reply,
	}, nil
}

// 仅解析已完成的识别结果，原图、音频和媒体地址不会进入模型输入。
func recognizedText(e svc.MediaEntry) string {
	if e.Status != media.Completed {
		return ""
	}
	r := e.Result
	if transcript := strings.TrimSpace(r.Transcript); transcript != "" {
		return "[语音] " + transcript
	}
	if desc := strings.TrimSpace(r.Description + " " + r.OCR); desc != "" {
		return "[图片] " + desc
	}
	return ""
}

// Bound the model input and keep the latest turns when OCR is long.
func buildHistory(history []*llm.Message, entries map[string]svc.MediaEntry) []service.Message {
	remaining := 8000
	out := make([]service.Message, 0, len(history))
	for i := len(history) - 1; i >= 0 && remaining > 0; i-- {
		m := history[i]
		if m == nil || (m.Role != llm.Role_ROLE_ME && m.Role != llm.Role_ROLE_OTHER) {
			continue
		}
		content := strings.TrimSpace(m.Content)
		if m.MediaMsgId != "" {
			content = recognizedText(entries[m.MediaMsgId])
		}
		if content == "" {
			continue
		}
		runes := []rune(content)
		n := min(remaining, 1000, len(runes))
		remaining -= n
		out = append(out, service.Message{Role: m.Role, Content: string(runes[:n])})
	}
	slices.Reverse(out)
	return out
}
