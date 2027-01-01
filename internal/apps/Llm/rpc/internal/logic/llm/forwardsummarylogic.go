package llmlogic

import (
	"context"
	"time"
	"unicode/utf8"

	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Llm/rpc/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ForwardSummaryLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewForwardSummaryLogic(ctx context.Context, svcCtx *svc.ServiceContext) *ForwardSummaryLogic {
	return &ForwardSummaryLogic{ctx: ctx, svcCtx: svcCtx}
}

func (l *ForwardSummaryLogic) ForwardSummary(in *llm.ForwardSummaryReq, stream llm.Llm_ForwardSummaryServer) error {
	if l.svcCtx.LlmService == nil {
		return status.Error(codes.Unavailable, "summary provider is disabled")
	}
	if len(in.GetTurns()) == 0 || len(in.Turns) > 50 {
		return status.Error(codes.InvalidArgument, "invalid summary input")
	}
	notice := in.NoticeSessionId != ""
	turns := in.Turns
	if notice {
		var ids []string
		for _, turn := range turns {
			if id := turn.GetMediaMsgId(); id != "" {
				ids = append(ids, id)
			}
		}
		var entries map[string]svc.MediaEntry
		if len(ids) > 0 {
			ctx, cancel := context.WithTimeout(l.ctx, 2*time.Second)
			entries, _ = l.svcCtx.MediaBatch(ctx, in.NoticeSessionId, ids)
			cancel()
		}
		var err error
		turns, err = noticeContent(turns, entries)
		if err != nil {
			return err
		}
	}
	err := l.svcCtx.LlmService.ForwardSummary(l.ctx, turns, notice, func(text string) error {
		return stream.Send(&llm.SummaryChunk{Text: text})
	})
	if err != nil {
		return status.Error(codes.Unavailable, "summary interrupted")
	}
	return nil
}

// 任一选中媒体尚未识别时明确报错，避免公告悄悄漏掉关键信息。
func noticeContent(turns []*llm.ForwardTurn, entries map[string]svc.MediaEntry) ([]*llm.ForwardTurn, error) {
	out := make([]*llm.ForwardTurn, 0, len(turns))
	for _, t := range turns {
		text := t.GetText()
		if id := t.GetMediaMsgId(); id != "" {
			text = recognizedText(entries[id])
			if text == "" {
				return nil, status.Error(codes.FailedPrecondition, "media not ready")
			}
		}
		if text == "" || utf8.RuneCountInString(text) > 2048 {
			return nil, status.Error(codes.InvalidArgument, "invalid notice text")
		}
		out = append(out, &llm.ForwardTurn{Speaker: t.GetSpeaker(), Text: text})
	}
	return out, nil
}
