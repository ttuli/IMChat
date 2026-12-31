package llmlogic

import (
	"context"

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
	err := l.svcCtx.LlmService.ForwardSummary(l.ctx, in.Turns, func(text string) error {
		return stream.Send(&llm.SummaryChunk{Text: text})
	})
	if err != nil {
		return status.Error(codes.Unavailable, "summary interrupted")
	}
	return nil
}
