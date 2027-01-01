package llmlogic

import (
	"context"
	"strings"
	"unicode/utf8"

	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Llm/rpc/svc"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type PolishLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewPolishLogic(ctx context.Context, svcCtx *svc.ServiceContext) *PolishLogic {
	return &PolishLogic{ctx: ctx, svcCtx: svcCtx}
}

func (l *PolishLogic) Polish(in *llm.PolishReq) (*llm.PolishResp, error) {
	parts := in.GetParts()
	if len(parts) == 0 || len(parts) > 64 {
		return nil, status.Error(codes.InvalidArgument, "invalid draft parts")
	}
	remaining := 2000
	for _, part := range parts {
		remaining -= utf8.RuneCountInString(part)
		if remaining < 0 || strings.TrimSpace(part) == "" {
			return nil, status.Error(codes.InvalidArgument, "invalid draft text")
		}
	}
	if l.svcCtx.LlmService == nil {
		return nil, status.Error(codes.Unavailable, "polish provider is disabled")
	}
	result, err := l.svcCtx.LlmService.Polish(l.ctx, parts)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "polish provider failed")
	}
	return &llm.PolishResp{Parts: result}, nil
}
