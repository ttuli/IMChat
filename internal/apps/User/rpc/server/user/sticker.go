package server

import (
	"context"
	"errors"

	"IM2/internal/apps/User/rpc/svc"
	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"
)

type StickerServer struct {
	user.UnimplementedStickerServiceServer
	ctx *svc.ServiceContext
}

func NewStickerServer(ctx *svc.ServiceContext) *StickerServer { return &StickerServer{ctx: ctx} }

func (s *StickerServer) UpdateStickers(ctx context.Context, in *user.UpdateStickersRequest) (*sticker.StickerLibrary, error) {
	resp, err := s.ctx.UserDAO.UpdateStickers(ctx, in)
	var appErr *xerr.Error
	if err != nil && !errors.As(err, &appErr) {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "自定义表情同步失败")
	}
	return resp, err
}
