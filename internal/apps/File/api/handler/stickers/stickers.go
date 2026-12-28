package stickers

import (
	"IM2/internal/apps/File/api/svc"
	"IM2/internal/apps/User/rpc/user"
	"IM2/internal/middleware"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	"IM2/pkg/resultx"
	tokenmanager "IM2/pkg/tokenManager"
	"IM2/pkg/xerr"
	"github.com/zeromicro/go-zero/rest"
	"net/http"
)

func Register(server *rest.Server, s *svc.ServiceContext) {
	auth := []rest.Middleware{middleware.WithJwtAuth(s.TokenManager)}
	server.AddRoutes(rest.WithMiddlewares(auth,
		rest.Route{Method: http.MethodPost, Path: "/fileupload/stickers", Handler: library(s)}))
}

func library(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var cmd sticker.StickerRequest
		if err := resultx.ParseProto(r, &cmd); err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情请求格式错误"))
			return
		}
		resp, err := s.Stickers.UpdateStickers(ctx, &user.UpdateStickersRequest{UserId: tokenmanager.ExtractIDFromCtx(ctx), Command: &cmd})
		if err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, err)
			return
		}
		resultx.OkProtoCtx(ctx, w, r, resp)
	}
}
