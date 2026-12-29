package fileupload

import (
	"net/http"

	"IM2/internal/apps/File/api/internal/logic/fileupload"
	"IM2/internal/apps/File/api/svc"
	"IM2/internal/apps/File/api/types"
	"IM2/internal/middleware"
	"IM2/pkg/proto/transport"
	"IM2/pkg/resultx"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/rest"
)

func RegisterBatch(server *rest.Server, s *svc.ServiceContext) {
	auth := []rest.Middleware{middleware.WithJwtAuth(s.TokenManager)}
	server.AddRoutes(rest.WithMiddlewares(auth,
		rest.Route{Method: http.MethodPost, Path: "/fileupload/getBatchPostSignature", Handler: batchPostSignature(s)}))
}

func batchPostSignature(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var req types.GetBatchPostSignatureReq
		if err := resultx.ParseProto(r, &req); err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "批量签名请求格式错误"))
			return
		}
		resp, err := fileupload.NewGetPostSignatureLogic(ctx, s).GetBatchPostSignature(&req)
		if err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, err)
			return
		}
		resultx.OkProtoCtx(ctx, w, r, resp)
	}
}
