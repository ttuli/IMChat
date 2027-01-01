package llm

import (
	"net/http"

	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/rpc/client/llm"
	"IM2/pkg/resultx"
)

func PolishHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.PolishRequest
		if err := resultx.ParseProto(r, &req); err != nil {
			resultx.ErrorProtoCtx(r.Context(), w, r, err)
			return
		}
		resp, err := s.LlmRpc.Polish(r.Context(), &llm.PolishReq{Parts: req.Parts})
		if err != nil {
			resultx.ErrorProtoCtx(r.Context(), w, r, err)
			return
		}
		resultx.OkProtoCtx(r.Context(), w, r, &types.PolishResponse{Parts: resp.Parts})
	}
}
