package middleware

import (
	"context"
	"net/http"

	"IM2/pkg/proto/transport"
	"IM2/pkg/resultx"
	tokenmanager "IM2/pkg/tokenManager"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/rest"
)

// TokenValidator token 验证器接口
type TokenValidator interface {
	// ValidateToken 验证 token 并返回 userID
	ValidateToken(ctx context.Context, tokenString string) (uint64, error)
}

// WithJwtAuth JWT 验证中间件
func WithJwtAuth(validator TokenValidator) rest.Middleware {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			// 健康检查探针直接放行
			if r.URL.Path == "/healthz" {
				next(w, r)
				return
			}

			ctx := r.Context()

			// 1. 提取 token
			tokenString := tokenmanager.ExtractToken(r)
			if tokenString == "" {
				resultx.ErrorProtoStatusCtx(ctx, w, r, http.StatusUnauthorized, xerr.New(transport.ErrorCode_ERR_UNAUTHORIZED, "身份已过期"))
				return
			}
			// 2. 验证 token
			userID, err := validator.ValidateToken(ctx, tokenString)
			if err != nil {
				if v, ok := err.(*xerr.Error); ok {
					resultx.ErrorProtoStatusCtx(ctx, w, r, http.StatusUnauthorized, v)
					return
				}
				resultx.ErrorProtoStatusCtx(ctx, w, r, http.StatusUnauthorized, xerr.Wrap(err, transport.ErrorCode_ERR_UNAUTHORIZED, "身份已过期"))
				return
			}

			// 3. 将 userID 存入 context
			r = r.WithContext(context.WithValue(ctx, tokenmanager.ContextKeyUserID, userID))

			next(w, r)
		}
	}
}
