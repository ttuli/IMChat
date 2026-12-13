package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"IM2/pkg/proto/transport"
	tokenmanager "IM2/pkg/tokenManager"
	"IM2/pkg/xerr"

	"google.golang.org/protobuf/proto"
)

type stubTokenValidator struct {
	userID uint64
	err    error
}

func (s stubTokenValidator) ValidateToken(ctx context.Context, tokenString string) (uint64, error) {
	return s.userID, s.err
}

func TestWithJwtAuth_Returns401OnMissingOrInvalidToken(t *testing.T) {
	tests := []struct {
		name      string
		auth      string
		validator TokenValidator
		wantCode  int32
	}{
		{
			name:      "missing token",
			auth:      "",
			validator: stubTokenValidator{},
			wantCode:  int32(transport.ErrorCode_ERR_UNAUTHORIZED),
		},
		{
			name:      "expired token plain error",
			auth:      "Bearer expired-token",
			validator: stubTokenValidator{err: errors.New("token has expired")},
			wantCode:  int32(transport.ErrorCode_ERR_UNAUTHORIZED),
		},
		{
			name:      "xerr unauthorized",
			auth:      "Bearer bad-token",
			validator: stubTokenValidator{err: xerr.New(transport.ErrorCode_ERR_UNAUTHORIZED, "身份已过期")},
			wantCode:  int32(transport.ErrorCode_ERR_UNAUTHORIZED),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			calledNext := false
			h := WithJwtAuth(tc.validator)(func(w http.ResponseWriter, r *http.Request) {
				calledNext = true
				w.WriteHeader(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodPut, "/message/session/read", nil)
			req.Header.Set("Accept", "application/x-protobuf")
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, req)

			if calledNext {
				t.Fatalf("expected next handler not to be called")
			}
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
			}
			var resp transport.ApiResponse
			if err := proto.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("unmarshal ApiResponse failed: %v", err)
			}
			if resp.Code != tc.wantCode {
				t.Fatalf("ApiResponse.code = %d, want %d", resp.Code, tc.wantCode)
			}
		})
	}
}

func TestWithJwtAuth_AllowsValidTokenAndHealthz(t *testing.T) {
	t.Run("valid token", func(t *testing.T) {
		var gotUserID uint64
		h := WithJwtAuth(stubTokenValidator{userID: 1000000000})(func(w http.ResponseWriter, r *http.Request) {
			gotUserID = tokenmanager.ExtractIDFromCtx(r.Context())
			w.WriteHeader(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/message/history", nil)
		req.Header.Set("Authorization", "Bearer valid-token")
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
		}
		if gotUserID != 1000000000 {
			t.Fatalf("userID = %d, want 1000000000", gotUserID)
		}
	})

	t.Run("healthz bypass", func(t *testing.T) {
		called := false
		h := WithJwtAuth(stubTokenValidator{err: errors.New("should not run")})(func(w http.ResponseWriter, r *http.Request) {
			called = true
			w.WriteHeader(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if !called || rec.Code != http.StatusOK {
			t.Fatalf("expected /healthz to bypass auth, called=%v status=%d", called, rec.Code)
		}
	})
}
