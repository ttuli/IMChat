package resultx

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	grouptypes "IM2/internal/apps/Group/api/types"
	usertypes "IM2/internal/apps/User/api/types"

	"github.com/zeromicro/go-zero/rest/httpx"
)

func TestParseProtoGetQueryPagination(t *testing.T) {
	t.Run("GetUserInfoReq explicit limit and offset", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/user/info?name=a&limit=20&offset=40", nil)
		var got usertypes.GetUserInfoReq
		if err := ParseProto(req, &got); err != nil {
			t.Fatalf("ParseProto failed: %v", err)
		}
		if got.Name != "a" || got.Limit != 20 || got.Offset != 40 {
			t.Fatalf("unexpected GetUserInfoReq: name=%q limit=%d offset=%d", got.Name, got.Limit, got.Offset)
		}
	})

	t.Run("GetUserInfoReq defaults when omitted", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/user/info?name=a", nil)
		var got usertypes.GetUserInfoReq
		if err := ParseProto(req, &got); err != nil {
			t.Fatalf("ParseProto failed: %v", err)
		}
		if got.Name != "a" || got.Limit != 20 || got.Offset != 0 {
			t.Fatalf("unexpected GetUserInfoReq defaults: name=%q limit=%d offset=%d", got.Name, got.Limit, got.Offset)
		}
	})

	t.Run("GetGroupReq explicit limit and offset", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/group/info?name_keyword=test&limit=20&offset=40", nil)
		var got grouptypes.GetGroupReq
		if err := ParseProto(req, &got); err != nil {
			t.Fatalf("ParseProto failed: %v", err)
		}
		if got.NameKeyword != "test" || got.Limit != 20 || got.Offset != 40 {
			t.Fatalf("unexpected GetGroupReq: name_keyword=%q limit=%d offset=%d", got.NameKeyword, got.Limit, got.Offset)
		}
	})

	t.Run("GetGroupReq defaults when omitted", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/group/info?name_keyword=test", nil)
		var got grouptypes.GetGroupReq
		if err := ParseProto(req, &got); err != nil {
			t.Fatalf("ParseProto failed: %v", err)
		}
		if got.NameKeyword != "test" || got.Limit != 30 || got.Offset != 0 {
			t.Fatalf("unexpected GetGroupReq defaults: name_keyword=%q limit=%d offset=%d", got.NameKeyword, got.Limit, got.Offset)
		}
	})
}

func TestHttpxParsePaginationTagsWithoutDefaultOverwrite(t *testing.T) {
	t.Run("GetUserInfoReq", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/user/info?name=a&limit=15&offset=40", nil)
		var got usertypes.GetUserInfoReq
		if err := httpx.Parse(req, &got); err != nil {
			t.Fatalf("httpx.Parse failed: %v", err)
		}
		if got.Name != "a" || got.Limit != 15 || got.Offset != 40 {
			t.Fatalf("unexpected GetUserInfoReq via httpx.Parse: name=%q limit=%d offset=%d", got.Name, got.Limit, got.Offset)
		}
	})

	t.Run("SearchFriendReq", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/user/search?name=a&limit=15&offset=40", nil)
		var got usertypes.SearchFriendReq
		if err := httpx.Parse(req, &got); err != nil {
			t.Fatalf("httpx.Parse failed: %v", err)
		}
		if got.Name != "a" || got.Limit != 15 || got.Offset != 40 {
			t.Fatalf("unexpected SearchFriendReq via httpx.Parse: name=%q limit=%d offset=%d", got.Name, got.Limit, got.Offset)
		}
	})

	t.Run("GetGroupReq", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/group/info?name_keyword=test&limit=15&offset=40", nil)
		var got grouptypes.GetGroupReq
		if err := httpx.Parse(req, &got); err != nil {
			t.Fatalf("httpx.Parse failed: %v", err)
		}
		if got.NameKeyword != "test" || got.Limit != 15 || got.Offset != 40 {
			t.Fatalf("unexpected GetGroupReq via httpx.Parse: name_keyword=%q limit=%d offset=%d", got.NameKeyword, got.Limit, got.Offset)
		}
	})
}

func TestParseProtoDeleteWithJSONBody(t *testing.T) {
	req := httptest.NewRequest(http.MethodDelete, "/user/friend/delete", strings.NewReader(`{"friend_id":12345}`))
	req.Header.Set("Content-Type", "application/json")
	var got usertypes.DeleteFriendReq
	if err := ParseProto(req, &got); err != nil {
		t.Fatalf("ParseProto DELETE failed: %v", err)
	}
	if got.FriendId != 12345 {
		t.Fatalf("unexpected FriendId: %d", got.FriendId)
	}
}
