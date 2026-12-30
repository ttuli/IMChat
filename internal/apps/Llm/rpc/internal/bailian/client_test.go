package bailian

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"IM2/internal/apps/Llm/internal/bailiantest"
)

func TestClientRequiresMediaKeyAndHTTPS(t *testing.T) {
	t.Setenv("MEDIA_BAILIAN_API_KEY", "")
	t.Setenv("SuggestLlmApiKey", "obsolete")
	if _, err := New("https://example.org/chat/completions"); err == nil {
		t.Fatal("must not use the previous provider key")
	}
	t.Setenv("MEDIA_BAILIAN_API_KEY", "dummy")
	for _, endpoint := range []string{"", "http://example.org/chat/completions", "https://user@example.org/chat/completions", "https://example.org/chat/completions?token=foo", "https://example.org/chat/completions#fragment", "https://example.org/compatible-mode/v1"} {
		if _, err := New(endpoint); err == nil {
			t.Fatal("invalid endpoint accepted")
		}
	}
}

func TestClientDoesNotFollowRedirectsOrReturnErrorBodies(t *testing.T) {
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusUnauthorized, http.StatusTooManyRequests} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					t.Error("unexpected redirect")
					return
				}
				w.Header().Set("Location", "/redirected")
				http.Error(w, "private-content", code)
			}))
			c, err := New(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = c.Chat(context.Background(), nil); err == nil || strings.Contains(err.Error(), "private-content") {
				t.Fatal("unexpected provider error")
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err = c.Chat(ctx, nil); !errors.Is(err, context.Canceled) {
				t.Fatal("cancellation lost", err)
			}
		})
	}
}
