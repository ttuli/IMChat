// Package bailiantest provides a loopback endpoint for Llm tests.
package bailiantest

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// Endpoint is only for sequential tests, as it scopes the test server's TLS
// trust and dummy API key to the lifetime of the test.
func Endpoint(t *testing.T, handler http.Handler) string {
	t.Helper()
	t.Setenv("MEDIA_BAILIAN_API_KEY", "dummy")
	s := httptest.NewTLSServer(handler)
	previous := http.DefaultTransport
	http.DefaultTransport = s.Client().Transport
	t.Cleanup(func() {
		http.DefaultTransport = previous
		s.Close()
	})
	return s.URL + "/compatible-mode/v1/chat/completions"
}
