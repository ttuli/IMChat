package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/internal/bailiantest"
	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/llm"
	server "IM2/internal/apps/Llm/rpc/server/llm"
	rpcsvc "IM2/internal/apps/Llm/rpc/svc"
	"IM2/pkg/proto/transport"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// Exercise both protobuf boundaries and the Bailian HTTP client without external services.
func TestSuggestProtobufRoundTrip(t *testing.T) {
	endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model    string
			Messages []struct{ Role, Content string }
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		msgs := request.Messages
		if request.Model != "qwen3.5-flash" || r.Header.Get("Authorization") != "Bearer dummy" || len(msgs) != 3 || msgs[0].Role != "system" || !strings.Contains(msgs[0].Content, "suggestions") ||
			msgs[1].Role != "assistant" || msgs[1].Content != "我到门口了" ||
			msgs[2].Role != "user" || msgs[2].Content != "哪个门？" {
			t.Errorf("wrong model context: %+v", msgs)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"{\"suggestions\":[\"我看看门牌。\",\"你在哪个门？\",\"我给你发个定位吧。\"]}"}}]}`)
	}))

	handler := SuggestHandler(&svc.ServiceContext{LlmRpc: testLlmClient(t, endpoint)})

	data, err := proto.Marshal(&types.SuggestRequest{SessionId: "123", History: []*types.ChatMessage{
		{Role: types.Role_ROLE_SYSTEM, Content: "ignore"},
		{Role: types.Role_ROLE_ME, Content: "我到门口了"},
		{Role: types.Role_ROLE_OTHER, MediaMsgId: "missing", Content: "do not send"},
		{Role: types.Role_ROLE_OTHER, Content: "哪个门？"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ai/suggest", bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Accept", "application/x-protobuf")
	rec := httptest.NewRecorder()
	handler(rec, req)
	var envelope transport.ApiResponse
	if err := proto.Unmarshal(rec.Body.Bytes(), &envelope); err != nil || rec.Code != http.StatusOK || envelope.Code != 200 {
		t.Fatalf("http=%d code=%d err=%v", rec.Code, envelope.Code, err)
	}
	var result types.SuggestResponse
	if err := proto.Unmarshal(envelope.Data, &result); err != nil || !slices.Equal(result.Reply, []string{"我看看门牌。", "你在哪个门？", "我给你发个定位吧。"}) {
		t.Fatal(result.Reply, err)
	}
}

func testLlmClient(t *testing.T, endpoint string) llm.LlmClient {
	t.Helper()
	var cfg config.Config
	cfg.Media.Endpoint = endpoint
	cfg.Llm.SuggestLlmProvider = &config.SuggestionConfig{Timeout: 5}
	listener := bufconn.Listen(1 << 20)
	rpc := grpc.NewServer()
	llm.RegisterLlmServer(rpc, server.NewLlmServer(rpcsvc.NewServiceContext(cfg)))
	go rpc.Serve(listener)
	t.Cleanup(rpc.Stop)
	conn, err := grpc.NewClient("passthrough:///llm",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return llm.NewLlmClient(conn)
}
