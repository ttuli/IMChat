package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/internal/bailiantest"
	"IM2/internal/apps/Message/rpc/client/messagerpc"
	"IM2/internal/apps/Message/rpc/message"
	"IM2/pkg/proto/transport"
	tokenmanager "IM2/pkg/tokenManager"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type summaryHistory struct{ messagerpc.MessageRpc }

func (summaryHistory) GetSession(context.Context, *message.GetSessionReq, ...grpc.CallOption) (*message.GetSessionResp, error) {
	return &message.GetSessionResp{Session: &message.Session{SessionId: "s", Type: 1, SessionKey: "1_2"}}, nil
}
func (summaryHistory) GetHistory(_ context.Context, req *message.GetHistoryReq, _ ...grpc.CallOption) (*message.GetHistoryResp, error) {
	if req.SessionId != "s" || req.StartSeq != 42 || req.EndSeq != 42 || req.Limit != 1 {
		return nil, fmt.Errorf("wrong range")
	}
	extra, _ := json.Marshal(map[string]string{"50": `{"items":[{"msg_type":100,"sender_name":"小李","content":"周五开会"},{"msg_type":101,"media_url":"private-url","content":"private-image"}]}`})
	return &message.GetHistoryResp{Messages: []*message.Message{{SessionId: "s", MsgId: "m", Seq: 42, MsgType: int32(transport.MessageType_CHAT_FORWARD), Extra: extra}}}, nil
}

// The provider withholds the second chunk until the HTTP client has seen the first.
func TestSummaryStreaming(t *testing.T) {
	for _, mode := range []string{"done", "cancel", "truncated"} {
		t.Run(mode, func(t *testing.T) {
			resume := make(chan struct{})
			canceled := make(chan struct{})
			endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Stream   bool
					Messages []struct{ Content string }
				}
				if json.NewDecoder(r.Body).Decode(&req) != nil || !req.Stream || len(req.Messages) != 2 ||
					!strings.Contains(req.Messages[1].Content, "周五开会") || strings.Contains(req.Messages[1].Content, "private-") {
					t.Error("wrong stream input")
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"周五"}}]}`)
				fmt.Fprintln(w)
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
					close(canceled)
					return
				case <-resume:
				case <-time.After(4 * time.Second):
					t.Error("first delta was buffered")
					return
				}
				if mode == "done" {
					fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"开会。"},"finish_reason":"stop"}]}`)
					fmt.Fprint(w, "\ndata: [DONE]\n\n")
				}
			}))
			handler := ForwardSummaryHandler(&svc.ServiceContext{LlmRpc: testLlmClient(t, endpoint), MessageRpc: summaryHistory{}})
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handler(w, r.WithContext(context.WithValue(r.Context(), tokenmanager.ContextKeyUserID, uint64(1))))
			}))
			defer api.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			data, _ := proto.Marshal(&types.ForwardSummaryRequest{SessionId: "s", MsgId: "m", Seq: 42})
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, api.URL, bytes.NewReader(data))
			req.Header.Set("Content-Type", "application/x-protobuf")
			req.Header.Set("Accept", "text/event-stream")
			res, err := api.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			reader := bufio.NewReader(res.Body)
			for _, want := range []string{"event: delta\n", "data: \"周五\"\n", "\n"} {
				if line, err := reader.ReadString('\n'); err != nil || line != want {
					t.Fatalf("got %q, %v", line, err)
				}
			}
			if mode == "cancel" {
				cancel()
				select {
				case <-canceled:
				case <-time.After(2 * time.Second):
					t.Error("provider was not canceled")
				}
				return
			}
			close(resume)
			tail, err := io.ReadAll(reader)
			if err != nil || !strings.Contains(string(tail), "event: "+map[string]string{"done": "done", "truncated": "error"}[mode]) ||
				(mode == "done" && !strings.Contains(string(tail), "开会。")) {
				t.Fatalf("unexpected tail %q %v", tail, err)
			}
		})
	}
}
