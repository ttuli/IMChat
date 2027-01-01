package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	"IM2/internal/apps/Llm/internal/bailiantest"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/pkg/proto/transport"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestPolishProtobufRoundTrip(t *testing.T) {
	endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) != 2 ||
			body.Messages[0].Role != "system" || body.Messages[1].Role != "user" ||
			body.Messages[1].Content != `["麻烦看下","明天3点可以吗"]` {
			t.Error("unexpected draft context")
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"parts\":[\"麻烦看一下。\",\"明天3点方便吗？\"]}"}}]}`)
	}))
	handler := PolishHandler(&svc.ServiceContext{LlmRpc: testLlmClient(t, endpoint)})
	data, err := proto.Marshal(&types.PolishRequest{Parts: []string{"麻烦看下", "明天3点可以吗"}})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/ai/polish", bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Accept", "application/x-protobuf")
	rec := httptest.NewRecorder()
	handler(rec, req)
	var envelope transport.ApiResponse
	if err := proto.Unmarshal(rec.Body.Bytes(), &envelope); err != nil || rec.Code != http.StatusOK || envelope.Code != 200 {
		t.Fatalf("http=%d code=%d err=%v", rec.Code, envelope.Code, err)
	}
	var result types.PolishResponse
	if err := proto.Unmarshal(envelope.Data, &result); err != nil || !slices.Equal(result.Parts, []string{"麻烦看一下。", "明天3点方便吗？"}) {
		t.Fatal(result.Parts, err)
	}
}

func TestPolishRejectsInvalidDraftAndIncompleteResult(t *testing.T) {
	endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"parts\":[\"一段\"]}"}}]}`)
	}))
	client := testLlmClient(t, endpoint)
	for _, parts := range [][]string{nil, {" \n "}, {strings.Repeat("字", 2001)}, make([]string, 65)} {
		if _, err := client.Polish(context.Background(), &llm.PolishReq{Parts: parts}); status.Code(err) != codes.InvalidArgument {
			t.Fatal(err)
		}
	}
	if _, err := client.Polish(context.Background(), &llm.PolishReq{Parts: []string{"第一段", "第二段"}}); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
}
