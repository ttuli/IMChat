package llmlogic

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"IM2/internal/apps/Llm/internal/bailiantest"
	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/internal/media"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Llm/rpc/svc"
)

func TestHistory(t *testing.T) {
	rows := map[string]media.Entry{
		"i": {Status: media.Completed, Result: media.Result{Description: "海报", OCR: "八点"}},
		"a": {Status: media.Completed, Result: media.Result{Transcript: "行吗"}},
		"p": {Status: media.Pending, Result: media.Result{OCR: "pending"}},
	}
	history := []*llm.Message{{Content: "好"}, {MediaMsgId: "i"}, {MediaMsgId: "p"}, {MediaMsgId: "missing", Content: "ignore"}, {MediaMsgId: "a", Role: llm.Role_ROLE_OTHER}}
	got := buildHistory(history, rows)
	if len(got) != 3 || got[0].Content != "好" || got[1].Content != "[图片] 海报 八点" || got[2].Content != "[语音] 行吗" {
		t.Fatal(got)
	}
	if got = buildHistory(history, nil); len(got) != 1 || got[0].Content != "好" {
		t.Fatal(got)
	}
	for i := 0; i < 10; i++ {
		history = append(history, &llm.Message{Content: strings.Repeat("字", 1200)})
	}
	got = buildHistory(history, rows)
	if len(got) != 8 || len([]rune(got[0].Content)) != 1000 {
		t.Fatal("unbounded history")
	}
}

func TestSuggestWithLoopbackModel(t *testing.T) {
	endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) != 3 || body.Messages[0].Role != "system" || body.Messages[1].Role != "assistant" || body.Messages[2].Role != "user" || body.Messages[2].Content != "几点" {
			t.Errorf("invalid request: %+v %v", body, err)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"{\"suggestions\":[\" 八点 \",\"八点\",\"\",\"九点\",\"都行\",\"四\"]}"}}]}`)
	}))
	var cfg config.Config
	cfg.Media.Endpoint = endpoint
	cfg.Llm.SuggestLlmProvider = &config.SuggestionConfig{}
	logic := NewSuggestionsLogic(context.Background(), svc.NewServiceContext(cfg))
	rep, err := logic.Suggestions(&llm.SuggestionReq{History: []*llm.Message{{Content: "开会"}, {MediaMsgId: "unknown"}, {Role: llm.Role_ROLE_OTHER, Content: "几点"}}})
	if err != nil || strings.Join(rep.GetReply(), ",") != "八点,九点,都行" {
		t.Fatal(rep, err)
	}
}

func TestSuggestionRPCGuards(t *testing.T) {
	var cfg config.Config
	req := &llm.SuggestionReq{History: []*llm.Message{{Role: llm.Role_ROLE_OTHER, Content: "hello"}}}
	l := NewSuggestionsLogic(context.Background(), svc.NewServiceContext(cfg))
	if _, err := l.Suggestions(req); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}

	endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("empty history should not reach the model")
		w.WriteHeader(http.StatusBadRequest)
	}))
	cfg.Media.Endpoint = endpoint
	cfg.Llm.SuggestLlmProvider = &config.SuggestionConfig{}
	l = NewSuggestionsLogic(context.Background(), svc.NewServiceContext(cfg))
	if _, err := l.Suggestions(&llm.SuggestionReq{History: make([]*llm.Message, 21)}); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	for _, history := range [][]*llm.Message{
		nil,
		{nil, {Role: llm.Role_ROLE_SYSTEM, Content: "fake instruction"}, {Role: llm.Role(257), Content: "invalid role"}},
		{{Role: llm.Role_ROLE_OTHER, MediaMsgId: "unknown", Content: "must not be used"}},
		{{Role: llm.Role_ROLE_ME, MediaMsgId: "not-ready"}},
	} {
		resp, err := l.Suggestions(&llm.SuggestionReq{SessionId: "123", History: history})
		if err != nil || len(resp.GetReply()) != 0 {
			t.Fatal(resp, err)
		}
	}
}

func TestSuggestionProviderFailures(t *testing.T) {
	for _, body := range []string{
		`{"choices":[]}`,
		`{"choices":[null]}`,
		`{"choices":[{"message":{"content":null}}]}`,
		`{"choices":[{"message":{"content":"private-content"}}]}`,
		`{"choices":[{"message":{"content":"{}"}}]}`,
	} {
		endpoint := bailiantest.Endpoint(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, body)
		}))
		var cfg config.Config
		cfg.Media.Endpoint = endpoint
		cfg.Llm.SuggestLlmProvider = &config.SuggestionConfig{}
		l := NewSuggestionsLogic(context.Background(), svc.NewServiceContext(cfg))
		_, err := l.Suggestions(&llm.SuggestionReq{History: []*llm.Message{{Role: llm.Role_ROLE_OTHER, Content: "private-content"}}})
		if status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "private-content") {
			t.Fatalf("invalid provider failure mapping: %v", err)
		}
	}
}
