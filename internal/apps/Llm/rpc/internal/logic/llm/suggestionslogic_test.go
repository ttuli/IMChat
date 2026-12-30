package llmlogic

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) != 3 || body.Messages[0].Role != "system" || body.Messages[1].Role != "assistant" || body.Messages[2].Role != "user" || body.Messages[2].Content != "几点" {
			t.Errorf("invalid request: %+v %v", body, err)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"{\"suggestions\":[\" 八点 \",\"八点\",\"\",\"九点\",\"都行\",\"四\"]}"}}]}`)
	}))
	defer srv.Close()
	var cfg config.Config
	cfg.Llm.SuggestLlmProvider = config.LlmProviderConfig{BaseURL: srv.URL, ApiKey: "dummy", Model: "test"}
	logic := NewSuggestionsLogic(context.Background(), svc.NewServiceContext(cfg))
	rep, err := logic.Suggestions(&llm.SuggestionReq{History: []*llm.Message{{Content: "开会"}, {MediaMsgId: "unknown"}, {Role: llm.Role_ROLE_OTHER, Content: "几点"}}})
	if err != nil || strings.Join(rep.GetReply(), ",") != "八点,九点,都行" {
		t.Fatal(rep, err)
	}
}
