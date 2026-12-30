package llmlogic

import (
	"context"
	"os"
	"strings"
	"testing"

	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Llm/rpc/svc"
)

// Explicit opt-in only. Uses the Beijing deployment's media key and synthetic messages.
func TestLiveBailian(t *testing.T) {
	if os.Getenv("LLM_TEST_BAILIAN") != "1" {
		t.Skip("live model test disabled")
	}
	var cfg config.Config
	cfg.Media.Endpoint = "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions"
	cfg.Llm.SuggestLlmProvider = &config.SuggestionConfig{}
	logic := NewSuggestionsLogic(context.Background(), svc.NewServiceContext(cfg))
	for _, tc := range []struct {
		name string
		role llm.Role
		text string
	}{
		{"incoming", llm.Role_ROLE_OTHER, "明天下午一起去打羽毛球吗？"},
		{"own", llm.Role_ROLE_ME, "我到图书馆门口了。"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := logic.Suggestions(&llm.SuggestionReq{History: []*llm.Message{{Role: tc.role, Content: tc.text}}})
			if err != nil {
				t.Fatal(err)
			}
			replies := resp.GetReply()
			if len(replies) != 3 {
				t.Fatalf("got %d suggestions, want 3", len(replies))
			}
			seen := map[string]bool{}
			for _, reply := range replies {
				if strings.TrimSpace(reply) == "" || seen[reply] {
					t.Fatal("blank or duplicate suggestion")
				}
				seen[reply] = true
			}
		})
	}
}
