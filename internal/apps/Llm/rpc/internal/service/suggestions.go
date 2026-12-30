package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/internal/bailian"
	"IM2/internal/apps/Llm/rpc/llm"
)

const defaultModel = "qwen3.5-flash"

type Message struct {
	Role    llm.Role
	Content string
}

type LlmService struct {
	client *bailian.Client
	c      config.SuggestionConfig
}

func NewLlmService(client *bailian.Client, c config.SuggestionConfig) *LlmService {
	c.BailianModel = strings.TrimSpace(c.BailianModel)
	if c.BailianModel == "" {
		c.BailianModel = defaultModel
	}
	if c.Timeout <= 0 {
		c.Timeout = 30
	}
	c.Prompt = suggestionPrompt(c.Prompt)
	return &LlmService{client: client, c: c}
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func (s *LlmService) Suggestions(ctx context.Context, messages []Message) ([]string, error) {
	chat := make([]chatMessage, 0, len(messages)+2)
	chat = append(chat, chatMessage{"system", s.c.Prompt})
	for _, msg := range messages {
		content := strings.TrimSpace(msg.Content)
		if content == "" {
			continue
		}
		switch msg.Role {
		case llm.Role_ROLE_ME:
			chat = append(chat, chatMessage{"assistant", content})
		case llm.Role_ROLE_OTHER:
			chat = append(chat, chatMessage{"user", content})
		}
	}
	if len(chat) == 1 {
		return nil, nil
	}
	if chat[len(chat)-1].Role == "assistant" {
		// 保留本人消息的角色，单独给出续写任务，避免把最后一句当成待补全的模型输出。
		chat = append(chat, chatMessage{"user", followUpTask})
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(s.c.Timeout)*time.Second)
	defer cancel()
	text, err := s.client.Chat(ctx, map[string]any{
		"model":           s.c.BailianModel,
		"messages":        chat,
		"stream":          false,
		"enable_thinking": false,
		"response_format": map[string]string{"type": "json_object"},
		"max_tokens":      512,
	})
	if err != nil {
		return nil, err
	}
	return parseReplies(text)
}

func parseReplies(content string) ([]string, error) {
	content = strings.TrimSpace(content)
	if strings.HasPrefix(content, "```") && strings.HasSuffix(content, "```") {
		content = strings.TrimSpace(strings.TrimPrefix(strings.Trim(content, "`"), "json"))
	}
	var result struct {
		Suggestions []string `json:"suggestions"`
	}
	if err := json.Unmarshal([]byte(content), &result); err != nil || result.Suggestions == nil {
		return nil, errors.New("invalid suggestions format")
	}

	var replies []string
	for _, suggestion := range result.Suggestions {
		text := strings.TrimSpace(suggestion)
		if text != "" && !slices.Contains(replies, text) {
			replies = append(replies, text)
			if len(replies) == 3 {
				break
			}
		}
	}
	return replies, nil
}
