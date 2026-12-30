package config

import (
	"github.com/zeromicro/go-zero/zrpc"
)

// The endpoint and API key are shared with media. Ignore legacy provider fields.
type SuggestionConfig struct {
	BailianModel string `json:",optional"`
	Prompt       string `json:",optional"`
	Timeout      int    `json:",default=30"` // seconds
}

type Config struct {
	zrpc.RpcServerConf
	Media Media `json:",optional"`
	Llm   struct {
		SuggestLlmProvider *SuggestionConfig `json:",optional"`
	} `json:",optional"`
}
