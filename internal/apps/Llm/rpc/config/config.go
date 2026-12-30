package config

import (
	"github.com/zeromicro/go-zero/zrpc"
)

// LlmProviderConfig OpenAI 兼容提供商配置
type LlmProviderConfig struct {
	BaseURL string // e.g. https://api.deepseek.com
	ApiKey  string // Bearer token
	Model   string
	Prompt  string `json:",optional"`   // 空时使用内置回复提示词
	Timeout int    `json:",default=30"` // 模型请求超时（秒）
}

type Config struct {
	zrpc.RpcServerConf
	Media Media `json:",optional"`
	Llm   struct {
		SuggestLlmProvider LlmProviderConfig
	} `json:",optional"`
}
