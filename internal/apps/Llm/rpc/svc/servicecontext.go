package svc

import (
	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/internal/media"
	"IM2/internal/apps/Llm/rpc/internal/service"
)

type ServiceContext struct {
	media      *media.Worker
	Config     config.Config
	LlmService *service.LlmService
}

func NewServiceContext(c config.Config) *ServiceContext {
	s := &ServiceContext{Config: c}
	if provider := c.Llm.SuggestLlmProvider; provider.Model != "" {
		s.LlmService = service.NewLlmService(provider)
	}
	return s
}
