package svc

import (
	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/internal/bailian"
	"IM2/internal/apps/Llm/rpc/internal/media"
	"IM2/internal/apps/Llm/rpc/internal/service"

	"github.com/zeromicro/go-zero/core/logx"
)

type ServiceContext struct {
	media      *media.Worker
	Config     config.Config
	LlmService *service.LlmService
}

func NewServiceContext(c config.Config) *ServiceContext {
	s := &ServiceContext{Config: c}
	if provider := c.Llm.SuggestLlmProvider; provider != nil {
		client, err := bailian.New(c.Media.Endpoint)
		if err != nil {
			logx.Errorf("smart replies disabled: %v", err)
			return s
		}
		s.LlmService = service.NewLlmService(client, *provider)
	}
	return s
}
