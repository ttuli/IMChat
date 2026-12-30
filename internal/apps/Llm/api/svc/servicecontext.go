package svc

import (
	"IM2/internal/apps/Group/rpc/client/grouprpc"
	"IM2/internal/apps/Llm/api/config"
	"IM2/internal/apps/Llm/rpc/client/llm"
	"IM2/internal/apps/Message/rpc/client/messagerpc"
	"IM2/internal/interceptor"
	tokenmanager "IM2/pkg/tokenManager"
	"time"

	"github.com/zeromicro/go-zero/zrpc"
)

type ServiceContext struct {
	Config     config.Config
	LlmRpc     llm.Llm
	MessageRpc messagerpc.MessageRpc
	GroupRpc   grouprpc.GroupRpc
	*tokenmanager.TokenManager
}

func NewServiceContext(c config.Config) *ServiceContext {
	s := &ServiceContext{
		Config: c,
		LlmRpc: llm.NewLlm(zrpc.MustNewClient(c.LlmRpc,
			zrpc.WithUnaryClientInterceptor(interceptor.ClientErrorInterceptor),
			zrpc.WithTimeout(time.Duration(c.Timeout)*time.Millisecond)),
		),
		TokenManager: tokenmanager.NewTokenManager(c.TokenConfig),
	}
	if c.MessageRpc != nil {
		s.MessageRpc = messagerpc.NewMessageRpc(zrpc.MustNewClient(*c.MessageRpc))
	}
	if c.GroupRpc != nil {
		s.GroupRpc = grouprpc.NewGroupRpc(zrpc.MustNewClient(*c.GroupRpc))
	}
	return s
}
