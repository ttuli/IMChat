package config

import (
	tokenmanager "IM2/pkg/tokenManager"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	rest.RestConf

	LlmRpc zrpc.RpcClientConf
	// Optional membership lookups for media context. Text works without them.
	MessageRpc *zrpc.RpcClientConf `json:",optional"`
	GroupRpc   *zrpc.RpcClientConf `json:",optional"`

	TokenConfig tokenmanager.TokenConfig
}
