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

	// 群公告可选消息上限，受摘要 RPC 单次 50 条的容量约束。
	GroupNoticeMaxMessages int `json:",default=50,range=[1:50]"`

	TokenConfig tokenmanager.TokenConfig
}
