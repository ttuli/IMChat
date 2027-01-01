package config

import (
	"github.com/zeromicro/go-zero/core/conf"
	"testing"
)

func TestOptionalMemberClients(t *testing.T) {
	const base = `Name: llm.api
Port: 8026
LlmRpc:
  Endpoints: ["llm-rpc:10004"]
TokenConfig:
  RedisConf:
    Host: localhost:6379
    Type: node
  JWTConfig:
    secret: test
    expire: 60
    refreshExpire: 120
`
	var c Config
	if err := conf.LoadFromYamlBytes([]byte(base), &c); err != nil || c.MessageRpc != nil || c.GroupRpc != nil || c.GroupNoticeMaxMessages != 50 {
		t.Fatal("legacy config", err)
	}
	const clients = `GroupNoticeMaxMessages: 12
MessageRpc:
  Endpoints: ["message-rpc:10006"]
GroupRpc:
  Endpoints: ["group-rpc:10001"]
`
	if err := conf.LoadFromYamlBytes([]byte(base+clients), &c); err != nil || c.MessageRpc == nil || c.GroupRpc == nil || c.GroupNoticeMaxMessages != 12 {
		t.Fatal("media config", err)
	}
}
