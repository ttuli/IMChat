package config

import (
	tokenmanager "IM2/pkg/tokenManager"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

type OssConfig struct {
	BucketName  string
	Region      string
	Dir         string
	CallbackURL string
	Product     string
}

// ReleaseConf 客户端安装包/自动更新的分发入口，可不配。
// 支持两种模式：
//  1. 私有 OSS 预签名模式（优先）：同时配置 Bucket 与 Region，服务端读取 latest.yml 并现签短时效 GET URL；
//  2. 公开 HTTP 目录模式（兼容）：仅配置 UpdateFeedURL。
//
// 两者均未配置或配置不完整时，/release/* 返回 404。
type ReleaseConf struct {
	// UpdateFeedURL 公开更新源目录（兼容模式），其下有 latest.yml、安装包和 .blockmap。
	UpdateFeedURL string `json:",optional"`
	// Bucket 私有 OSS 桶名（如 nexus-version）；与 Region 同时配置时启用私有预签名模式。
	Bucket string `json:",optional"`
	// Region 私有 OSS 桶所在地域（如 cn-wuhan-lr，不含 oss- 前缀）。
	Region string `json:",optional"`
	// Prefix 可选，更新源在 Bucket 内的子目录前缀（留空表示桶根目录）。
	Prefix string `json:",optional"`
	// Endpoint 可选，自定义 OSS Endpoint（留空时由 Region 自动拼接标准外网域名）。
	Endpoint string `json:",optional"`
	// SignExpireSeconds 可选，预签名 URL 有效秒数；未配置或 <=0 时默认 1800 秒（30 分钟）。
	SignExpireSeconds int `json:",optional"`
}

type Media struct {
	Enabled bool   `json:",optional"`
	NatsURL string `json:",optional"`
}

type Config struct {
	Media Media `json:",optional"`
	rest.RestConf
	UserRpc     zrpc.RpcClientConf
	TokenConfig tokenmanager.TokenConfig

	Oss struct {
		Avatar    OssConfig
		ChatImage OssConfig
		ChatFile  OssConfig
	}

	// Release 客户端安装包/自动更新的分发入口，可不配
	Release ReleaseConf `json:",optional"`
}
