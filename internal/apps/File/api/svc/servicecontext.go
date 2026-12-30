package svc

import (
	"os"
	"strings"
	"time"

	"IM2/internal/apps/File/api/config"
	"IM2/internal/apps/File/api/internal/manager"
	"IM2/internal/apps/File/api/internal/releasefeed"
	"IM2/internal/apps/User/rpc/client/user"
	userpb "IM2/internal/apps/User/rpc/user"
	"IM2/internal/interceptor"
	tokenmanager "IM2/pkg/tokenManager"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
)

// releaseFeedTTL 最新安装包名称的缓存时长，即发版后下载入口最多延迟这么久切到新包
const releaseFeedTTL = time.Minute

type ServiceContext struct {
	Media  *manager.MediaPublisher
	Config config.Config
	user.User
	Stickers userpb.StickerServiceClient
	*tokenmanager.TokenManager

	AvatarOss   *manager.OssManager
	FileOss     *manager.OssManager
	ImageOss    *manager.OssManager
	StsProvider *manager.STSCredentialProvider

	// ReleaseFeed 下载入口读取的更新源；为 nil 时 /release/* 返回 404（未配置或配置无效）
	ReleaseFeed *releasefeed.ReleaseFeed
}

func (s *ServiceContext) StartMedia() error {
	p, err := manager.StartMedia(s.Config.Media)
	if err != nil {
		return err
	}
	s.Media = p
	return nil
}
func (s *ServiceContext) StopMedia() error { return s.Media.Close() }

// ServiceRunner loads .env before constructing the service context. Bind the
// credentials here so the OSS client and STS warmup see the same pair.
func bindOSSCredentials() {
	id, secret := os.Getenv("ALIBABA_CLOUD_ACCESS_KEY_ID"), os.Getenv("ALIBABA_CLOUD_ACCESS_KEY_SECRET")
	if id != "" && secret != "" {
		os.Setenv("OSS_ACCESS_KEY_ID", id)
		os.Setenv("OSS_ACCESS_KEY_SECRET", secret)
	}
}

func NewServiceContext(c config.Config) *ServiceContext {
	bindOSSCredentials()
	stsProvider := manager.NewSTSCredentialProviderFromEnv()
	// 启动时异步预热首份 STS 凭证，避免首个文件签名/访问请求遭遇冷连接慢调用
	stsProvider.WarmupAsync()

	client := zrpc.MustNewClient(c.UserRpc, zrpc.WithUnaryClientInterceptor(interceptor.ClientErrorInterceptor))
	return &ServiceContext{
		Config:       c,
		User:         user.NewUser(client),
		Stickers:     userpb.NewStickerServiceClient(client.Conn()),
		TokenManager: tokenmanager.NewTokenManager(c.TokenConfig),

		AvatarOss:   manager.NewOssManager(c.Oss.Avatar),
		FileOss:     manager.NewOssManager(c.Oss.ChatFile),
		ImageOss:    manager.NewOssManager(c.Oss.ChatImage),
		StsProvider: stsProvider,
		ReleaseFeed: newReleaseFeed(c.Release),
	}
}

// newReleaseFeed 优先启用私有 OSS 预签名模式（需同时配置 Bucket 与 Region），否则回退到 UpdateFeedURL。
// 未配置或配置出错只记日志：下载入口不能成为服务起不来的原因。
func newReleaseFeed(c config.ReleaseConf) *releasefeed.ReleaseFeed {
	bucket := strings.TrimSpace(c.Bucket)
	region := strings.TrimSpace(c.Region)
	if bucket != "" || region != "" {
		if bucket == "" || region == "" {
			logx.Errorf("[File] 未启用下载入口: Release.Bucket 和 Release.Region 必须同时配置")
			return nil
		}
		backend, err := releasefeed.NewReleaseOssBackend(releasefeed.ReleaseOssConfig{
			Bucket:     bucket,
			Region:     region,
			Prefix:     c.Prefix,
			Endpoint:   c.Endpoint,
			SignExpire: time.Duration(c.SignExpireSeconds) * time.Second,
		})
		if err != nil {
			logx.Errorf("[File] 未启用私有 OSS 下载入口: %v", err)
			return nil
		}
		return releasefeed.NewReleaseFeedWithBackend(backend, releaseFeedTTL)
	}

	feedURL := strings.TrimSpace(c.UpdateFeedURL)
	if feedURL == "" {
		return nil
	}
	feed, err := releasefeed.NewReleaseFeed(feedURL, releaseFeedTTL)
	if err != nil {
		logx.Errorf("[File] 未启用下载入口: %v", err)
		return nil
	}
	return feed
}
