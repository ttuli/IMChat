package releasefeed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	osscredentials "github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	stscredentials "github.com/aliyun/credentials-go/credentials"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	defaultReleaseSignExpire = 30 * time.Minute
	maxSTSSignExpire         = 50 * time.Minute
	stsSessionDuration       = time.Hour
	stsRefreshBuffer         = 5 * time.Minute
	stsFallbackGrace         = time.Minute
	releaseFetchTimeout      = 5 * time.Second
)

// ReleaseOssConfig 私有客户端更新源 OSS 配置。
type ReleaseOssConfig struct {
	Bucket     string
	Region     string
	Prefix     string
	Endpoint   string
	SignExpire time.Duration
}

type releaseOssClient interface {
	GetObject(ctx context.Context, request *oss.GetObjectRequest, optFns ...func(*oss.Options)) (*oss.GetObjectResult, error)
	Presign(ctx context.Context, request any, optFns ...func(*oss.PresignOptions)) (*oss.PresignResult, error)
}

// ReleaseOssBackend 通过认证的 OSS SDK 读取 latest.yml 并签发短时效 V4 预签名 GET URL，
// 实现 FeedBackend，用于将客户端安装包 Bucket 设为私有。
type ReleaseOssBackend struct {
	bucket     string
	prefix     string
	signExpire time.Duration
	client     releaseOssClient
}

// NewReleaseOssBackend 创建私有 OSS 更新源后端；缺少必填配置或 AK/SK 时返回错误。
func NewReleaseOssBackend(cfg ReleaseOssConfig) (*ReleaseOssBackend, error) {
	bucket := strings.TrimSpace(cfg.Bucket)
	region := strings.TrimSpace(cfg.Region)
	if bucket == "" || region == "" {
		return nil, errors.New("OSS Bucket 和 Region 不能为空")
	}

	ak := strings.TrimSpace(os.Getenv("OSS_ACCESS_KEY_ID"))
	sk := strings.TrimSpace(os.Getenv("OSS_ACCESS_KEY_SECRET"))
	if ak == "" || sk == "" {
		return nil, errors.New("未配置 OSS_ACCESS_KEY_ID 或 OSS_ACCESS_KEY_SECRET")
	}

	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	signExpire := cfg.SignExpire
	if signExpire <= 0 {
		signExpire = defaultReleaseSignExpire
	}

	var credProvider osscredentials.CredentialsProvider
	roleArn := strings.TrimSpace(os.Getenv("OSS_STS_ROLE_ARN"))
	if roleArn != "" {
		if signExpire > maxSTSSignExpire {
			logx.Errorf("[ReleaseOss] SignExpire=%s 超过 STS 会话上限，已收紧为 %s", signExpire, maxSTSSignExpire)
			signExpire = maxSTSSignExpire
		}
		policy := buildReadOnlyBucketPolicy(bucket, prefix)
		credProvider = newCachedSTSCredentialsProvider(
			signExpire+stsRefreshBuffer,
			func(context.Context) (osscredentials.Credentials, time.Time, error) {
				beforeFetch := time.Now()
				stsCfg := new(stscredentials.Config).
					SetType("ram_role_arn").
					SetAccessKeyId(ak).
					SetAccessKeySecret(sk).
					SetRoleArn(roleArn).
					SetRoleSessionName("nexus-release").
					SetPolicy(policy).
					SetRoleSessionExpiration(int(stsSessionDuration.Seconds()))

				provider, err := stscredentials.NewCredential(stsCfg)
				if err != nil {
					return osscredentials.Credentials{}, time.Time{}, fmt.Errorf("初始化 STS 凭证提供方失败: %w", err)
				}
				cred, err := provider.GetCredential()
				if err != nil {
					return osscredentials.Credentials{}, time.Time{}, fmt.Errorf("获取 STS 临时凭证失败: %w", err)
				}
				if cred == nil || cred.AccessKeyId == nil || cred.AccessKeySecret == nil || cred.SecurityToken == nil ||
					*cred.AccessKeyId == "" || *cred.AccessKeySecret == "" || *cred.SecurityToken == "" {
					return osscredentials.Credentials{}, time.Time{}, errors.New("STS 返回凭证字段不完整")
				}
				return osscredentials.Credentials{
					AccessKeyID:     *cred.AccessKeyId,
					AccessKeySecret: *cred.AccessKeySecret,
					SecurityToken:   *cred.SecurityToken,
				}, beforeFetch.Add(stsSessionDuration), nil
			},
		)
	} else {
		credProvider = osscredentials.NewEnvironmentVariableCredentialsProvider()
	}

	cliCfg := oss.LoadDefaultConfig().
		WithRegion(region).
		WithCredentialsProvider(credProvider)
	if endpoint := strings.TrimSpace(cfg.Endpoint); endpoint != "" {
		cliCfg = cliCfg.WithEndpoint(endpoint)
	}

	return &ReleaseOssBackend{
		bucket:     bucket,
		prefix:     prefix,
		signExpire: signExpire,
		client:     oss.NewClient(cliCfg),
	}, nil
}

// FetchLatest 从私有 OSS Bucket 读取 latest.yml。
func (b *ReleaseOssBackend) FetchLatest(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, releaseFetchTimeout)
	defer cancel()

	key := b.objectKey(LatestFileName)
	out, err := b.client.GetObject(ctx, &oss.GetObjectRequest{
		Bucket: oss.Ptr(b.bucket),
		Key:    oss.Ptr(key),
	})
	if err != nil {
		return nil, fmt.Errorf("读取私有 OSS %s/%s 失败: %w", b.bucket, key, err)
	}
	defer out.Body.Close()

	content, err := io.ReadAll(io.LimitReader(out.Body, maxLatestFileSize))
	if err != nil {
		return nil, fmt.Errorf("读取私有 OSS %s/%s 内容失败: %w", b.bucket, key, err)
	}
	return content, nil
}

// SignFileURL 为目标更新文件生成短时效 OSS V4 预签名 GET URL；noCache 在签名前注入请求参数。
func (b *ReleaseOssBackend) SignFileURL(ctx context.Context, name, noCache string) (string, error) {
	key, err := b.objectKeySafe(name)
	if err != nil {
		return "", err
	}

	req := &oss.GetObjectRequest{
		Bucket: oss.Ptr(b.bucket),
		Key:    oss.Ptr(key),
	}
	if noCache != "" {
		req.Parameters = map[string]string{"noCache": noCache}
	}

	res, err := b.client.Presign(ctx, req, oss.PresignExpires(b.signExpire))
	if err != nil {
		return "", fmt.Errorf("生成 OSS 签名地址失败 (%s/%s): %w", b.bucket, key, err)
	}
	return res.URL, nil
}

func (b *ReleaseOssBackend) objectKey(name string) string {
	if b.prefix == "" {
		return name
	}
	return path.Join(b.prefix, name)
}

func (b *ReleaseOssBackend) objectKeySafe(name string) (string, error) {
	if name == "" || strings.Contains(name, `\`) {
		return "", fmt.Errorf("非法的 OSS 对象名: %q", name)
	}
	cleaned := strings.TrimPrefix(name, "/")
	for _, seg := range strings.Split(cleaned, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("非法的 OSS 对象名: %q", name)
		}
	}
	return b.objectKey(cleaned), nil
}

// cachedSTSCredentialsProvider 缓存 STS 临时凭证并在剩余有效期低于 minValidity 时提前刷新，
// 避免拿快过期的 STS Token 签出中途失效的预签名 URL。
type cachedSTSCredentialsProvider struct {
	minValidity time.Duration
	fetch       func(context.Context) (osscredentials.Credentials, time.Time, error)
	now         func() time.Time

	mu        sync.Mutex
	creds     osscredentials.Credentials
	expiresAt time.Time
}

func newCachedSTSCredentialsProvider(
	minValidity time.Duration,
	fetch func(context.Context) (osscredentials.Credentials, time.Time, error),
) *cachedSTSCredentialsProvider {
	return &cachedSTSCredentialsProvider{
		minValidity: minValidity,
		fetch:       fetch,
		now:         time.Now,
	}
}

func (p *cachedSTSCredentialsProvider) GetCredentials(ctx context.Context) (osscredentials.Credentials, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.now()
	if p.creds.HasKeys() && !p.expiresAt.IsZero() && p.expiresAt.Sub(now) > p.minValidity {
		return p.creds, nil
	}

	creds, expiresAt, err := p.fetch(ctx)
	if err != nil {
		if p.creds.HasKeys() && p.expiresAt.Sub(now) > stsFallbackGrace {
			logx.WithContext(ctx).Errorf("[ReleaseOss] 提前刷新 STS 凭证失败，暂时复用未过期凭证: %v", err)
			return p.creds, nil
		}
		return osscredentials.Credentials{}, err
	}

	p.creds = creds
	p.expiresAt = expiresAt
	return creds, nil
}

func buildReadOnlyBucketPolicy(bucket, prefix string) string {
	resource := fmt.Sprintf("acs:oss:*:*:%s/*", bucket)
	if prefix != "" {
		resource = fmt.Sprintf("acs:oss:*:*:%s/%s/*", bucket, prefix)
	}
	doc := struct {
		Version   string `json:"Version"`
		Statement []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource []string `json:"Resource"`
		} `json:"Statement"`
	}{
		Version: "1",
		Statement: []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource []string `json:"Resource"`
		}{
			{
				Effect:   "Allow",
				Action:   []string{"oss:GetObject"},
				Resource: []string{resource},
			},
		},
	}
	raw, _ := json.Marshal(doc)
	return string(raw)
}
