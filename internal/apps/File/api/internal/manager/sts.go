package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	stscredentials "github.com/aliyun/credentials-go/credentials"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	// stsSessionDuration STS 临时凭证默认会话时长（1 小时）
	stsSessionDuration = time.Hour
	// stsHardMinValidity 同步刷新硬下限：大于 GetAccessUrl 预签名 15 分钟有效期并预留 1 分钟余量，
	// 防止拿临期 STS Token 签出中途失效的预签名 URL。
	stsHardMinValidity = 16 * time.Minute
	// stsSoftMinValidity 后台无感刷新阈值：剩余有效期低于 25 分钟时立即返回现有凭证，
	// 同时在后台异步换新，使线上请求全程保持 0ms 缓存命中。
	stsSoftMinValidity = 25 * time.Minute
	// stsFallbackGrace 同步刷新失败时的宽限期：只要旧凭证剩余寿命高于此值就先兜底复用。
	stsFallbackGrace = time.Minute
	// stsFetchTimeout 单次后台/单飞拉取 STS 的独立超时（与 HTTP 3s 请求超时解耦）。
	stsFetchTimeout = 15 * time.Second
)

// STSCredential 阿里云 STS 临时凭证快照（值类型，天然并发安全）。
type STSCredential struct {
	AccessKeyID     string
	AccessKeySecret string
	SecurityToken   string
}

func (c STSCredential) Valid() bool {
	return c.AccessKeyID != "" && c.AccessKeySecret != "" && c.SecurityToken != ""
}

type stsRefreshCall struct {
	done      chan struct{}
	creds     STSCredential
	expiresAt time.Time
	err       error
}

// STSCredentialProvider 缓存阿里云 STS 临时凭证并提供 singleflight 去重与后台提前刷新，
// 避免每次文件签名/访问请求都同步访问阿里云 STS 触发冷连接慢调用与 503 超时。
type STSCredentialProvider struct {
	hardMinValidity time.Duration
	softMinValidity time.Duration
	fallbackGrace   time.Duration
	fetchTimeout    time.Duration
	fetch           func(context.Context) (STSCredential, time.Time, error)
	now             func() time.Time

	mu        sync.Mutex
	creds     STSCredential
	expiresAt time.Time
	inflight  *stsRefreshCall
}

// NewSTSCredentialProviderFromEnv 创建基于环境变量（OSS_ACCESS_KEY_ID / OSS_ACCESS_KEY_SECRET / OSS_STS_ROLE_ARN）的缓存提供器。
func NewSTSCredentialProviderFromEnv() *STSCredentialProvider {
	return NewSTSCredentialProvider(
		stsHardMinValidity,
		stsSoftMinValidity,
		stsFallbackGrace,
		fetchSTSCredentialFromEnv,
	)
}

// NewSTSCredentialProvider 创建可注入拉取函数与时间阈值的 STS 凭证缓存提供器。
func NewSTSCredentialProvider(
	hardMinValidity, softMinValidity, fallbackGrace time.Duration,
	fetch func(context.Context) (STSCredential, time.Time, error),
) *STSCredentialProvider {
	if softMinValidity < hardMinValidity {
		softMinValidity = hardMinValidity
	}
	return &STSCredentialProvider{
		hardMinValidity: hardMinValidity,
		softMinValidity: softMinValidity,
		fallbackGrace:   fallbackGrace,
		fetchTimeout:    stsFetchTimeout,
		fetch:           fetch,
		now:             time.Now,
	}
}

// WarmupAsync 服务启动时非阻塞预热首份 STS 凭证，让首个线上请求直接命中内存缓存。
// 预热复用同一套 inflight 去重机制；若与首个请求并发，不会重复请求阿里云 STS。
func (p *STSCredentialProvider) WarmupAsync() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.creds.Valid() && p.expiresAt.Sub(p.now()) > p.softMinValidity {
		p.mu.Unlock()
		return
	}
	if p.inflight == nil {
		p.startRefreshLocked()
	}
	p.mu.Unlock()
}

// GetCredentials 返回可用的 STS 临时凭证：
//  1. 剩余有效期 > softMinValidity：直接 0ms 返回缓存；
//  2. hardMinValidity < 剩余有效期 <= softMinValidity：立即返回缓存，并在后台单飞异步换新；
//  3. 缓存为空或剩余有效期 <= hardMinValidity：合并并发请求同步等待单飞刷新（失败时若旧凭证仍在宽限期内则降级复用）。
func (p *STSCredentialProvider) GetCredentials(ctx context.Context) (STSCredential, error) {
	if p == nil {
		return STSCredential{}, errors.New("STS 凭证提供器未初始化")
	}

	p.mu.Lock()
	now := p.now()
	hasCreds := p.creds.Valid() && !p.expiresAt.IsZero()
	remaining := p.expiresAt.Sub(now)

	// 1. 充足有效期：直接命中
	if hasCreds && remaining > p.softMinValidity {
		creds := p.creds
		p.mu.Unlock()
		return creds, nil
	}

	// 2. 软刷新窗口：立即返回仍有效的旧凭证，同时后台单飞刷新
	if hasCreds && remaining > p.hardMinValidity {
		creds := p.creds
		if p.inflight == nil {
			p.startRefreshLocked()
		}
		p.mu.Unlock()
		return creds, nil
	}

	// 3. 冷启动或临近硬下限：同步等待单飞刷新（不持锁做网络 I/O）
	call := p.inflight
	if call == nil {
		call = p.startRefreshLocked()
	}
	fallbackCreds := p.creds
	fallbackExpires := p.expiresAt
	p.mu.Unlock()

	select {
	case <-call.done:
		if call.err == nil {
			return call.creds, nil
		}
		if fallbackCreds.Valid() && fallbackExpires.Sub(p.now()) > p.fallbackGrace {
			logx.WithContext(ctx).Errorf("[FileSTS] 刷新 STS 凭证失败，暂时复用未过期凭证: %v", call.err)
			return fallbackCreds, nil
		}
		return STSCredential{}, call.err
	case <-ctx.Done():
		// 不取消底层 call，让后台刷新继续完成以预热后续请求
		if fallbackCreds.Valid() && fallbackExpires.Sub(p.now()) > p.fallbackGrace {
			logx.WithContext(ctx).Errorf("[FileSTS] 等待 STS 凭证刷新超时，暂时复用未过期凭证: %v", ctx.Err())
			return fallbackCreds, nil
		}
		return STSCredential{}, ctx.Err()
	}
}

// startRefreshLocked 启动一次独立上下文的后台单飞刷新。调用方必须已持有 p.mu。
func (p *STSCredentialProvider) startRefreshLocked() *stsRefreshCall {
	call := &stsRefreshCall{done: make(chan struct{})}
	p.inflight = call

	go func() {
		fetchCtx, cancel := context.WithTimeout(context.Background(), p.fetchTimeout)
		defer cancel()

		creds, expiresAt, err := p.fetch(fetchCtx)
		if err == nil && !creds.Valid() {
			err = errors.New("STS 返回凭证字段不完整")
		}

		p.mu.Lock()
		if err == nil {
			p.creds = creds
			p.expiresAt = expiresAt
		} else {
			logx.Errorf("[FileSTS] 拉取 STS 临时凭证失败: %v", err)
		}
		call.creds = creds
		call.expiresAt = expiresAt
		call.err = err
		if p.inflight == call {
			p.inflight = nil
		}
		p.mu.Unlock()

		close(call.done)
	}()

	return call
}

func fetchSTSCredentialFromEnv(_ context.Context) (STSCredential, time.Time, error) {
	ak := strings.TrimSpace(os.Getenv("OSS_ACCESS_KEY_ID"))
	sk := strings.TrimSpace(os.Getenv("OSS_ACCESS_KEY_SECRET"))
	roleArn := strings.TrimSpace(os.Getenv("OSS_STS_ROLE_ARN"))
	if ak == "" || sk == "" || roleArn == "" {
		return STSCredential{}, time.Time{}, errors.New("未配置 OSS_ACCESS_KEY_ID、OSS_ACCESS_KEY_SECRET 或 OSS_STS_ROLE_ARN")
	}

	beforeFetch := time.Now()
	cfg := new(stscredentials.Config).
		SetType("ram_role_arn").
		SetAccessKeyId(ak).
		SetAccessKeySecret(sk).
		SetRoleArn(roleArn).
		SetRoleSessionName("Role_Session_Name").
		SetPolicy("").
		SetRoleSessionExpiration(int(stsSessionDuration.Seconds()))

	provider, err := stscredentials.NewCredential(cfg)
	if err != nil {
		return STSCredential{}, time.Time{}, fmt.Errorf("初始化 STS 凭证提供方失败: %w", err)
	}

	cred, err := provider.GetCredential()
	if err != nil {
		return STSCredential{}, time.Time{}, fmt.Errorf("获取 STS 临时凭证失败: %w", err)
	}
	if cred == nil || cred.AccessKeyId == nil || cred.AccessKeySecret == nil || cred.SecurityToken == nil {
		return STSCredential{}, time.Time{}, errors.New("STS 返回凭证字段不完整")
	}

	return STSCredential{
		AccessKeyID:     *cred.AccessKeyId,
		AccessKeySecret: *cred.AccessKeySecret,
		SecurityToken:   *cred.SecurityToken,
	}, beforeFetch.Add(stsSessionDuration), nil
}
