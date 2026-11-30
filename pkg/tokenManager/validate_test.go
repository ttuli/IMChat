package tokenmanager

import (
	"context"
	"errors"
	"testing"

	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/core/stores/redis"
)

// newTestManager 构造只用于签发/解析 token 的 TokenManager：
// Redis 指向无监听的端口且 NonBlock，不会在构造时探活。
// 被测路径若意外访问 Redis，会得到连接错误而非预期的 xerr，从而让测试失败。
func newTestManager(t *testing.T) *TokenManager {
	t.Helper()
	var c TokenConfig
	c.RedisConf = redis.RedisConf{Host: "127.0.0.1:1", Type: "node", NonBlock: true}
	c.JWTConfig.Secret = "test-secret"
	c.JWTConfig.Expire = 3600
	return NewTokenManager(c)
}

func assertUnauthorized(t *testing.T, err error) {
	t.Helper()
	var xe *xerr.Error
	if !errors.As(err, &xe) {
		t.Fatalf("want *xerr.Error, got %v", err)
	}
	if xe.Code != transport.ErrorCode_ERR_UNAUTHORIZED {
		t.Fatalf("want ERR_UNAUTHORIZED, got code %d (%v)", xe.Code, err)
	}
}

func TestCheckWSSessionRejectsZeroVersion(t *testing.T) {
	tm := newTestManager(t)
	token, err := tm.GenerateAccessToken(context.Background(), 42, "dev-1", 0, nil)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	assertUnauthorized(t, tm.CheckWSSession(context.Background(), token))
}

func TestCheckWSSessionRejectsMissingVersion(t *testing.T) {
	tm := newTestManager(t)
	// 直接走 signJWT，不带 ver claim，模拟「jwt 验证重建」前签发的老 token
	token, err := tm.signJWT(42, AccessToken, "dev-1", nil)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	assertUnauthorized(t, tm.CheckWSSession(context.Background(), token))
}
