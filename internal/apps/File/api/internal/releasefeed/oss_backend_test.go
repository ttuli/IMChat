package releasefeed

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	osscredentials "github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
)

func newTestOssBackend(prefix string, client releaseOssClient) *ReleaseOssBackend {
	return &ReleaseOssBackend{
		bucket:     "nexus-version",
		prefix:     strings.Trim(prefix, "/"),
		signExpire: 30 * time.Minute,
		client:     client,
	}
}

func TestReleaseOssSignFileURL(t *testing.T) {
	cli := oss.NewClient(oss.LoadDefaultConfig().
		WithRegion("cn-wuhan-lr").
		WithCredentialsProvider(osscredentials.NewStaticCredentialsProvider("test-ak", "test-sk", "test-sts-token")))
	backend := newTestOssBackend("", cli)

	signed, err := backend.SignFileURL(context.Background(), "Nexus-Windows-1.3.0-Setup.exe", "")
	if err != nil {
		t.Fatalf("签名失败: %v", err)
	}
	u, err := url.Parse(signed)
	if err != nil {
		t.Fatalf("签名 URL 解析失败: %v", err)
	}
	if u.Scheme != "https" || u.Host != "nexus-version.oss-cn-wuhan-lr.aliyuncs.com" || u.Path != "/Nexus-Windows-1.3.0-Setup.exe" {
		t.Fatalf("签名 URL 基础部分异常: %s", signed)
	}
	q := u.Query()
	if q.Get("x-oss-signature-version") != "OSS4-HMAC-SHA256" {
		t.Fatalf("期望 V4 签名版本，实际 %q", q.Get("x-oss-signature-version"))
	}
	if !strings.HasPrefix(q.Get("x-oss-credential"), "test-ak/") {
		t.Fatalf("x-oss-credential 异常: %q", q.Get("x-oss-credential"))
	}
	if q.Get("x-oss-security-token") != "test-sts-token" {
		t.Fatalf("x-oss-security-token 异常: %q", q.Get("x-oss-security-token"))
	}
	if q.Get("x-oss-expires") != "1800" {
		t.Fatalf("x-oss-expires 期望 1800，实际 %q", q.Get("x-oss-expires"))
	}
	if q.Get("x-oss-signature") == "" {
		t.Fatalf("缺少 x-oss-signature: %s", signed)
	}

	// noCache 在签名前注入，整个 URL 只有一个 ? 且签名会随 noCache 变化
	signedNoCache, err := backend.SignFileURL(context.Background(), "latest.yml", "1jb3k8")
	if err != nil {
		t.Fatalf("带 noCache 签名失败: %v", err)
	}
	if strings.Count(signedNoCache, "?") != 1 {
		t.Fatalf("签名 URL 不应出现多个 ?: %s", signedNoCache)
	}
	signedPlain, err := backend.SignFileURL(context.Background(), "latest.yml", "")
	if err != nil {
		t.Fatal(err)
	}
	uNoCache, _ := url.Parse(signedNoCache)
	uPlain, _ := url.Parse(signedPlain)
	if uNoCache.Query().Get("noCache") != "1jb3k8" {
		t.Fatalf("noCache 参数丢失: %s", signedNoCache)
	}
	if uNoCache.Query().Get("x-oss-signature") == uPlain.Query().Get("x-oss-signature") {
		t.Fatal("noCache 应参与 V4 签名计算")
	}

	// Prefix 与带空格文件名、越界路径拒绝
	prefixed := newTestOssBackend("/nexus/win/", cli)
	spaceSigned, err := prefixed.SignFileURL(context.Background(), "Nexus Setup 1.0.1.exe", "")
	if err != nil {
		t.Fatal(err)
	}
	uSpace, _ := url.Parse(spaceSigned)
	if uSpace.Path != "/nexus/win/Nexus Setup 1.0.1.exe" || !strings.Contains(uSpace.RawPath, "Nexus%20Setup%201.0.1.exe") && !strings.Contains(spaceSigned, "Nexus%20Setup%201.0.1.exe") {
		t.Fatalf("带 Prefix 与空格的文件路径异常: %s", spaceSigned)
	}
	if _, err := prefixed.SignFileURL(context.Background(), "../secret.txt", ""); err == nil {
		t.Fatal("应拒绝越界路径")
	}
}

func TestReleaseOssFetchLatestEndToEnd(t *testing.T) {
	var hits atomic.Int32
	var gotAuth, gotToken, gotPath string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotAuth = r.Header.Get("Authorization")
		gotToken = r.Header.Get("x-oss-security-token")
		gotPath = r.URL.Path
		_, _ = w.Write([]byte("version: 1.3.0\nfiles:\n  - url: Nexus-Windows-1.3.0-Setup.exe\npath: Nexus-Windows-1.3.0-Setup.exe\n"))
	}))
	t.Cleanup(srv.Close)

	cli := oss.NewClient(oss.LoadDefaultConfig().
		WithRegion("cn-wuhan-lr").
		WithEndpoint(srv.URL).
		WithUsePathStyle(true).
		WithDisableSSL(true).
		WithCredentialsProvider(osscredentials.NewStaticCredentialsProvider("test-ak", "test-sk", "test-sts-token")))

	backend := newTestOssBackend("win", cli)
	feed := NewReleaseFeedWithBackend(backend, time.Hour)

	first, err := feed.InstallerURL(context.Background())
	if err != nil {
		t.Fatalf("InstallerURL 失败: %v", err)
	}
	second, err := feed.InstallerURL(context.Background())
	if err != nil {
		t.Fatalf("第二次 InstallerURL 失败: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("ttl 内应只请求一次 latest.yml，实际 %d", hits.Load())
	}
	if !strings.HasPrefix(gotAuth, "OSS4-HMAC-SHA256") || gotToken != "test-sts-token" {
		t.Fatalf("未携带预期的 OSS V4 认证头: auth=%q token=%q", gotAuth, gotToken)
	}
	if gotPath != "/nexus-version/win/latest.yml" {
		t.Fatalf("请求路径异常: %q", gotPath)
	}
	for _, uStr := range []string{first, second} {
		u, err := url.Parse(uStr)
		if err != nil {
			t.Fatal(err)
		}
		if u.Path != "/nexus-version/win/Nexus-Windows-1.3.0-Setup.exe" || u.Query().Get("x-oss-signature") == "" {
			t.Fatalf("预签名 URL 异常: %s", uStr)
		}
	}
}

func TestCachedSTSCredentialsProvider(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	var fetchCalls atomic.Int32
	var shouldFail atomic.Bool

	p := newCachedSTSCredentialsProvider(35*time.Minute, func(context.Context) (osscredentials.Credentials, time.Time, error) {
		n := fetchCalls.Add(1)
		if shouldFail.Load() {
			return osscredentials.Credentials{}, time.Time{}, errors.New("sts down")
		}
		return osscredentials.Credentials{
			AccessKeyID:     "ak-" + string(rune('0'+n)),
			AccessKeySecret: "sk",
			SecurityToken:   "tok",
		}, now.Add(time.Hour), nil
	})
	p.now = func() time.Time { return now }

	// 1. 首次拉取并缓存
	c1, err := p.GetCredentials(context.Background())
	if err != nil || c1.AccessKeyID != "ak-1" || fetchCalls.Load() != 1 {
		t.Fatalf("首次获取失败: c=%+v err=%v calls=%d", c1, err, fetchCalls.Load())
	}

	// 2. 剩余 40m > 35m，命中缓存
	now = now.Add(20 * time.Minute)
	c2, err := p.GetCredentials(context.Background())
	if err != nil || c2.AccessKeyID != "ak-1" || fetchCalls.Load() != 1 {
		t.Fatalf("未命中缓存: c=%+v err=%v calls=%d", c2, err, fetchCalls.Load())
	}

	// 3. 剩余 25m <= 35m 但刷新失败，且剩余 > 1m：兜底复用旧凭证
	now = now.Add(15 * time.Minute)
	shouldFail.Store(true)
	c3, err := p.GetCredentials(context.Background())
	if err != nil || c3.AccessKeyID != "ak-1" || fetchCalls.Load() != 2 {
		t.Fatalf("刷新失败兜底逻辑异常: c=%+v err=%v calls=%d", c3, err, fetchCalls.Load())
	}

	// 4. 恢复后触发提前刷新，拿到新凭证
	shouldFail.Store(false)
	c4, err := p.GetCredentials(context.Background())
	if err != nil || c4.AccessKeyID != "ak-3" || fetchCalls.Load() != 3 {
		t.Fatalf("提前刷新应返回新凭证: c=%+v err=%v calls=%d", c4, err, fetchCalls.Load())
	}

	// 5. 冷启动且失败时返回错误
	cold := newCachedSTSCredentialsProvider(35*time.Minute, func(context.Context) (osscredentials.Credentials, time.Time, error) {
		return osscredentials.Credentials{}, time.Time{}, errors.New("sts down")
	})
	if _, err := cold.GetCredentials(context.Background()); err == nil {
		t.Fatal("冷启动失败时应报错")
	}

	// 6. 并发安全校验
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.GetCredentials(context.Background()); err != nil {
				t.Errorf("并发 GetCredentials 失败: %v", err)
			}
		}()
	}
	wg.Wait()
}

func TestBuildReadOnlyBucketPolicy(t *testing.T) {
	check := func(bucket, prefix, wantResource string) {
		t.Helper()
		raw := buildReadOnlyBucketPolicy(bucket, prefix)
		var parsed struct {
			Version   string `json:"Version"`
			Statement []struct {
				Effect   string   `json:"Effect"`
				Action   []string `json:"Action"`
				Resource []string `json:"Resource"`
			} `json:"Statement"`
		}
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			t.Fatalf("策略 JSON 解析失败: %v (%s)", err, raw)
		}
		if parsed.Version != "1" || len(parsed.Statement) != 1 {
			t.Fatalf("策略结构异常: %+v", parsed)
		}
		st := parsed.Statement[0]
		if st.Effect != "Allow" || len(st.Action) != 1 || st.Action[0] != "oss:GetObject" || len(st.Resource) != 1 || st.Resource[0] != wantResource {
			t.Fatalf("策略内容不符: %+v, want resource %q", st, wantResource)
		}
	}

	check("nexus-version", "", "acs:oss:*:*:nexus-version/*")
	check("nexus-version", "win", "acs:oss:*:*:nexus-version/win/*")
}
