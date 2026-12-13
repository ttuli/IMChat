package manager

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSTSCredentialProvider_CacheHitAndSoftBackgroundRefresh(t *testing.T) {
	var nowMu sync.Mutex
	curNow := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curNow
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		curNow = curNow.Add(d)
		nowMu.Unlock()
	}

	var calls atomic.Int32
	bgStarted := make(chan struct{}, 1)
	bgRelease := make(chan struct{})

	p := NewSTSCredentialProvider(
		16*time.Minute,
		25*time.Minute,
		time.Minute,
		func(ctx context.Context) (STSCredential, time.Time, error) {
			n := calls.Add(1)
			if n == 2 {
				bgStarted <- struct{}{}
				<-bgRelease
			}
			return STSCredential{
				AccessKeyID:     fmt.Sprintf("ak-%d", n),
				AccessKeySecret: fmt.Sprintf("sk-%d", n),
				SecurityToken:   fmt.Sprintf("tok-%d", n),
			}, getNow().Add(time.Hour), nil
		},
	)
	p.now = getNow

	// 1. 首次冷拉取
	c1, err := p.GetCredentials(context.Background())
	if err != nil {
		t.Fatalf("first GetCredentials failed: %v", err)
	}
	if c1.SecurityToken != "tok-1" || calls.Load() != 1 {
		t.Fatalf("unexpected first creds=%+v calls=%d", c1, calls.Load())
	}

	// 2. 30 分钟后（剩余 30m > softMinValidity 25m）：直接命中缓存不重拉
	advance(30 * time.Minute)
	c2, err := p.GetCredentials(context.Background())
	if err != nil || c2.SecurityToken != "tok-1" || calls.Load() != 1 {
		t.Fatalf("expected cache hit, got creds=%+v err=%v calls=%d", c2, err, calls.Load())
	}

	// 3. 再过 10 分钟（剩余 20m，落入 16m..25m 软刷新窗口）：立即返回旧凭证并后台刷新
	advance(10 * time.Minute)
	c3, err := p.GetCredentials(context.Background())
	if err != nil {
		t.Fatalf("soft refresh call failed: %v", err)
	}
	if c3.SecurityToken != "tok-1" {
		t.Fatalf("soft refresh should immediately return cached tok-1, got %q", c3.SecurityToken)
	}

	select {
	case <-bgStarted:
	case <-time.After(time.Second):
		t.Fatal("background soft refresh was not triggered")
	}

	// 后台刷新进行中再次并发调用仍立即返回旧凭证且不重复触发第三次 fetch
	c4, err := p.GetCredentials(context.Background())
	if err != nil || c4.SecurityToken != "tok-1" {
		t.Fatalf("concurrent soft call failed: creds=%+v err=%v", c4, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected exactly 2 fetches during singleflight soft refresh, got %d", calls.Load())
	}

	// 放行后台刷新后，后续请求拿到新凭证
	close(bgRelease)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		c5, err := p.GetCredentials(context.Background())
		if err != nil {
			t.Fatalf("post-refresh call failed: %v", err)
		}
		if c5.SecurityToken == "tok-2" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("cache was not updated to tok-2 after background refresh finished")
}

func TestSTSCredentialProvider_SingleflightAndHardRefresh(t *testing.T) {
	var calls atomic.Int32
	gate := make(chan struct{})

	p := NewSTSCredentialProvider(
		16*time.Minute,
		25*time.Minute,
		time.Minute,
		func(ctx context.Context) (STSCredential, time.Time, error) {
			n := calls.Add(1)
			<-gate
			return STSCredential{
				AccessKeyID:     fmt.Sprintf("ak-%d", n),
				AccessKeySecret: "sk",
				SecurityToken:   fmt.Sprintf("tok-%d", n),
			}, time.Now().Add(time.Hour), nil
		},
	)

	const workers = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	tokens := make(chan string, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := p.GetCredentials(context.Background())
			if err != nil {
				errs <- err
				return
			}
			tokens <- c.SecurityToken
		}()
	}

	time.Sleep(20 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)
	close(tokens)

	for err := range errs {
		t.Fatalf("worker error: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected singleflight to coalesce %d callers into 1 fetch, got %d", workers, calls.Load())
	}
	for tok := range tokens {
		if tok != "tok-1" {
			t.Fatalf("unexpected token %q", tok)
		}
	}
}

func TestSTSCredentialProvider_FallbackGraceAndColdError(t *testing.T) {
	curNow := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	shouldFail := false

	p := NewSTSCredentialProvider(
		16*time.Minute,
		25*time.Minute,
		time.Minute,
		func(ctx context.Context) (STSCredential, time.Time, error) {
			if shouldFail {
				return STSCredential{}, time.Time{}, errors.New("sts unavailable")
			}
			return STSCredential{
				AccessKeyID:     "ak-1",
				AccessKeySecret: "sk-1",
				SecurityToken:   "tok-1",
			}, curNow.Add(time.Hour), nil
		},
	)
	p.now = func() time.Time { return curNow }

	// 1. 首次成功缓存
	if _, err := p.GetCredentials(context.Background()); err != nil {
		t.Fatalf("initial fetch failed: %v", err)
	}

	// 2. 46 分钟后（剩余 14m <= hardMinValidity 16m，但 > fallbackGrace 1m），刷新失败时兜底复用旧凭证
	curNow = curNow.Add(46 * time.Minute)
	shouldFail = true
	c, err := p.GetCredentials(context.Background())
	if err != nil {
		t.Fatalf("expected fallback to valid cached creds, got err=%v", err)
	}
	if c.SecurityToken != "tok-1" {
		t.Fatalf("expected tok-1 fallback, got %q", c.SecurityToken)
	}

	// 3. 59 分 30 秒后（剩余 30s <= fallbackGrace 1m），不再复用已临过期凭证，直接报错
	curNow = curNow.Add(13*time.Minute + 30*time.Second)
	if _, err := p.GetCredentials(context.Background()); err == nil {
		t.Fatal("expected error when cached creds are within fallback grace")
	}
}

func TestSTSCredentialProvider_CallerTimeoutStillWarmsCache(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})

	p := NewSTSCredentialProvider(
		16*time.Minute,
		25*time.Minute,
		time.Minute,
		func(ctx context.Context) (STSCredential, time.Time, error) {
			calls.Add(1)
			<-release
			return STSCredential{
				AccessKeyID:     "ak-warm",
				AccessKeySecret: "sk-warm",
				SecurityToken:   "tok-warm",
			}, time.Now().Add(time.Hour), nil
		},
	)

	// 模拟首个请求因 3s 路由超时取消，但底层刷新不被中断
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if _, err := p.GetCredentials(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}

	// 放行底层 STS 返回
	close(release)

	// 下一次请求无需重新请求 STS，直接命中已预热缓存
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		c, err := p.GetCredentials(context.Background())
		if err == nil && c.SecurityToken == "tok-warm" {
			if calls.Load() != 1 {
				t.Fatalf("expected only 1 underlying STS fetch, got %d", calls.Load())
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected subsequent request to hit warmed cache")
}

func TestSTSCredentialProvider_WarmupAsync(t *testing.T) {
	var calls atomic.Int32
	done := make(chan struct{})

	p := NewSTSCredentialProvider(
		16*time.Minute,
		25*time.Minute,
		time.Minute,
		func(ctx context.Context) (STSCredential, time.Time, error) {
			calls.Add(1)
			defer close(done)
			return STSCredential{
				AccessKeyID:     "ak-init",
				AccessKeySecret: "sk-init",
				SecurityToken:   "tok-init",
			}, time.Now().Add(time.Hour), nil
		},
	)

	p.WarmupAsync()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("WarmupAsync did not execute")
	}

	c, err := p.GetCredentials(context.Background())
	if err != nil || c.SecurityToken != "tok-init" || calls.Load() != 1 {
		t.Fatalf("expected WarmupAsync to populate cache, got creds=%+v err=%v calls=%d", c, err, calls.Load())
	}
}
