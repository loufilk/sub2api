//go:build unit && distill

package service

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestOAuthThrottleBackoffAndRecovery(t *testing.T) {
	var g oauthThrottle
	a := &Account{ID: 11, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	now := time.Unix(1000, 0)
	var last *oauthThrottleState
	for i, d := range []int{2, 5, 10, 30, 30} {
		state, changed := g.reject(a.ID, now, 0)
		require.True(t, changed)
		require.Equal(t, now.Add(time.Duration(d)*time.Second), state.until)
		require.True(t, g.blocked(a, now))
		require.False(t, g.blocked(&Account{ID: 12, Platform: PlatformOpenAI, Type: AccountTypeOAuth}, now))
		if i > 0 {
			g.finish(a.ID, last, true, now)
		}
		for j := 0; j < 30; j++ {
			v, ok := g.reject(a.ID, now.Add(50*time.Millisecond), 0)
			require.False(t, ok)
			require.Same(t, state, v)
		}
		_, ok := g.admit(a.ID, state.until.Add(-time.Nanosecond))
		require.False(t, ok)
		now = state.until
		require.False(t, g.blocked(a, now))
		last, ok = g.admit(a.ID, now)
		require.True(t, ok)
		require.NotNil(t, last)
		require.True(t, g.blocked(a, now))
		_, ok = g.admit(a.ID, now)
		require.False(t, ok)
		now = now.Add(200 * time.Millisecond)
	}
	g.finish(a.ID, last, true, now)
	require.True(t, g.blocked(a, now))
	for n := 1; n < 6; n++ {
		ts := now.Add(time.Duration(n) * 500 * time.Millisecond)
		p, ok := g.admit(a.ID, ts)
		require.True(t, ok)
		require.Nil(t, p)
		_, ok = g.admit(a.ID, ts)
		require.False(t, ok)
	}
	ts := now.Add(3 * time.Second)
	for range 10 {
		p, ok := g.admit(a.ID, ts)
		require.True(t, ok)
		require.Nil(t, p)
	}
	_, ok := g.states.Load(a.ID)
	require.False(t, ok)
	v, _ := g.reject(a.ID, ts, 0)
	require.Equal(t, ts.Add(2*time.Second), v.until)
}

func TestOAuthThrottleConcurrentProbeAndHints(t *testing.T) {
	var g oauthThrottle
	now := time.Now()
	var opened, acquired atomic.Int64
	var wg sync.WaitGroup
	for i := range 128 {
		wg.Go(func() {
			hint := time.Duration(0)
			if i == 7 {
				hint = 40 * time.Second
			}
			_, ok := g.reject(1, now, hint)
			if ok {
				opened.Add(1)
			}
		})
	}
	wg.Wait()
	v, _ := g.states.Load(int64(1))
	state := v.(*oauthThrottleState)
	require.Equal(t, 0, state.level)
	require.Equal(t, now.Add(40*time.Second), state.until)
	require.LessOrEqual(t, opened.Load(), int64(2))
	for range 128 {
		wg.Go(func() {
			if _, ok := g.admit(1, state.until); ok {
				acquired.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, acquired.Load())
	v, _ = g.states.Load(int64(1))
	probe := v.(*oauthThrottleState)
	g.finish(1, probe, false, state.until)
	_, ok := g.admit(1, state.until)
	require.False(t, ok)
	p, ok := g.admit(1, state.until.Add(2*time.Second))
	require.True(t, ok)
	g.finish(1, probe, true, state.until.Add(3*time.Second))
	v, _ = g.states.Load(int64(1))
	require.Same(t, p, v)
}

func TestOAuthThrottleZeroRetryDoesNotDefer(t *testing.T) {
	repo := &oauth429RateLimitRepo{}
	settings := newMockSettingRepo()
	settings.data[SettingKeyRateLimit429CooldownSettings] = `{"enabled":true,"cooldown_seconds":10}`
	policy := NewSettingService(settings, &config.Config{})
	rl := NewRateLimitService(repo, nil, &config.Config{}, nil, nil)
	rl.SetSettingService(policy)
	svc := &OpenAIGatewayService{rateLimitService: rl, settingService: policy}
	rl.SetAccountRuntimeBlocker(svc)
	a := &Account{ID: 7, Type: AccountTypeOAuth, Platform: PlatformOpenAI}
	ctx := WithGateway429Budget(t.Context(), policy)
	body := []byte(`{"detail":"Rate limit exceeded"}`)
	before := time.Now()
	svc.handleOpenAIAccountUpstreamError(ctx, a, 429, http.Header{"Retry-After": {"14"}}, body, "gpt-6.3-astra")
	v, ok := svc.oauthThrottle.states.Load(a.ID)
	require.True(t, ok)
	require.True(t, v.(*oauthThrottleState).until.After(before.Add(13999*time.Millisecond)))
	require.Zero(t, repo.setRateLimitedCalls)
	require.True(t, svc.isOpenAIAccountRequestRuntimeBlocked(a, "gpt-6.3-astra", false))
	require.True(t, svc.isOpenAIAccountRequestRuntimeBlocked(a, "gpt-6.2-sol", false))
	require.False(t, svc.ShouldRetryOpenAIOAuth429(a, nil, body))
	require.False(t, svc.shouldRetryOpenAIOAuth429OnSameAccountWithResponse(a, 429, false, nil, body))
	_, ok = svc.openaiOAuth429RetryStartedAt.Load(a.ID)
	require.False(t, ok)
	out, err := svc.forwardRelayAttempt(ctx, a, "gpt-6.3-astra", func() (*OpenAIForwardResult, error) { t.Fatal("blocked request dispatched"); return nil, nil })
	require.Nil(t, out)
	require.True(t, IsOpenAIInitialAdmissionRejection(err))
	svc.ClearAccountSchedulingBlock(a.ID)
	require.False(t, svc.oauthThrottle.blocked(a, time.Now()))
	require.Zero(t, policy.gateway429RetryCount(ctx))
}

func TestOAuthThrottlePolicyIsolation(t *testing.T) {
	settings := newMockSettingRepo()
	settings.data[SettingKeyRateLimit429CooldownSettings] = `{"enabled":true,"cooldown_seconds":10}`
	policy := NewSettingService(settings, &config.Config{})
	ctx := WithGateway429Budget(t.Context(), policy)
	a := &Account{ID: 7, Type: AccountTypeOAuth, Platform: PlatformOpenAI}
	svc := &OpenAIGatewayService{}
	for _, other := range []*Account{nil, {ID: 8, Type: AccountTypeAPIKey, Platform: PlatformOpenAI}, {ID: 9, Type: AccountTypeGateway, Platform: PlatformGateway}, {ID: 10, Type: AccountTypeOAuth, Platform: PlatformGrok}, {ID: 11, Type: AccountTypeOAuth, Platform: PlatformOpenAI, ParentAccountID: &a.ID}, {ID: 12, Type: AccountTypeOAuth, Platform: PlatformOpenAI, Extra: map[string]any{OpenAISIWCEnabledKey: true}}} {
		require.False(t, svc.applyOAuthThrottle(ctx, other, nil, nil))
	}
	require.False(t, svc.applyOAuthThrottle(t.Context(), a, nil, nil))
	require.False(t, svc.applyOAuthThrottle(ctx, a, nil, []byte(`{"error":{"code":"insufficient_quota"}}`)))
	svc.handleOpenAIAccountUpstreamError(ctx, a, http.StatusBadGateway, nil, nil)
	require.False(t, svc.oauthThrottle.blocked(a, time.Now()))
	require.NoError(t, policy.SetRateLimit429CooldownSettings(ctx, &RateLimit429CooldownSettings{Enabled: true, CooldownSeconds: 10, RetryCount: 1}))
	require.Equal(t, 1, policy.gateway429RetryCount(ctx))
	require.False(t, svc.applyOAuthThrottle(ctx, a, nil, nil))
	require.NoError(t, policy.SetRateLimit429CooldownSettings(ctx, &RateLimit429CooldownSettings{Enabled: false, CooldownSeconds: 10}))
	require.False(t, svc.applyOAuthThrottle(ctx, a, nil, nil))
}

func TestOAuthThrottleProbeCleanup(t *testing.T) {
	for _, cancelled := range []bool{true, false} {
		svc := &OpenAIGatewayService{}
		a := &Account{ID: 11, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
		svc.oauthThrottle.reject(a.ID, time.Now().Add(-3*time.Second), 0)
		ctx, cancel := context.WithCancel(t.Context())
		result, err := svc.forwardRelayAttempt(ctx, a, "m", func() (*OpenAIForwardResult, error) {
			require.True(t, svc.oauthThrottle.blocked(a, time.Now()))
			if cancelled {
				cancel()
			}
			return &OpenAIForwardResult{}, nil
		})
		cancel()
		require.NotNil(t, result)
		require.NoError(t, err)
		v, _ := svc.oauthThrottle.states.Load(a.ID)
		next := v.(*oauthThrottleState)
		require.False(t, next.probe)
		require.Equal(t, cancelled, next.rampUntil.IsZero())
	}
}
