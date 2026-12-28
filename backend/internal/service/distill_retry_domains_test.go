//go:build unit && distill

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func retryTestGateway(id int64, u string) Account {
	return Account{ID: id, Type: AccountTypeGateway, Platform: PlatformGateway, Credentials: map[string]any{"base_url": u}}
}

func TestDistillDomainIdentity(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{"https://Example.COM.:8443/v1/", "example.com"},
		{"http://EXAMPLE.com/api", "example.com"},
		{"https://b.example.com/", "b.example.com"},
		{"https://例子.测试/path", "xn--fsqu00a.xn--0zwm56d"},
		{"https://[2001:0db8:0::1]:443/", "2001:db8::1"},
		{"https://[::ffff:192.0.2.1]/", "192.0.2.1"},
		{"not a URL", ""}, {"file:///tmp/something", ""}, {"", ""},
	} {
		a := retryTestGateway(1, tc.raw)
		require.Equal(t, tc.want, distillUpstreamHost(&a))
		projected := &Account{Type: AccountTypeAPIKey, Platform: PlatformOpenAI, gatewayProtocolSource: &a}
		require.Equal(t, tc.want, distillUpstreamHost(projected))
	}
	require.Empty(t, distillUpstreamHost(nil))
	require.Equal(t, "chatgpt.com", distillUpstreamHost(&Account{Type: AccountTypeOAuth, Platform: PlatformOpenAI}))
	require.Equal(t, "api.openai.com", distillUpstreamHost(&Account{Type: AccountTypeAPIKey, Platform: PlatformOpenAI}))
}

func TestDistillDomainMaskOnlyOnRealSwitch(t *testing.T) {
	a := []Account{
		retryTestGateway(1, "https://one.invalid"),
		retryTestGateway(2, "https://ONE.invalid:8080/api"),
		retryTestGateway(3, "https://b.invalid"),
		retryTestGateway(4, "https://b.invalid/v1"),
		retryTestGateway(5, "https://c.invalid"),
		retryTestGateway(6, ""),
	}
	orig := map[int64]struct{}{1: {}, 99: {}}
	var h DistillRetryDomains
	require.Same(t, t.Context(), h.SelectionContext(t.Context()))
	_, ok := distillDomainExclusions(a, orig, h.hosts)
	require.False(t, ok)
	h.Remember(&a[0])
	h.Remember(&a[1])
	require.Len(t, h.hosts, 1)
	masked, ok := distillDomainExclusions(a, orig, h.hosts)
	require.True(t, ok)
	require.Equal(t, map[int64]struct{}{1: {}, 2: {}, 6: {}, 99: {}}, masked)
	require.Equal(t, map[int64]struct{}{1: {}, 99: {}}, orig)
	h.Remember(&a[2])
	orig[3] = struct{}{}
	masked, ok = distillDomainExclusions(a, orig, h.hosts)
	require.True(t, ok)
	require.Contains(t, masked, int64(4))
	require.NotContains(t, masked, int64(5))
	// If every remaining account shares a failed host, use the original policy.
	_, ok = distillDomainExclusions(a[:4], orig, h.hosts)
	require.False(t, ok)
	_, ok = distillDomainExclusions(a, nil, h.hosts)
	require.False(t, ok)
	h.Remember(&a[4])
	_, ok = distillDomainExclusions(a, orig, h.hosts)
	require.False(t, ok)
}

func TestDistillDomainFallbackBoundaries(t *testing.T) {
	ctx := t.Context()
	require.True(t, distillMayRelaxDomain(ctx, nil, ErrNoAvailableAccounts))
	require.True(t, distillMayRelaxDomain(ctx, nil, ErrOpenAIRPMExhausted))
	require.False(t, distillMayRelaxDomain(ctx, nil, errors.New("database unavailable")))
	require.False(t, distillMayRelaxDomain(ctx, &AccountSelectionResult{Account: &Account{ID: 1}, Acquired: true}, nil))
	require.False(t, distillMayRelaxDomain(ctx, &AccountSelectionResult{ReleaseFunc: func() {}}, ErrNoAvailableAccounts))
	w := &AccountSelectionResult{Account: &Account{ID: 3}, WaitPlan: &AccountWaitPlan{}}
	require.True(t, distillMayRelaxDomain(ctx, w, nil))
	w.stickySessionHit = true
	require.False(t, distillMayRelaxDomain(ctx, w, nil))
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.False(t, distillMayRelaxDomain(cancelCtx, nil, ErrNoAvailableAccounts))
	group := int64(2)
	var h DistillRetryDomains
	a := retryTestGateway(1, "https://one.invalid")
	h.Remember(&a)
	s := &OpenAIGatewayService{}
	// No repository or snapshots: a read on any of these paths would panic.
	for _, tc := range []struct {
		ctx  context.Context
		prev string
	}{
		{ctx, ""}, {h.SelectionContext(ctx), "resp_pinned"}, {h.SelectionContext(cancelCtx), ""},
		{h.SelectionContext(context.WithValue(ctx, deepseekFileAccountKey{}, int64(3))), ""},
	} {
		_, ok := s.distillAlternateDomains(tc.ctx, &group, PlatformOpenAI, tc.prev, map[int64]struct{}{1: {}})
		require.False(t, ok)
	}
}
