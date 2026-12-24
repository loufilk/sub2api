//go:build unit

package handler

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestGateway429NoSwitchNoBudgetOrStateChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
		defer cancel()
		ctx = service.WithGateway429Budget(ctx, service.NewSettingService(&gateway429Repo{count: 1}, nil))
		state := NewFailoverState(0, true)
		fail := &service.UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{"Retry-After": {"1"}}, RetryableOnSameAccount: true, SameAccountRetryDelay: time.Second}
		start := time.Now()
		require.Equal(t, FailoverExhausted, state.HandleFailoverError(ctx, nil, 1, service.PlatformOpenAI, 1, fail))
		require.Zero(t, time.Since(start))
		require.Empty(t, state.FailedAccountIDs)
		require.Zero(t, state.SwitchCount)
		require.False(t, state.ForceCacheBilling)
		require.Zero(t, state.SameAccountRetryCount[1])
		// Check with a feasible delay: asking about the original 1s delay would
		// conflate a deadline rejection with a consumed retry allowance.
		require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
		require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	})
}
func TestGateway429AccountDeadlineReplansOnlyWhenAllowed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scope  service.GatewayFailureScope
		permit bool
	}{
		{"account", service.GatewayFailureScopeAccount, true},
		{"provider", service.GatewayFailureScopeProvider, false},
		{"unknown", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
				defer cancel()
				ctx = service.WithGateway429Budget(ctx, service.NewSettingService(&gateway429Repo{count: 1}, nil))
				state := NewFailoverState(1, false)
				fail := &service.UpstreamFailoverError{StatusCode: 429, Scope: tc.scope, ResponseHeaders: http.Header{"Retry-After": {"1"}}, RetryableOnSameAccount: true, SameAccountRetryDelay: time.Second}
				start := time.Now()
				action := state.HandleFailoverError(ctx, nil, 1, service.PlatformOpenAI, 1, fail)
				require.Zero(t, time.Since(start))
				if tc.permit {
					require.Equal(t, FailoverContinue, action)
					require.Equal(t, 1, state.SwitchCount)
					require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
				} else {
					require.Equal(t, FailoverExhausted, action)
					require.Empty(t, state.FailedAccountIDs)
				}
			})
		})
	}
}

func TestGateway429WSTurnDoesNotResetOnReplay(t *testing.T) {
	ctx := service.WithGateway429Budget(t.Context(), service.NewSettingService(&gateway429Repo{count: 1}, nil))
	derived, cancel := context.WithCancel(ctx)
	defer cancel()
	var turns wsRetryTurns
	counts := map[int64]int{9: 1}
	turns.beginAttempt()
	turns.observe(derived, 1)
	require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	require.False(t, service.AllowGateway429Retry(derived, 429, nil, nil))
	turns.observe(derived, 2)
	require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	turns.observe(derived, 2)
	require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	turns.finishAttempt(counts)
	require.Empty(t, counts)
	counts[9] = 1
	turns.beginAttempt()
	turns.observe(derived, 1)
	require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	turns.finishAttempt(counts)
	require.Equal(t, 1, counts[9])
	turns.observe(derived, 2)
	require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
}

func TestGateway429LiveWritesStatusAndHint(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequestWithContext(service.WithGateway429Budget(t.Context(), nil), http.MethodPost, "/v1/live", nil)
	f := &service.UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{"Retry-After": {"3"}}, ResponseBody: []byte("PRIVATE_UPSTREAM")}
	(&OpenAIGatewayHandler{}).writeLiveCreateError(c, f)
	require.Equal(t, 429, rec.Code)
	require.Equal(t, "3", rec.Header().Get("Retry-After"))
	require.Contains(t, rec.Body.String(), "rate_limit_error")
	require.NotContains(t, rec.Body.String(), "PRIVATE_UPSTREAM")
}

func TestGateway429TerminalPolicyDoesNotReserveReplay(t *testing.T) {
	h := &OpenAIGatewayHandler{gatewayService: &service.OpenAIGatewayService{}}
	account := &service.Account{ID: 31, Type: service.AccountTypeOAuth, Platform: service.PlatformOpenAI}
	ctx := service.WithGateway429Budget(t.Context(), service.NewSettingService(&gateway429Repo{count: 1}, nil))
	e := &service.UpstreamFailoverError{StatusCode: 429}
	var state service.OpenAIOAuth429FailoverState
	require.False(t, h.admit429Switch(ctx, account, e, 0, 0, &state))
	require.False(t, h.admit429Switch(ctx, account, e, 2, 5, &state))
	e.NextAccountAction = service.NextAccountStop
	require.False(t, h.admit429Switch(ctx, account, e, 0, 5, &state))
	e.NextAccountAction = service.NextAccountRetry
	e.Scope = service.GatewayFailureScopeRequest
	e.RequestScopedTransient = true
	require.False(t, h.admit429Switch(ctx, account, e, 0, 5, &state))
	e.RequestScopedTransient = false
	require.True(t, h.admit429Switch(ctx, account, e, 0, 5, &state))
	require.False(t, h.admit429Switch(ctx, account, e, 1, 5, &state))
}

func TestGateway429OAuthQuotaHintOnlyAppliesToExhaustedAccount(t *testing.T) {
	for _, route := range []string{"chat", "responses"} {
		for _, tc := range []struct {
			name        string
			limit       int
			body        string
			code        int
			calls       []int64
			replacement string
		}{
			{"quota", 1, `{"error":{"type":"usage_limit_reached"}}`, 200, []int64{1, 2}, ""},
			{"paused replacement", 1, `{"error":{"type":"usage_limit_reached"}}`, 503, []int64{1}, "paused"},
			{"cooling replacement", 1, `{"error":{"type":"usage_limit_reached"}}`, 429, []int64{1}, "cooldown"},
			{"unknown", 1, `{"error":{"message":"please retry later"}}`, 429, []int64{1}, ""},
			{"disabled", 0, `{"error":{"type":"usage_limit_reached"}}`, 429, []int64{1}, ""},
			{"provider", 1, `{"error":{"code":"rate_limit_exceeded"}}`, 429, []int64{1}, ""},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				ctx = service.WithGateway429Budget(ctx, service.NewSettingService(&gateway429Repo{count: tc.limit}, nil))
				upstream := &excelBPSFailoverUpstream{answer: func(call int) *http.Response {
					if call != 0 {
						return excelBPSCompleted()
					}
					resp := excelBPS429("60")
					resp.Body = io.NopCloser(strings.NewReader(tc.body))
					return resp
				}}
				repo := &initialAdmissionRepo{}
				h := newInitialAdmissionHandler(t, repo, upstream)
				for i := range repo.accounts {
					repo.accounts[i].Extra = nil
				}
				if tc.replacement != "" {
					// Change eligibility after selection. Only a route cooldown is a
					// retryable initial rejection. A policy pause must stay terminal.
					h.maxAccountSwitches = 1
					repo.onRead = func() {
						if repo.initialReads[len(repo.initialReads)-1] == 2 {
							if tc.replacement == "paused" {
								repo.accounts[1].PerformancePaused = true
							} else {
								h.gatewayService.BlockAccountScheduling(&repo.accounts[1], time.Now().Add(time.Minute), "concurrent cooldown")
							}
						}
					}
				}
				c, w := newExcelBPSFailoverTestContext(ctx, false)
				if route == "chat" {
					body := `{"model":"gpt-6-astra","messages":[{"role":"user","content":"hello"}]}`
					c.Request.URL.Path = "/v1/chat/completions"
					c.Request.Body = io.NopCloser(strings.NewReader(body))
					c.Request.ContentLength = int64(len(body))
					h.ChatCompletions(c)
				} else {
					h.Responses(c)
				}
				require.NoError(t, ctx.Err())
				require.Equal(t, tc.calls, upstream.calls())
				require.Equal(t, tc.code, w.Code)
				if tc.replacement != "" {
					require.Contains(t, repo.initialReads, int64(2))
					if tc.replacement == "paused" {
						require.Contains(t, w.Body.String(), "admission_unavailable")
					} else {
						require.Contains(t, w.Body.String(), "rate_limit_error")
					}
					repo.slots.mu.Lock()
					defer repo.slots.mu.Unlock()
					require.Equal(t, repo.slots.accountAcquireCalls, repo.slots.accountReleaseCalls)
				}
				require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
			})
		}
	}
}
