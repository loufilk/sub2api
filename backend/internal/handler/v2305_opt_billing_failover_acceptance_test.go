package handler

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type v2305OptOAuthRepo struct {
	service.AccountRepository
	account service.Account
}

func (r *v2305OptOAuthRepo) GetOpenAITurnAdmission(_ context.Context, id int64) (*service.Account, *service.Account, error) {
	if id != r.account.ID {
		return nil, nil, service.ErrAccountNotFound
	}
	a := r.account
	return &a, nil, nil
}

type v2305OptRateLimited struct {
	service.HTTPUpstream
	retryAfter string
	calls      int
}

func (u *v2305OptRateLimited) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.calls++
	req.Body.Close()
	headers := http.Header{"Content-Type": {"application/json"}}
	if u.retryAfter != "" {
		headers.Set("Retry-After", u.retryAfter)
	}
	return &http.Response{StatusCode: http.StatusTooManyRequests, Header: headers, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"slow down","type":"rate_limit_error"}}`))}, nil
}

func TestV2305OptHandler_OAuth429DeadlineAndRetryAfter(t *testing.T) {
	repo := &v2305OptOAuthRepo{account: service.Account{
		ID: 9, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true,
		Credentials: map[string]any{"access_token": "synthetic-placeholder"},
	}}
	upstream := &v2305OptRateLimited{}
	gateway := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, upstream, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(gateway.StopOpenAICodexTicketHarvester)
	t.Cleanup(gateway.CloseOpenAIWSPool)
	// Exercise the service's real deadline and header parsing before handing the error to the loop.
	forward := func(after string) *service.UpstreamFailoverError {
		t.Helper()
		upstream.retryAfter = after
		body := `{"model":"gpt-5.4","messages":[{"role":"user","content":"synthetic"}]}`
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		_, err := gateway.ForwardAsChatCompletions(context.Background(), c, &repo.account, []byte(body), "", "")
		var limited *service.UpstreamFailoverError
		require.ErrorAs(t, err, &limited)
		require.Equal(t, http.StatusTooManyRequests, limited.StatusCode)
		return limited
	}
	start := time.Now()
	first := forward("")
	deadline := first.SameAccountRetryDeadline
	require.False(t, deadline.Before(start.Add(2*time.Minute)))
	require.False(t, deadline.After(time.Now().Add(2*time.Minute)))
	require.True(t, sameAccountRetryAllowed(first, 100, 0))
	require.Equal(t, 500*time.Millisecond, sameAccountRetryDelayFor(first, 1))
	limited := forward("3")
	require.Equal(t, deadline, limited.SameAccountRetryDeadline)
	require.Equal(t, 3*time.Second, sameAccountRetryDelayFor(limited, 10))
	require.True(t, sameAccountRetryAllowed(limited, 100, 1))
	require.Equal(t, 8*time.Second, sameAccountRetryDelayFor(forward("30"), 1))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	state := NewFailoverState(3, false)
	require.Equal(t, FailoverCanceled, state.HandleFailoverError(ctx, nil, repo.account.ID, service.PlatformOpenAI, 3, limited))
	require.Empty(t, state.SameAccountRetryCount)
	require.Zero(t, state.SwitchCount)
	require.Equal(t, 3, upstream.calls)
	limited.SameAccountRetryDeadline = time.Now().Add(-time.Second)
	require.False(t, sameAccountRetryDeadlineAllows(limited))
	require.False(t, sameAccountRetryAllowed(limited, 0, 100))
}
