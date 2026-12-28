//go:build integration && distill

package repository_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// A synthetic OAuth pool in the offline fixture. No request reaches a provider.
type throttlePeer struct {
	service.HTTPUpstream
	calls atomic.Int64
}

func (p *throttlePeer) DoWithTLS(req *http.Request, proxy string, id int64, limit int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return p.Do(req, proxy, id, limit)
}
func (p *throttlePeer) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	n := p.calls.Add(1)
	code, ct, b := 429, "application/json", `{"detail":"Rate limit exceeded"}`
	if n >= 3 {
		code, ct, b = 200, "text/event-stream", "data: "+fmt.Sprintf(`{"type":"response.completed","response":{"id":"ok_%d","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1234,"output_tokens":51,"total_tokens":1285}}}`, n)+"\n\ndata: [DONE]\n\n"
	}
	return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": {ct}, "X-Request-Id": {fmt.Sprintf("mock-throttle-%d", n)}}, Body: io.NopCloser(strings.NewReader(b)), Request: req}, nil
}

func TestDistillOAuthCooldownAndRecovery(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	peer := &throttlePeer{}
	f := repository.NewDistillHTTPFixture(t, peer)
	// The one eligible account lets us observe all admissions, even if the
	// scheduler would normally prefer another provider.
	_, err := f.DB.ExecContext(t.Context(), `UPDATE accounts SET schedulable=false WHERE name LIKE 'synthetic-0-%' AND name<>'synthetic-0-0'`)
	require.NoError(t, err)
	require.NoError(t, f.Settings.SetRateLimit429CooldownSettings(t.Context(), &service.RateLimit429CooldownSettings{Enabled: true, CooldownSeconds: 10, RetryCount: 0}))
	f.Cfg.Gateway.MaxAccountSwitches = 1
	h := handler.NewOpenAIGatewayHandler(f.Gateway, f.Slots, f.Cache, f.Key, f.Writer, nil, nil, nil, f.Cfg)
	router := gin.New()
	handlers := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: h}
	routes.RegisterDistillGatewayRoutes(router, handlers, middleware.NewAPIKeyAuthMiddleware(f.Key, nil, f.Cfg), f.Key, nil, nil, f.Settings, nil, f.Cfg)
	site := httptest.NewServer(router)
	defer site.Close()
	cli := site.Client()
	cli.Timeout = 15 * time.Second
	call := func(label string, wantStatus int, calls int64) {
		t.Helper()
		req, e := http.NewRequestWithContext(t.Context(), http.MethodPost, site.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-6.3-astra","stream":false,"messages":[{"role":"user","content":"Offline test"}]}`))
		require.NoError(t, e)
		req.Header.Set("Authorization", "Bearer "+f.Secrets[0])
		req.Header.Set("Content-Type", "application/json")
		resp, e := cli.Do(req)
		require.NoError(t, e)
		raw, e := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.NoError(t, e)
		t.Logf("%s http=%d total upstream calls=%d", label, resp.StatusCode, peer.calls.Load())
		require.Equalf(t, calls, peer.calls.Load(), "%s unexpected provider send: %.240s", label, raw)
		if wantStatus == 0 {
			require.GreaterOrEqual(t, resp.StatusCode, 400)
		} else {
			require.Equalf(t, wantStatus, resp.StatusCode, "%s reply: %.240s", label, raw)
		}
	}
	call("first throttle", 429, 1)
	call("blocked during 2s cooldown", 0, 1)
	time.Sleep(2150 * time.Millisecond)
	call("probe throttled", 429, 2)
	time.Sleep(2200 * time.Millisecond)
	call("still blocked during 5s cooldown", 0, 2)
	time.Sleep(3000 * time.Millisecond)
	call("successful probe", 200, 3)
	call("paced warmup", 0, 3)
	time.Sleep(3100 * time.Millisecond)
	call("steady state", 200, 4)
	require.Eventually(t, func() bool {
		var ok bool
		err := f.DB.QueryRowContext(t.Context(), `SELECT (SELECT count(*) FROM usage_logs)=2 AND (SELECT count(*) FROM usage_billing_quotes)=2 AND (SELECT count(*) FROM usage_billing_dedup)=2 AND count(*)=2 AND count(distinct l.request_id)=2
   AND bool_and(q.wallet_debit=l.actual_cost AND q.wallet_debit>0 AND q.debited_user_id=$1 AND q.request_fingerprint=d.request_fingerprint)
   AND sum(q.wallet_debit)=10000-(SELECT balance FROM users WHERE id=$1)
   FROM usage_logs l JOIN usage_billing_quotes q USING(request_id,api_key_id) JOIN usage_billing_dedup d USING(request_id,api_key_id)`, f.User).Scan(&ok)
		return err == nil && ok
	}, 20*time.Second, 100*time.Millisecond)
}
