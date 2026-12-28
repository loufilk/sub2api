//go:build integration && distill

package repository_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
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
	"github.com/tidwall/gjson"
)

// A real HTTP handler, scheduler, PostgreSQL wallet and Redis. Only the
// upstream transport is replaced. No network request reaches a provider.
type prompt9900Peer struct {
	service.HTTPUpstream
	mu      sync.Mutex
	ids     []int64
	fail    int
	calls   int
	scaled  bool
	replies []frameReply
}

type frameReply struct {
	prompt, cache, output int
	refusal               bool
}

func (p *prompt9900Peer) DoWithTLS(r *http.Request, proxy string, id int64, n int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return p.Do(r, proxy, id, n)
}
func (p *prompt9900Peer) Do(r *http.Request, _ string, id int64, _ int) (*http.Response, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ids = append(p.ids, id)
	p.calls++
	b, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil || r.URL.Path != "/v1/responses" || bytes.Count(b, []byte(`"type":"input_image"`)) != 41 || bytes.Count(b, []byte(`"detail":"high"`)) != 41 {
		return nil, fmt.Errorf("incorrect upstream frame payload")
	}
	n, content := 32246, "final answer"
	if len(p.ids) <= p.fail {
		n, content = 9900, "blocked answer"
	}
	frame := fmt.Sprintf("data: "+`{"type":"response.completed","response":{"id":"resp_%d","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"%s"}]}],"usage":{"input_tokens":%d,"input_tokens_details":{"cached_tokens":9728},"output_tokens":49,"total_tokens":%d}}}`+"\n\ndata: [DONE]\n\n", p.calls, content, n, n+49)
	if p.scaled && n == 9900 {
		frame = strings.NewReplacer(`"input_tokens":9900`, `"input_tokens":20204`, `"cached_tokens":9728`, `"cached_tokens":19853`, `"output_tokens":49`, `"output_tokens":100`, `"total_tokens":9949`, `"total_tokens":20304`).Replace(frame)
	}
	if len(p.replies) >= len(p.ids) {
		u := p.replies[len(p.ids)-1]
		part := `{"type":"output_text","text":"unverified sentinel"}`
		if u.refusal {
			part = `{"type":"refusal","refusal":"explicit refusal"}`
		}
		frame = fmt.Sprintf("data: "+`{"type":"response.completed","response":{"id":"reply_%d","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[%s]}],"usage":{"input_tokens":%d,"input_tokens_details":{"cached_tokens":%d},"output_tokens":%d,"total_tokens":%d}}}`+"\n\ndata: [DONE]\n\n", p.calls, part, u.prompt, u.cache, u.output, u.prompt+u.output)
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}, "X-Request-Id": []string{fmt.Sprintf("upstream-%d", p.calls)}}, Body: io.NopCloser(strings.NewReader(frame)), Request: r}, nil
}

func TestDistillPrompt9900FailoverAndWallet(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	peer := &prompt9900Peer{}
	f := repository.NewDistillHTTPFixture(t, peer)
	f.Cfg.Gateway.MaxAccountSwitches = 5
	h := handler.NewOpenAIGatewayHandler(f.Gateway, f.Slots, f.Cache, f.Key, f.Writer, nil, nil, nil, f.Cfg)
	router := gin.New()
	auth := middleware.NewAPIKeyAuthMiddleware(f.Key, nil, f.Cfg)
	handlers := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: h}
	routes.RegisterDistillGatewayRoutes(router, handlers, auth, f.Key, nil, nil, nil, nil, f.Cfg)
	site := httptest.NewServer(router)
	defer site.Close()
	cli := site.Client()
	cli.Timeout = 30 * time.Second
	const frame = `,{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,YWJj","detail":"high"}}`
	request := `{"model":"gpt-6.3-astra","stream":false,"messages":[{"role":"user","content":[{"type":"text","text":"Describe the frames."}` + strings.Repeat(frame, 41) + `]}]}`
	_, err := f.DB.ExecContext(t.Context(), `INSERT INTO settings (key,value,updated_at) VALUES ($1,'true',now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()`, service.SettingKeyOpenAIChatImageIntegrityEnabled)
	require.NoError(t, err)
	var billedIDs []int64
	var keyID int64
	require.NoError(t, f.DB.QueryRowContext(t.Context(), "SELECT id FROM api_keys WHERE key=$1", f.Secrets[1]).Scan(&keyID))
	for i, tc := range []struct {
		enabled                         bool
		invalid, attempts, code, prompt int
		direct, scaled                  bool
	}{
		{true, 99, 3, 429, 0, false, false},
		{true, 2, 3, 200, 32246, false, false},
		{true, 1, 2, 200, 32246, false, false},
		{true, 0, 1, 200, 32246, false, false},
		{false, 1, 1, 200, 9900, false, false},
		{false, 99, 1, 429, 0, true, true},
		{false, 99, 1, 429, 0, true, false},
		{false, 0, 1, 200, 32246, true, false},
	} {
		_, err := f.DB.ExecContext(t.Context(), `INSERT INTO settings (key,value,updated_at) VALUES ($1,$2,now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()`, service.SettingKeyOpenAIPrompt9900FailoverEnabled, fmt.Sprint(tc.enabled))
		require.NoError(t, err)
		if tc.direct {
			_, err = f.DB.ExecContext(t.Context(), `INSERT INTO settings (key,value,updated_at) VALUES ($1,$2,now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()`, service.SettingKeyOpenAIChatImageKeyModes, fmt.Sprintf(`{"%d":"strict"}`, keyID))
			require.NoError(t, err)
		}
		// A direct SQL update simulates a save by another running worker.
		if !tc.enabled {
			time.Sleep(1100 * time.Millisecond)
		}
		peer.mu.Lock()
		peer.ids = nil
		peer.fail = tc.invalid
		peer.scaled = tc.scaled
		peer.mu.Unlock()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, site.URL+"/v1/chat/completions", strings.NewReader(request))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+f.Secrets[1])
		req.Header.Set("X-Client-Request-ID", fmt.Sprintf("vision-check-%d", i))
		resp, err := cli.Do(req)
		require.NoError(t, err)
		payload, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		peer.mu.Lock()
		ids := slices.Clone(peer.ids)
		peer.mu.Unlock()
		require.Equalf(t, tc.code, resp.StatusCode, "case=%d attempts=%v reply=%.250s", i, ids, payload)
		require.Len(t, ids, tc.attempts)
		for j, id := range ids {
			require.NotContains(t, ids[:j], id)
		}
		if tc.enabled || tc.direct {
			require.NotContains(t, string(payload), "blocked answer")
		}
		if tc.code == http.StatusTooManyRequests {
			require.Equal(t, "3", resp.Header.Get("Retry-After"))
			require.Equal(t, "rate_limit_error", gjson.GetBytes(payload, "error.type").Str)
			wantCode := "image_input_retry_exhausted"
			if tc.direct {
				wantCode = "image_input_unverified"
			}
			require.Equal(t, wantCode, gjson.GetBytes(payload, "error.code").Str)
			require.False(t, gjson.GetBytes(payload, "usage").Exists())
			require.False(t, gjson.GetBytes(payload, "choices").Exists())
		} else {
			require.EqualValues(t, tc.prompt, gjson.GetBytes(payload, "usage.prompt_tokens").Int())
			if tc.enabled || tc.direct {
				require.Contains(t, string(payload), "final answer")
			} else {
				require.Contains(t, string(payload), "blocked answer")
			}
			billedIDs = append(billedIDs, ids[len(ids)-1])
		}
		t.Logf("enabled=%t anomalies=%d upstream_accounts=%v response=%d prompt=%d", tc.enabled, tc.invalid, ids, tc.code, tc.prompt)
	}
	require.Eventually(t, func() bool {
		var done bool
		err := f.DB.QueryRowContext(t.Context(), `SELECT (SELECT count(*) FROM usage_logs)=5 AND (SELECT count(*) FROM usage_billing_quotes)=5 AND (SELECT count(*) FROM usage_billing_dedup)=5 AND count(*)=5 AND count(distinct l.request_id)=5
 AND count(*) filter (WHERE l.input_tokens+l.cache_read_tokens=32246)=4 AND count(*) filter (WHERE l.input_tokens+l.cache_read_tokens=9900)=1
 AND bool_and(q.wallet_debit>0 AND q.wallet_debit=l.actual_cost AND d.request_fingerprint=q.request_fingerprint AND q.debited_user_id=l.user_id)
 AND sum(q.wallet_debit)=10000-(SELECT balance FROM users WHERE id=$1)
 FROM usage_logs l JOIN usage_billing_quotes q USING(request_id,api_key_id) JOIN usage_billing_dedup d USING(request_id,api_key_id)`, f.User).Scan(&done)
		return err == nil && done
	}, 30*time.Second, 100*time.Millisecond)
	rows, err := f.DB.QueryContext(t.Context(), "SELECT account_id FROM usage_logs ORDER BY account_id")
	require.NoError(t, err)
	defer rows.Close()
	var charged []int64
	for rows.Next() {
		var id int64
		require.NoError(t, rows.Scan(&id))
		charged = append(charged, id)
	}
	require.NoError(t, rows.Err())
	require.ElementsMatch(t, billedIDs, charged)
}
