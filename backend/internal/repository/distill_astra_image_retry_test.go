//go:build integration && distill

package repository_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestDistillAstraThreeAttemptsAndWallet(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	peer := &prompt9900Peer{}
	f := repository.NewDistillHTTPFixture(t, peer)
	// Production allows just one ordinary switch. The image-specific budget
	// must still permit two different replacements.
	f.Cfg.Gateway.MaxAccountSwitches = 1
	var kid int64
	require.NoError(t, f.DB.QueryRowContext(t.Context(), "SELECT id FROM api_keys WHERE key=$1", f.Secrets[1]).Scan(&kid))
	_, err := f.DB.ExecContext(t.Context(), `INSERT INTO settings(key,value,updated_at) VALUES ($1,$2,now()),($3,'true',now()),($4,'false',now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()`, service.SettingKeyOpenAIChatImageKeyModes, fmt.Sprintf(`{"%d":"failover"}`, kid), service.SettingKeyOpenAIChatImageIntegrityEnabled, service.SettingKeyOpenAIPrompt9900FailoverEnabled)
	require.NoError(t, err)
	h := handler.NewOpenAIGatewayHandler(f.Gateway, f.Slots, f.Cache, f.Key, f.Writer, nil, nil, nil, f.Cfg)
	router := gin.New()
	handlers := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: h}
	routes.RegisterDistillGatewayRoutes(router, handlers, middleware.NewAPIKeyAuthMiddleware(f.Key, nil, f.Cfg), f.Key, nil, nil, nil, nil, f.Cfg)
	site := httptest.NewServer(router)
	defer site.Close()
	cli := site.Client()
	cli.Timeout = 30 * time.Second
	const part = `,{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,YWJj","detail":"high"}}`
	body := `{"model":"gpt-6.3-astra","stream":false,"messages":[{"role":"user","content":[{"type":"text","text":"Read these frames."}` + strings.Repeat(part, 41) + `]}]}`
	a := frameReply{9900, 9728, 49, false}
	b := frameReply{12375, 12160, 61, false}
	c := frameReply{20204, 19853, 100, false}
	d := frameReply{20216, 11755, 100, false}
	type scenario struct {
		name           string
		seq            []frameReply
		attempts, code int
	}
	cases := []scenario{{"normal", nil, 1, 200}}
	for _, u := range []frameReply{a, b, c, d} {
		cases = append(cases, scenario{fmt.Sprintf("%d-then-pass", u.prompt), []frameReply{u}, 2, 200}, scenario{fmt.Sprintf("%d-third-pass", u.prompt), []frameReply{u, u}, 3, 200}, scenario{fmt.Sprintf("%d-exhaust", u.prompt), []frameReply{u, u, u}, 3, 429})
	}
	cases = append(cases, scenario{"mixed-exhaust", []frameReply{a, c, b}, 3, 429}, scenario{"mixed-recover", []frameReply{d, b}, 3, 200}, scenario{"provider-refusal", []frameReply{{20204, 19853, 100, true}}, 1, 400})
	charged := make(map[string]int64)
	for i, tc := range cases {
		peer.mu.Lock()
		peer.ids = nil
		peer.replies = tc.seq
		peer.mu.Unlock()
		id := fmt.Sprintf("astra-retry-%d", i)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, site.URL+"/v1/chat/completions", strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+f.Secrets[1])
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Client-Request-ID", id)
		resp, err := cli.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.NoError(t, err)
		peer.mu.Lock()
		ids := slices.Clone(peer.ids)
		peer.mu.Unlock()
		require.Equalf(t, tc.code, resp.StatusCode, "%s ids=%v reply=%.280s", tc.name, ids, raw)
		require.Len(t, ids, tc.attempts, tc.name)
		for j, aid := range ids {
			require.NotContains(t, ids[:j], aid)
		}
		require.NotContains(t, string(raw), "unverified sentinel")
		if tc.code == 200 {
			require.EqualValues(t, 32246, gjson.GetBytes(raw, "usage.prompt_tokens").Int())
			require.Contains(t, string(raw), "final answer")
			usageID := resp.Header.Get(service.ProviderUsageIDHeader)
			require.NotEmpty(t, usageID)
			require.Equal(t, service.ClientUsageRequestID(resp.Header.Get("X-Client-Request-ID")), usageID)
			require.NotContains(t, charged, usageID)
			charged[usageID] = ids[len(ids)-1]
		} else {
			require.False(t, gjson.GetBytes(raw, "usage").Exists())
			require.False(t, gjson.GetBytes(raw, "choices").Exists())
			if tc.code == 429 {
				require.Equal(t, "3", resp.Header.Get("Retry-After"))
				require.Equal(t, "image_safety_review_suspected", gjson.GetBytes(raw, "error.code").Str)
				require.Equal(t, "rate_limit_error", gjson.GetBytes(raw, "error.type").Str)
				require.Contains(t, gjson.GetBytes(raw, "error.message").Str, "可能触发安全审核")
				require.Contains(t, gjson.GetBytes(raw, "error.message").Str, "未扣费")
			}
		}
		t.Logf("case=%s attempts=%v http=%d", tc.name, ids, tc.code)
	}
	// All and only successful requests have one quote, one debit and a usage
	// record on the final upstream. Check both wallet totals and individual IDs.
	require.Eventually(t, func() bool {
		var ok bool
		err := f.DB.QueryRowContext(t.Context(), `SELECT (SELECT count(*) FROM usage_logs)=$2 AND (SELECT count(*) FROM usage_billing_quotes)=$2 AND (SELECT count(*) FROM usage_billing_dedup)=$2 AND count(*)=$2 AND count(distinct l.request_id)=$2
 AND bool_and(l.input_tokens+l.cache_read_tokens=32246 AND q.wallet_debit=l.actual_cost AND q.wallet_debit>0 AND q.debited_user_id=$1 AND q.request_fingerprint=d.request_fingerprint)
 AND sum(q.wallet_debit)=10000-(SELECT balance FROM users WHERE id=$1)
 FROM usage_logs l JOIN usage_billing_quotes q USING(request_id,api_key_id) JOIN usage_billing_dedup d USING(request_id,api_key_id)`, f.User, len(charged)).Scan(&ok)
		return err == nil && ok
	}, 30*time.Second, 100*time.Millisecond)
	rows, err := f.DB.QueryContext(t.Context(), "SELECT request_id,account_id FROM usage_logs")
	require.NoError(t, err)
	defer rows.Close()
	actual := map[string]int64{}
	for rows.Next() {
		var id string
		var account int64
		require.NoError(t, rows.Scan(&id, &account))
		actual[id] = account
	}
	require.NoError(t, rows.Err())
	require.Equal(t, charged, actual)
	t.Logf("wallet matched: %d requests, %d debits, all on successful accounts", len(cases), len(actual))
}
