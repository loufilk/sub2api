//go:build integration && distill

package repository_test

import (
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

type groupSwitchPeer struct {
	service.HTTPUpstream
	mu       sync.Mutex
	seq      []int
	attempts []int64
	stream   bool
	model    string
	count    int
}

func (p *groupSwitchPeer) DoWithTLS(req *http.Request, proxy string, id int64, limit int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return p.Do(req, proxy, id, limit)
}
func (p *groupSwitchPeer) Do(req *http.Request, _ string, id int64, _ int) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.count++
	p.attempts = append(p.attempts, id)
	status := 200
	if i := len(p.attempts) - 1; i < len(p.seq) {
		status = p.seq[i]
	}
	ct := "application/json"
	msg := `{"error":{"type":"server_error","message":"Service temporarily unavailable"}}`
	switch status {
	case 429:
		msg = `{"detail":"Rate limit exceeded"}`
	case 1429:
		status = 429
		msg = `{"error":{"type":"rate_limit_error","code":"account_rate_limited","message":"Rate limit exceeded","scope":"account"}}`
	case 2429:
		status = 429
		msg = `{"error":{"type":"rate_limit_error","message":"Organization limit","scope":"organization"}}`
	case 200, 20204:
		n, c, o, content := 32246, 768, 56, "complete answer"
		if status == 20204 {
			n, c, o, content = 20204, 19853, 100, "missing frames sentinel"
		}
		status = 200
		ct = "text/event-stream"
		msg = fmt.Sprintf("data: "+`{"type":"response.completed","response":{"id":"ok_%d","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"%s"}]}],"usage":{"input_tokens":%d,"input_tokens_details":{"cached_tokens":%d},"output_tokens":%d,"total_tokens":%d}}}`+"\n\ndata: [DONE]\n\n", p.count, content, n, c, o, n+o)
	}
	if status == 200 && p.stream {
		msg = "data: " + `{"type":"response.output_text.delta","delta":"complete answer","output_index":0,"content_index":0}` + "\n\n" + msg
	}
	if p.model != "" {
		msg = strings.ReplaceAll(msg, "gpt-6.3-astra", p.model)
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {ct}, "X-Request-Id": {fmt.Sprintf("stub-%d", p.count)}}, Body: io.NopCloser(strings.NewReader(msg)), Request: req}, nil
}

func TestDistillSafeGroupSwitchAndBilling(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	p := &groupSwitchPeer{}
	f := repository.NewDistillHTTPFixture(t, p)
	f.Cfg.Gateway.MaxAccountSwitches = 1
	var group, key [2]int64
	for i := range f.Secrets {
		require.NoError(t, f.DB.QueryRowContext(t.Context(), "SELECT group_id,id FROM api_keys WHERE key=$1", f.Secrets[i]).Scan(&group[i], &key[i]))
	}
	// Nine gateways on three hosts. Priorities favor same-host accounts
	// unless failover prefers a new domain. Only the last host serves Sol.
	hosts := map[int64]int{}
	for i := range 9 {
		var id int64
		host := i / 3
		priority := 1 + host*20
		url := fmt.Sprintf("https://gw%d.invalid:%d", host, 8443+i)
		require.NoError(t, f.DB.QueryRowContext(t.Context(),
			"UPDATE accounts SET credentials=jsonb_set(credentials,'{base_url}',to_jsonb($1::text)), priority=$2 WHERE name=$3 RETURNING id",
			url, priority, fmt.Sprintf("synthetic-1-%d", i)).Scan(&id))
		hosts[id] = host
		models := `["gpt-6.3-astra","gpt-6.1-terra"]`
		if host == 2 {
			models = `["gpt-6.3-astra","gpt-6.1-terra","gpt-6.2-sol"]`
		}
		_, err := f.DB.ExecContext(t.Context(), "UPDATE account_groups SET priority=$1,allowed_models=$2::jsonb WHERE group_id=$3 AND account_id=$4", priority, models, group[1], id)
		require.NoError(t, err)
	}
	require.NoError(t, f.Settings.SetRateLimit429CooldownSettings(t.Context(), &service.RateLimit429CooldownSettings{Enabled: true, CooldownSeconds: 10}))
	_, err := f.DB.ExecContext(t.Context(), `INSERT INTO settings(key,value,updated_at) VALUES ($1,$2,now()),($3,$4,now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()`, service.SettingKeyDistillGroupRetry, fmt.Sprintf(`{"%d":true,"%d":true}`, group[0], group[1]), service.SettingKeyOpenAIChatImageKeyModes, fmt.Sprintf(`{"%d":"failover"}`, key[1]))
	require.NoError(t, err)
	h := handler.NewOpenAIGatewayHandler(f.Gateway, f.Slots, f.Cache, f.Key, f.Writer, nil, nil, nil, f.Cfg)
	router := gin.New()
	handlers := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: h}
	routes.RegisterDistillGatewayRoutes(router, handlers, middleware.NewAPIKeyAuthMiddleware(f.Key, nil, f.Cfg), f.Key, nil, nil, f.Settings, nil, f.Cfg)
	site := httptest.NewServer(router)
	defer site.Close()
	cli := site.Client()
	cli.Timeout = 20 * time.Second
	const frame = `,{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,YWJj","detail":"high"}}`
	img := `{"model":"gpt-6.3-astra","stream":false,"messages":[{"role":"user","content":[{"type":"text","text":"Describe."}` + strings.Repeat(frame, 41) + `]}]}`
	const chat = `{"model":"gpt-6.3-astra","stream":false,"messages":[{"role":"user","content":"text"}]}`
	const responses = `{"model":"gpt-6.3-astra","stream":false,"store":false,"input":"question"}`
	sol := strings.Replace(chat, "gpt-6.3-astra", "gpt-6.2-sol", 1)
	type test struct {
		name        string
		lane        int
		body        string
		seq         []int
		want, calls int
	}
	cases := []test{
		{"native-fast-429", 0, chat, []int{429}, 200, 2},
		{"stream-before-first-byte", 0, strings.Replace(chat, `"stream":false`, `"stream":true`, 1), []int{429, 503}, 200, 3},
		{"native-two-429", 0, chat, []int{429, 429}, 200, 3},
		{"native-three-429", 0, chat, []int{429, 429, 429}, 429, 3},
		{"native-500-503", 0, chat, []int{500, 503}, 200, 3},
		{"native-502-429", 0, img, []int{502, 429}, 200, 3},
		{"native-503-500-429", 0, chat, []int{503, 500, 429}, 429, 3},
		{"gateway-500-502", 1, chat, []int{500, 502}, 200, 3},
		{"gateway-503-account429", 1, img, []int{503, 1429}, 200, 3},
		{"gateway-global-limit", 1, chat, []int{2429}, 429, 1},
		{"mixed-image-and-http", 1, img, []int{20204, 503}, 200, 3},
		{"mixed-http-and-image", 1, img, []int{502, 20204}, 200, 3},
		{"mixed-exhaustion", 1, img, []int{502, 503, 20204}, 503, 3},
		{"native-responses", 0, responses, []int{500, 502}, 200, 3},
		{"gateway-responses", 1, responses, []int{500, 503}, 200, 3},
		{"gateway-524-cross-host", 1, chat, []int{524}, 200, 2},
		{"sol-only-one-eligible-host", 1, sol, []int{524}, 200, 2},
		{"sol-three-different-accounts", 1, sol, []int{502, 503}, 200, 3},
	}
	expected := map[string]int64{}
	for _, tc := range cases {
		p.mu.Lock()
		p.attempts = nil
		p.seq = tc.seq
		p.stream = gjson.Get(tc.body, "stream").Bool()
		p.model = gjson.Get(tc.body, "model").String()
		p.mu.Unlock()
		path := "/v1/chat/completions"
		if tc.body == responses {
			path = "/v1/responses"
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, site.URL+path, strings.NewReader(tc.body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+f.Secrets[tc.lane])
		req.Header.Set("Content-Type", "application/json")
		res, err := cli.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(res.Body)
		_ = res.Body.Close()
		require.NoError(t, err)
		p.mu.Lock()
		ids := slices.Clone(p.attempts)
		p.mu.Unlock()
		t.Logf("case=%s status=%d attempts=%v", tc.name, res.StatusCode, ids)
		require.Equalf(t, tc.want, res.StatusCode, "%s ids=%v %.200s", tc.name, ids, raw)
		require.Len(t, ids, tc.calls, tc.name)
		var tried []int
		for j, aid := range ids {
			require.NotContains(t, ids[:j], aid)
			if tc.lane == 1 {
				require.Contains(t, hosts, aid)
				if tc.body == sol {
					require.Equal(t, 2, hosts[aid], tc.name)
				} else {
					require.NotContains(t, tried, hosts[aid], tc.name)
				}
				tried = append(tried, hosts[aid])
			}
			var member bool
			require.NoError(t, f.DB.QueryRowContext(t.Context(), "SELECT EXISTS(SELECT 1 FROM account_groups WHERE account_id=$1 AND group_id=$2)", aid, group[tc.lane]).Scan(&member))
			require.True(t, member)
		}
		require.NotContains(t, string(raw), "missing frames sentinel")
		if tc.want == 200 {
			require.Contains(t, string(raw), "complete answer")
			rid := res.Header.Get(service.ProviderUsageIDHeader)
			require.NotEmpty(t, rid)
			require.NotContains(t, expected, rid)
			expected[rid] = ids[len(ids)-1]
		} else {
			require.False(t, gjson.GetBytes(raw, "usage").Exists())
			require.NotContains(t, string(raw), "image_safety_review_suspected")
		}
	}
	require.Eventually(t, func() bool {
		var ok bool
		e := f.DB.QueryRowContext(t.Context(), `SELECT (SELECT count(*) FROM usage_logs)=$2 AND (SELECT count(*) FROM usage_billing_quotes)=$2 AND (SELECT count(*) FROM usage_billing_dedup)=$2 AND count(*)=$2 AND count(distinct l.request_id)=$2
 AND bool_and(q.wallet_debit=l.actual_cost AND q.wallet_debit>0 AND l.input_tokens+l.cache_read_tokens=32246 AND q.debited_user_id=$1 AND q.request_fingerprint=d.request_fingerprint)
 AND sum(q.wallet_debit)=10000-(SELECT balance FROM users WHERE id=$1)
 FROM usage_logs l JOIN usage_billing_quotes q USING(request_id,api_key_id) JOIN usage_billing_dedup d USING(request_id,api_key_id)`, f.User, len(expected)).Scan(&ok)
		return e == nil && ok
	}, 20*time.Second, 100*time.Millisecond)
	rows, err := f.DB.QueryContext(t.Context(), "SELECT request_id,account_id FROM usage_logs")
	require.NoError(t, err)
	defer rows.Close()
	actual := map[string]int64{}
	for rows.Next() {
		var id string
		var aid int64
		require.NoError(t, rows.Scan(&id, &aid))
		actual[id] = aid
	}
	require.NoError(t, rows.Err())
	require.Equal(t, expected, actual)
	t.Logf("wallet matched %d requests %d debits", len(cases), len(actual))
}
