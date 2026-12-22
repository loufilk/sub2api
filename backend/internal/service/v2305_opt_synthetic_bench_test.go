package service

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const (
	v2305Opt512KiB  = 512 * 1024
	v2305Opt1300KiB = 1363148
	v2305Opt3MiB    = 3 * 1024 * 1024
	v2305Opt8MiB    = 8 * 1024 * 1024
)

type v2305OptShape string

const (
	v2305Chat      v2305OptShape = "chat"
	v2305Responses v2305OptShape = "responses"
	v2305Timezone  v2305OptShape = "responses-timezone"
)

// Keep the large document in the first user turn so it participates in cache derivation.
func v2305OptSyntheticPayload(target int, shape v2305OptShape) []byte {
	const function = `"name":"lookup_fixture","description":"Look up synthetic inventory records",
 "parameters":{"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50}},
 "required":["query"],"additionalProperties":false}`
	const prefix = `{"model":"gpt-5.4","stream":true,`
	const user = `{"role":"user","content":"Check these inventory records. DOCUMENT"}`
	const last = `{"role":"user","content":"Summarize the matching records."}`
	var fixture string
	switch shape {
	case v2305Chat:
		fixture = prefix + `"stream_options":{"include_usage":true},
 "messages":[{"role":"system","content":"Use the supplied tools."},` + user + `,
 {"role":"assistant","tool_calls":[{"id":"call_fixture","type":"function","function":{"name":"lookup_fixture","arguments":"{\"query\":\"synthetic\"}"}}]},
 {"role":"tool","tool_call_id":"call_fixture","content":"synthetic result"},` + last + `],
 "tools":[{"type":"function","function":{` + function + `}}]}`
	case v2305Responses, v2305Timezone:
		var environment, search string
		if shape == v2305Timezone {
			environment = `{"role":"user","content":"<environment_context><timezone>UTC</timezone></environment_context>"},`
			search = `,{"type":"web_search","user_location":{"type":"approximate","country":"US","timezone":"UTC"}}`
		}
		fixture = prefix + `"instructions":"Use the supplied tools.","input":[` + environment + user + `,
 {"type":"function_call","call_id":"call_fixture","name":"lookup_fixture","arguments":"{\"query\":\"synthetic\"}"},
 {"type":"function_call_output","call_id":"call_fixture","output":"synthetic result"},` + last + `],
 "tools":[{"type":"function",` + function + `}` + search + `]}`
	default:
		panic("unknown synthetic request shape")
	}
	const record = "sku=fixture-0042 quantity=7 warehouse=west status=available. "
	n := target - len(fixture) + len("DOCUMENT")
	return []byte(strings.Replace(fixture, "DOCUMENT", strings.Repeat(record, n/len(record)+1)[:n], 1))
}

func TestV2305OptSyntheticPayloadSizes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target int
	}{
		{"512KiB", v2305Opt512KiB}, {"1300KiB", v2305Opt1300KiB}, {"3MiB", v2305Opt3MiB}, {"8MiB", v2305Opt8MiB},
	} {
		for _, shape := range []v2305OptShape{v2305Chat, v2305Responses, v2305Timezone} {
			t.Run(tc.name+"/"+string(shape), func(t *testing.T) {
				body := v2305OptSyntheticPayload(tc.target, shape)
				require.True(t, gjson.ValidBytes(body))
				require.Len(t, body, tc.target)
				require.Equal(t, shape == v2305Chat, gjson.GetBytes(body, "messages").IsArray())
				require.Equal(t, shape != v2305Chat, gjson.GetBytes(body, "input").IsArray())
				require.Equal(t, shape == v2305Timezone, bytes.Contains(body, []byte("<environment_context>")))
				require.Equal(t, shape == v2305Timezone, gjson.GetBytes(body, "tools.1.user_location.timezone").Exists())
			})
		}
	}
}

func v2305OptEgressContext() context.Context {
	probe := &egressTimezoneProber{probe: func(_ context.Context, proxy string) (*ProxyExitInfo, int64, error) {
		switch proxy {
		case "proxy-a":
			return &ProxyExitInfo{IP: "203.0.113.10", Timezone: "Asia/Tokyo"}, 0, nil
		case "proxy-b":
			return &ProxyExitInfo{IP: "203.0.113.11", Timezone: "America/New_York"}, 0, nil
		default:
			return nil, 0, context.DeadlineExceeded
		}
	}}
	return timezoneAutoService(true, true, probe).withRequestTimezoneEgress(context.Background(), &Account{ID: 101, Platform: PlatformOpenAI})
}

func v2305OptTimezoneRequest(tb testing.TB, ctx context.Context, body []byte) *http.Request {
	tb.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://synthetic.invalid/v1/responses", bytes.NewReader(body))
	require.NoError(tb, err)
	req.Header.Set("Content-Type", "application/json")
	return req
}

func benchmarkV2305OptTimezoneBind(b *testing.B, target int, proxySwitch bool) {
	shape := v2305Responses
	proxies := []string{"proxy-a"}
	if proxySwitch {
		shape = v2305Timezone
		proxies = append(proxies, "proxy-b")
	}
	body := v2305OptSyntheticPayload(target, shape)
	req := v2305OptTimezoneRequest(b, v2305OptEgressContext(), body)
	if proxySwitch {
		req.Header.Set("X-Timezone", "UTC")
	}
	// Prime the synthetic exit cache outside the timed loop. One switch measures both sends.
	for _, proxy := range proxies {
		bound, err := BindOpenAIRequestTimezone(req, proxy)
		require.NoError(b, err)
		data, err := io.ReadAll(bound.Body)
		require.NoError(b, err)
		if proxySwitch {
			want := map[string]string{"proxy-a": "Asia/Tokyo", "proxy-b": "America/New_York"}[proxy]
			require.Equal(b, want, bound.Header.Get("X-Timezone"))
			require.Equal(b, want, gjson.GetBytes(data, "tools.1.user_location.timezone").String())
		} else {
			require.True(b, bytes.Equal(body, data), "no-target body changed")
		}
		require.NoError(b, bound.Body.Close())
	}
	b.SetBytes(int64(len(body) * len(proxies)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, proxy := range proxies {
			bound, err := BindOpenAIRequestTimezone(req, proxy)
			if err != nil {
				b.Fatal(err)
			}
			if bound.ContentLength <= 0 {
				b.Fatal("missing bound payload")
			}
			if err := bound.Body.Close(); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkV2305OptTimezoneBind_NoTargets_512KiB(b *testing.B) {
	benchmarkV2305OptTimezoneBind(b, v2305Opt512KiB, false)
}

func BenchmarkV2305OptTimezoneBind_NoTargets_1300KiB(b *testing.B) {
	benchmarkV2305OptTimezoneBind(b, v2305Opt1300KiB, false)
}

func BenchmarkV2305OptTimezoneBind_NoTargets_3MiB(b *testing.B) {
	benchmarkV2305OptTimezoneBind(b, v2305Opt3MiB, false)
}

func BenchmarkV2305OptTimezoneBind_NoTargets_8MiB(b *testing.B) {
	benchmarkV2305OptTimezoneBind(b, v2305Opt8MiB, false)
}

func BenchmarkV2305OptTimezoneBind_ProxySwitch_1300KiB(b *testing.B) {
	benchmarkV2305OptTimezoneBind(b, v2305Opt1300KiB, true)
}

func v2305OptSSE() *http.Response {
	const events = `data: {"type":"response.created","response":{"id":"resp_synthetic","model":"gpt-5.4"}}

data: {"type":"response.output_text.delta","delta":"fixture-ok"}

data: {"type":"response.completed","response":{"id":"resp_synthetic","status":"completed","usage":{"input_tokens":4,"output_tokens":1}}}

`
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(events))}
}

// Drain requests without copying or retaining multi-MiB payloads across iterations.
type v2305OptStream struct {
	HTTPUpstream
	calls int
}

func (u *v2305OptStream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.calls++
	defer req.Body.Close()
	if _, err := io.Copy(io.Discard, req.Body); err != nil {
		return nil, err
	}
	return v2305OptSSE(), nil
}

func v2305OptChatContext(engine *gin.Engine, rec *httptest.ResponseRecorder, body []byte, keyID int64) *gin.Context {
	c := gin.CreateTestContextOnly(rec, engine)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	// Mirror the default for new keys so larger fixtures reach the mock upstream.
	c.Set("api_key", &APIKey{ID: keyID, AllowLongContext: true})
	return c
}

func benchmarkV2305OptChatForwardAndCacheKey(b *testing.B, target int) {
	body := v2305OptSyntheticPayload(target, v2305Chat)
	var req apicompat.ChatCompletionsRequest
	require.NoError(b, json.Unmarshal(body, &req))
	upstream := &v2305OptStream{}
	svc := &OpenAIGatewayService{cfg: structuredInputRetryTestConfig(), httpUpstream: upstream}
	account := structuredInputRetryTestAccount()
	engine := gin.New()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if deriveCompatPromptCacheKey(&req, "gpt-5.4") == "" {
			b.Fatal("missing cache key")
		}
		rec := httptest.NewRecorder()
		c := v2305OptChatContext(engine, rec, body, 101)
		result, err := svc.ForwardAsChatCompletions(context.Background(), c, account, body, "", "gpt-5.4")
		if err != nil {
			b.Fatal(err)
		}
		if result == nil || upstream.calls != i+1 || !bytes.Contains(rec.Body.Bytes(), []byte("fixture-ok")) {
			b.Fatal("missing upstream stream")
		}
	}
}

func BenchmarkV2305OptChatForwardAndCacheKey_512KiB(b *testing.B) {
	benchmarkV2305OptChatForwardAndCacheKey(b, v2305Opt512KiB)
}

func BenchmarkV2305OptChatForwardAndCacheKey_1300KiB(b *testing.B) {
	benchmarkV2305OptChatForwardAndCacheKey(b, v2305Opt1300KiB)
}

func BenchmarkV2305OptChatForwardAndCacheKey_3MiB(b *testing.B) {
	benchmarkV2305OptChatForwardAndCacheKey(b, v2305Opt3MiB)
}

func BenchmarkV2305OptChatForwardAndCacheKey_8MiB(b *testing.B) {
	benchmarkV2305OptChatForwardAndCacheKey(b, v2305Opt8MiB)
}
