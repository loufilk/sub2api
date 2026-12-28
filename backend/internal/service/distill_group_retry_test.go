//go:build unit && distill

package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestDistillSafeInput(t *testing.T) {
	for _, tc := range []struct {
		body string
		safe bool
	}{
		{`{"messages":[{"role":"system","content":"rules"},{"role":"user","content":"go"}]}`, true},
		{`{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,AAAA"}}]}]}`, true},
		{`{"input":"ok","store":false}`, true},
		{`{"input":"ok"}`, false},
		{`{"input":"x","input":"y","store":false}`, false},
		{`{"input":"yes","store":false,"previous_response_id":"abc"}`, false},
		{`{"input":"yes","store":false,"tools":[{"type":"function"}]}`, false},
		{`{"input":[{"type":"function_call_output","output":"ok"}],"store":false}`, false},
		{`{"messages":[{"role":"assistant","content":"state"},{"role":"user","content":"go"}]}`, false},
		{`{"messages":[{"role":"user","content":"a","tool_calls":[]}],"store":false}`, false},
		{`{"messages":[{"role":"user","content":"a"}],"conversation":"ABC"}`, false},
		{`{"messages":[{"role":"user","content":[{"type":"input_image","file_id":"f"}]}]}`, false},
		{`{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.invalid"}}]}]}`, false},
	} {
		require.Equal(t, tc.safe, distillStatelessInput([]byte(tc.body)), tc.body)
	}
}

func TestDistillSafeHTTPRejection(t *testing.T) {
	a := &Account{ID: 2, Type: AccountTypeOAuth, Platform: PlatformOpenAI}
	for _, tc := range []struct {
		status    int
		msg, hint string
		safe      bool
	}{
		{429, `{"detail":"Rate limit exceeded"}`, "", true},
		{429, `{"detail":"Rate limit exceeded"}`, "15", false},
		{429, `{"error":{"message":"Rate limit exceeded","scope":"account"}}`, "10", true},
		{429, `{"error":{"message":"Rate limit exceeded","scope":"provider"}}`, "", false},
		{429, `{"error":{"message":"Rate limit exceeded","code":"insufficient_quota"}}`, "", false},
		{429, `{"error":{"message":"organization quota exceeded","scope":"account"}}`, "", false},
		{429, `{"message":"Image verification failed."}`, "", false},
		{500, `{"error":{"type":"server_error","message":"request was not processed"}}`, "", true},
		{500, `{"error":{"type":"server_error","message":"unknown execution state"}}`, "", false},
		{500, `{"error":{"type":"server_error","message":"Service unavailable","executed":true}}`, "", false},
		{503, `{"error":{"message":"request body buffering capacity is exhausted; retry later"}}`, "", true},
		{502, `{"error":{"message":"Service unavailable","task_id":"unsafe"}}`, "", false},
		{502, `{"error":{"message":"Bad gateway"}}`, "", true},
		{503, `{"error":{"message":"Service temporarily unavailable"}}`, "", true},
		{503, `{"error":{"message":"Service temporarily unavailable"}}`, "30", false},
		{502, `{"error":{"message":"bad gateway timeout"}}`, "", false},
		{502, `{"error":{"message":"bad gateway"},"usage":{"input_tokens":123}}`, "", false},
		{502, `{"error":{"message":"bad gateway"},"id":"req"}`, "", false},
		{500, `{"error":{"type":"server_error","message":"content policy violation"}}`, "", false},
		{500, `{"error":{"message":"request in progress","type":"server_error"}}`, "", false},
		{500, `{"error":"bad gateway","error":"other"}`, "", false},
		{502, `data: {"type":"error"}`, "", false},
	} {
		e := &UpstreamFailoverError{StatusCode: tc.status, ResponseBody: []byte(tc.msg), ResponseHeaders: http.Header{"Retry-After": {tc.hint}}}
		require.Equalf(t, tc.safe, fastStatelessRejection(a, e), "status=%d err=%s retry=%s", tc.status, tc.msg, tc.hint)
	}
}

func TestDistillSafeGroupDecision(t *testing.T) {
	repo := newMockSettingRepo()
	repo.data[SettingKeyDistillGroupRetry] = `{"2":true}`
	repo.data[SettingKeyRateLimit429CooldownSettings] = `{"enabled":true,"cooldown_seconds":10}`
	svc := &OpenAIGatewayService{settingService: NewSettingService(repo, nil)}
	a := &Account{ID: 10, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	group := int64(2)
	body := []byte(`{"messages":[{"role":"user","content":"hello"}]}`)
	now := time.Now()
	run := func(g *DistillGroupRetry, f *UpstreamFailoverError, used int, start, attempt time.Time, sent, committed bool, res *OpenAIForwardResult) DistillRetryDecision {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequestWithContext(WithGateway429Budget(t.Context(), svc.settingService), "POST", "/v1/chat/completions", nil)
		if committed {
			MarkResponseCommitted(c)
		}
		if sent {
			c.Writer.WriteHeaderNow()
		}
		return g.Decide(svc, c, &group, a, body, f, res, sent, start, attempt, used)
	}
	failure := func(code int) *UpstreamFailoverError {
		msg := `{"error":{"message":"Service temporarily unavailable"}}`
		if code == 429 {
			msg = `{"detail":"Rate limit exceeded"}`
		}
		f := svc.newOpenAIHTTPAccountFailoverError(a, code, nil, []byte(msg), "", false, false)
		f.distillHTTPRejection = true
		return f
	}
	g := new(DistillGroupRetry)
	require.Equal(t, DistillRetrySwitch, run(g, failure(500), 0, now, now, false, false, nil))
	require.Equal(t, DistillRetrySwitch, run(g, failure(429), 1, now, now, false, false, nil))
	require.Equal(t, DistillRetryStop, run(g, failure(503), 2, now, now, false, false, nil))
	require.Equal(t, DistillRetryStop, run(g, failure(502), 1, now, now, true, false, nil))
	require.Equal(t, DistillRetryStop, run(g, failure(502), 1, now, now, false, true, nil))
	require.Equal(t, DistillRetryStop, run(g, failure(502), 1, now, now, false, false, &OpenAIForwardResult{}))
	require.Equal(t, DistillRetryStop, run(new(DistillGroupRetry), failure(502), 0, now.Add(-6*time.Second), now, false, false, nil))
	require.Equal(t, DistillRetryStop, run(new(DistillGroupRetry), failure(500), 0, now, now.Add(-3*time.Second), false, false, nil))
	for _, f := range []*UpstreamFailoverError{
		{StatusCode: 502, HeaderTimeoutSubmitted: true, distillHTTPRejection: true},
		{StatusCode: 502, StreamFailedFrame: &OpenAIStreamFailedFrame{}, distillHTTPRejection: true},
		{StatusCode: 429, BoundUpstreamPassthrough: true, distillHTTPRejection: true},
		{StatusCode: 429, NextAccountAction: NextAccountStop, distillHTTPRejection: true},
		{StatusCode: 503, Scope: GatewayFailureScopeProvider, distillHTTPRejection: true},
		{StatusCode: 502, ConnectionResetBeforeOutput: true, distillHTTPRejection: true},
		{StatusCode: 502, ResponseBody: []byte(`{"error":{"type":"server_error"}}`)},
	} {
		require.NotEqual(t, DistillRetrySwitch, run(new(DistillGroupRetry), f, 0, now, now, false, false, nil))
	}
	group = 3
	require.Equal(t, DistillRetryDefault, run(new(DistillGroupRetry), failure(502), 0, now, now, false, false, nil))
	require.Equal(t, DistillRetryStop, run(g, failure(503), 1, now, now, false, false, nil))
	require.False(t, svc.settingService.distillGroupRetryEnabled(context.Background(), 0))
}
