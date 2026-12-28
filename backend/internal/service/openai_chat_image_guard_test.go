//go:build unit

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type imageCheckSettings struct {
	SettingRepository
	integrity, shortReply bool
	modes                 string
	err                   error
	reads                 atomic.Int64
}

func (f *imageCheckSettings) GetMultiple(_ context.Context, keys []string) (map[string]string, error) {
	f.reads.Add(1)
	return map[string]string{SettingKeyOpenAIChatImageIntegrityEnabled: fmt.Sprint(f.integrity), SettingKeyOpenAIPrompt9900FailoverEnabled: fmt.Sprint(f.shortReply), SettingKeyOpenAIChatImageKeyModes: f.modes}, f.err
}
func imageGuardGateway(r *imageCheckSettings) *OpenAIGatewayService {
	return &OpenAIGatewayService{settingService: NewSettingService(r, nil), cfg: structuredInputRetryTestConfig()}
}
func imageGuardRequest(frames int, extra string) []byte {
	const item = `,{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,YWJj","detail":"high"}}`
	return []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":[{"type":"text","text":"image_url"}` + strings.Repeat(item, frames) + `]}]` + extra + `}`)
}
func bindImageCheck(t testing.TB, svc *OpenAIGatewayService, body []byte) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	env, ok := ParseOpenAIRequestEnvelope(body)
	require.True(t, ok)
	out := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(out)
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(body))
	SetOpenAIRequestEnvelope(c, env)
	svc.BindChatImageChecks(c, env, body, 71)
	return c, out
}

func TestChatImageTransfer(t *testing.T) {
	const src = `{"model":"arbitrary-vision-model","messages":[{"role":"user","content":[{"type":"text","text":"caption"},{"type":"image_url","image_url":{"url":"https://img.invalid?a=1&b=2","detail":"low"}}]},{"role":"assistant","content":"ok"},{"content":[{"image_url":{"detail":"high","url":"data:image/jpeg;base64,YWJj"},"type":"image_url"}],"role":"user"}],"stream":true}`
	const first = `{"type":"input_image","image_url":"https:\/\/img.invalid?a=1\u0026b=2","detail":"low"}`
	const second = `{"type":"input_image","image_url":"data:image/jpeg;base64,YWJj","detail":"high"}`
	const correct = first + "," + second
	svc := imageGuardGateway(&imageCheckSettings{integrity: true})
	a := &Account{ID: 1, Platform: PlatformOpenAI}
	for _, tc := range []struct {
		name, parts string
		reject      bool
	}{
		{"intact", correct, false},
		{"all images gone", `{"type":"input_text","text":"image_url"}`, true},
		{"one lost", first, true},
		{"reordered", second + "," + first, true},
		{"duplicated", first + "," + first, true},
		{"empty picture", strings.ReplaceAll(correct, "YWJj", ""), true},
		{"changed bytes", strings.ReplaceAll(correct, "YWJj", "YXNk"), true},
		{"detail dropped", strings.ReplaceAll(correct, `,"detail":"high"`, ""), true},
		{"detail downgraded", strings.ReplaceAll(correct, `"high"`, `"low"`), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, out := bindImageCheck(t, svc, []byte(src))
			body := []byte(`{"input":[{"type":"message","role":"user","content":[` + tc.parts + `]}]}`)
			rejection := verifyChatImages(c, a, body, true)
			require.Equal(t, tc.reject, rejection != nil)
			if tc.reject {
				require.Equal(t, OpenAIImageTransferReason, rejection.Reason)
				require.True(t, rejection.ShouldRetryNextAccount())
				require.False(t, rejection.RetryableOnSameAccount)
				require.False(t, rejection.ShouldReportAccountScheduleFailure())
				require.Empty(t, rejection.ResponseBody)
			}
			require.False(t, c.Writer.Written())
			require.Zero(t, out.Body.Len())
		})
	}
	original := []byte(src)
	c, _ := bindImageCheck(t, svc, original)
	require.Nil(t, verifyChatImages(c, a, original, false))
	require.Nil(t, verifyChatImages(c, a, bytes.Clone(original), false))
	require.NotNil(t, verifyChatImages(c, a, bytes.ReplaceAll(original, []byte("YWJj"), []byte("YWJm")), false))
	// The same guard can still succeed on a later, intact conversion.
	require.Nil(t, verifyChatImages(c, a, bytes.Clone(original), false))
}

func TestChatImageTransferNoTextFalsePositive(t *testing.T) {
	s := &imageCheckSettings{integrity: true, shortReply: true}
	svc := imageGuardGateway(s)
	for _, src := range []string{
		`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":"image_url"}]}`,
		string(imageGuardRequest(0, "")),
		`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":[{"type":"text","text":"image_url"}]}],"tools":[{"type":"function","parameters":{"image_url":"data"}}]}`,
	} {
		c, _ := bindImageCheck(t, svc, []byte(src))
		require.Nil(t, chatCheck(c))
	}
	require.Zero(t, s.reads.Load())
}

func TestChatImageSettingsSingleflight(t *testing.T) {
	f := &imageCheckSettings{integrity: true}
	svc := imageGuardGateway(f)
	var wg sync.WaitGroup
	var enabled atomic.Int64
	for range 100 {
		wg.Go(func() {
			if svc.settingService.imagePolicy(t.Context()).verify {
				enabled.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 100, enabled.Load())
	require.EqualValues(t, 1, f.reads.Load())
	f.integrity = false
	svc.settingService.chatImagePolicy.invalidate()
	require.False(t, svc.settingService.imagePolicy(t.Context()).verify)
	require.EqualValues(t, 2, f.reads.Load())
}

func TestPrompt9900Boundaries(t *testing.T) {
	a := &Account{ID: 9, Platform: PlatformOpenAI}
	for _, tc := range []struct {
		label                      string
		frames, prompt, cache, out int
		extra                      string
		on                         bool
		readErr                    error
		reject                     bool
	}{
		{"one image", 1, 9900, 9728, 49, "", true, nil, true},
		{"many images", 41, 9900, 9728, 49, "", true, nil, true},
		{"only length", 41, 9900, 0, 900, "", true, nil, false},
		{"normal", 41, 32246, 9728, 49, "", true, nil, false},
		{"different cached tokens", 41, 9900, 9500, 49, "", true, nil, false},
		{"long answer", 41, 9900, 9728, 51, "", true, nil, false},
		{"disabled", 41, 9900, 9728, 49, "", false, nil, false},
		{"missing settings", 41, 9900, 9728, 49, "", true, errors.New("read"), false},
		{"no images", 0, 9900, 9728, 49, "", true, nil, false},
		{"stream", 41, 9900, 9728, 49, `,"stream":true`, true, nil, false},
		{"conflicting model", 41, 9900, 9728, 49, `,"model":"gpt-6.1-terra"`, true, nil, false},
		{"tools", 41, 9900, 9728, 49, `,"tools":[{"type":"function"}]`, true, nil, false},
		{"functions", 41, 9900, 9728, 49, `,"functions":[{"name":"job"}]`, true, nil, false},
		{"bound", 41, 9900, 9728, 49, `,"previous_response_id":"resp_1"`, true, nil, false},
	} {
		t.Run(tc.label, func(t *testing.T) {
			f := &imageCheckSettings{shortReply: tc.on, err: tc.readErr}
			svc := imageGuardGateway(f)
			c, w := bindImageCheck(t, svc, imageGuardRequest(tc.frames, tc.extra))
			usage := &OpenAIUsage{InputTokens: tc.prompt, CacheReadInputTokens: tc.cache, OutputTokens: tc.out}
			rejected := checkChatImageResponse(c, a, usage, "req")
			require.Equal(t, tc.reject, rejected != nil)
			if rejected != nil {
				require.Equal(t, OpenAIPrompt9900Reason, rejected.Reason)
				require.True(t, rejected.ShouldRetryNextAccount())
				require.False(t, rejected.SameAccountRetryOnly())
			}
			require.Zero(t, w.Body.Len())
			require.False(t, c.Writer.Written())
		})
	}
}

func TestPrompt9900SkipAfterCommitAndCancellation(t *testing.T) {
	svc := imageGuardGateway(&imageCheckSettings{integrity: true, shortReply: true})
	a := &Account{ID: 1, Platform: PlatformOpenAI}
	usage := &OpenAIUsage{InputTokens: 9900, CacheReadInputTokens: 9728, OutputTokens: 49}
	c, _ := bindImageCheck(t, svc, imageGuardRequest(41, ""))
	MarkResponseCommitted(c)
	require.Nil(t, checkChatImageResponse(c, a, usage, ""))
	c, _ = bindImageCheck(t, svc, imageGuardRequest(41, ""))
	_, _ = c.Writer.WriteString("started")
	require.Nil(t, checkChatImageResponse(c, a, usage, ""))
	c, _ = bindImageCheck(t, svc, imageGuardRequest(41, ""))
	ctx, cancel := context.WithCancel(c.Request.Context())
	cancel()
	c.Request = c.Request.WithContext(ctx)
	for _, err := range []*UpstreamFailoverError{checkChatImageResponse(c, a, usage, ""), verifyChatImages(c, a, []byte(`{"input":[]}`), true)} {
		require.NotNil(t, err)
		require.False(t, err.ShouldRetryNextAccount())
	}
}

func TestChatImageDirectKeyBoundaries(t *testing.T) {
	const strict = `{"71":"strict"}`
	a := &Account{ID: 3, Platform: PlatformOpenAI}
	for _, tc := range []struct {
		name                  string
		cfg                   string
		n, prompt, cache, out int
		extra                 string
		block                 bool
	}{
		{"dominant", strict, 41, 20204, 19853, 100, "", true},
		{"second cache", strict, 41, 20204, 11755, 100, "", true},
		{"cold", strict, 41, 20204, 0, 100, "", true},
		{"alt cache", strict, 41, 20204, 12016, 100, "", true},
		{"alt out", strict, 41, 20204, 19853, 92, "", true},
		{"old", strict, 41, 9900, 5760, 49, "", true},
		{"old dominant", strict, 41, 9900, 9728, 49, "", true},
		{"historical one", strict, 41, 12375, 12160, 61, "", true},
		{"historical two", strict, 41, 20216, 19853, 100, "", true},
		{"smaller batch", strict, 32, 20204, 19853, 98, "", true},
		{"few", strict, 2, 20204, 19853, 100, "", false},
		{"text", strict, 0, 20204, 19853, 100, "", false},
		{"different key", `{"72":"strict"}`, 41, 20204, 19853, 100, "", false},
		{"bad modes", `{"71":"strict","72":2}`, 41, 20204, 19853, 100, "", false},
		{"typo", `{"71":"STRIC"}`, 41, 20204, 19853, 100, "", false},
		{"verify only", `{"71":"verify"}`, 41, 20204, 19853, 100, "", false},
		{"off", "", 41, 20204, 19853, 100, "", false},
		{"other signature", strict, 41, 9900, 9897, 3771, "", false},
		{"proper response", strict, 41, 20204, 19853, 501, "", false},
		{"unexpected cache", strict, 41, 20204, 19901, 100, "", false},
		{"proper input", strict, 41, 32246, 19853, 100, "", false},
		{"stream", strict, 41, 20204, 19853, 100, `,"stream":true`, false},
		{"tools", strict, 41, 20204, 19853, 100, `,"tools":[{"type":"function"}]`, false},
		{"functions", strict, 41, 20204, 19853, 100, `,"functions":[{"name":"go"}]`, false},
		{"continuation", strict, 41, 20204, 19853, 100, `,"previous_response_id":"abc"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := imageGuardGateway(&imageCheckSettings{integrity: true, modes: tc.cfg})
			c, w := bindImageCheck(t, svc, imageGuardRequest(tc.n, tc.extra))
			u := &OpenAIUsage{InputTokens: tc.prompt, CacheReadInputTokens: tc.cache, OutputTokens: tc.out}
			r := checkChatImageResponse(c, a, u, "fixture")
			require.Equal(t, tc.block, r != nil)
			if r != nil {
				require.Equal(t, OpenAIImageUnverifiedReason, r.Reason)
				require.False(t, r.ShouldRetryNextAccount())
				require.Empty(t, r.ResponseBody)
				require.False(t, r.ShouldReportAccountScheduleFailure())
			}
			require.False(t, c.Writer.Written())
			require.Empty(t, w.Body.String())
		})
	}
}
func TestChatImageFailoverKeyScope(t *testing.T) {
	const on = `{"71":"failover"}`
	a := &Account{ID: 6, Platform: PlatformOpenAI}
	for _, tc := range []struct {
		name               string
		modes              string
		frames             int
		extra              string
		prompt, cache, out int
		match              bool
	}{
		{"9900", on, 41, "", 9900, 9728, 49, true},
		{"12375", on, 41, "", 12375, 7200, 61, true},
		{"20204", on, 41, "", 20204, 19853, 100, true},
		{"20216", on, 41, "", 20216, 11755, 100, true},
		{"different cache", on, 41, "", 9900, 9897, 49, false},
		{"normal output", on, 41, "", 20204, 19853, 380, false},
		{"normal usage", on, 41, "", 32246, 19853, 100, false},
		{"normal long input", on, 41, "", 84000, 19853, 100, false},
		{"not enough images", on, 31, "", 9900, 9728, 49, false},
		{"no images", on, 0, "", 9900, 9728, 49, false},
		{"tools", on, 41, `,"tools":[{"type":"function"}]`, 20204, 19853, 100, false},
		{"stream", on, 41, `,"stream":true`, 20204, 19853, 100, false},
		{"has previous id", on, 41, `,"previous_response_id":"abc"`, 20204, 19853, 100, false},
		{"other key", `{"72":"failover"}`, 41, "", 9900, 9728, 49, false},
		{"verify only", `{"71":"verify"}`, 41, "", 20204, 19853, 100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := imageGuardGateway(&imageCheckSettings{integrity: true, modes: tc.modes})
			c, w := bindImageCheck(t, svc, imageGuardRequest(tc.frames, tc.extra))
			r := checkChatImageResponse(c, a, &OpenAIUsage{InputTokens: tc.prompt, CacheReadInputTokens: tc.cache, OutputTokens: tc.out}, "fixture")
			require.Equal(t, tc.match, r != nil)
			if r != nil {
				require.True(t, ChatImageFailoverEnabled(c))
				require.True(t, r.ShouldRetryNextAccount())
				require.False(t, r.RetryableOnSameAccount)
				require.False(t, r.ShouldReportAccountScheduleFailure())
				require.False(t, r.IsGateway429(c.Request.Context()))
				require.False(t, c.Writer.Written())
				require.Empty(t, w.Body.Bytes())
			}
		})
	}
	svc := imageGuardGateway(&imageCheckSettings{modes: on})
	c, _ := bindImageCheck(t, svc, imageGuardRequest(41, ""))
	r := verifyChatImages(c, a, []byte(`{"input":[]}`), true)
	require.NotNil(t, r)
	require.True(t, r.ShouldRetryNextAccount())
	ctx, cancel := context.WithCancel(c.Request.Context())
	cancel()
	c.Request = c.Request.WithContext(ctx)
	require.False(t, verifyChatImages(c, a, []byte(`{"input":[]}`), true).ShouldRetryNextAccount())
}

func TestChatImageFailoverRawBeforeCommit(t *testing.T) {
	const m = "gpt-6.3-astra"
	svc := imageGuardGateway(&imageCheckSettings{modes: `{"71":"failover"}`})
	for _, tc := range []struct {
		choice  string
		refused bool
	}{
		{`{"message":{"role":"assistant","content":"anomalous text"}}`, false},
		{`{"message":{"role":"assistant","refusal":"declined"}}`, true},
		{`{"message":{"role":"assistant","content":null},"finish_reason":"content_filter"}`, true},
	} {
		c, w := bindImageCheck(t, svc, imageGuardRequest(41, ""))
		src := `{"model":"gpt-6.3-astra","choices":[` + tc.choice + `],"usage":{"prompt_tokens":12375,"completion_tokens":61,"prompt_tokens_details":{"cached_tokens":12160}}}`
		resp := &http.Response{Body: io.NopCloser(strings.NewReader(src)), StatusCode: 200, Header: http.Header{}}
		res, err := svc.bufferRawChatCompletions(c, resp, structuredInputRetryTestAccount(), m, m, m, nil, nil, time.Now())
		require.Nil(t, res)
		var fo *UpstreamFailoverError
		if tc.refused {
			require.Error(t, err)
			require.False(t, errors.As(err, &fo))
			require.Equal(t, http.StatusBadRequest, w.Code)
		} else {
			require.ErrorAs(t, err, &fo)
			require.True(t, fo.ShouldRetryNextAccount())
			require.False(t, c.Writer.Written())
			require.Empty(t, w.Body.String())
		}
	}
}

func TestChatImageDirectTransferAndRawResponse(t *testing.T) {
	for _, mode := range []string{"strict", "verify"} {
		svc := imageGuardGateway(&imageCheckSettings{modes: fmt.Sprintf(`{"71":"%s"}`, mode)})
		body := imageGuardRequest(41, "")
		c, w := bindImageCheck(t, svc, body)
		account := structuredInputRetryTestAccount()
		r := verifyChatImages(c, account, []byte(`{"input":[]}`), true)
		require.NotNil(t, r)
		require.Equal(t, OpenAIImageTransferReason, r.Reason)
		require.Equal(t, http.StatusTooManyRequests, r.ClientStatusCode)
		require.Equal(t, http.StatusBadGateway, r.StatusCode)
		require.False(t, r.ShouldRetryNextAccount())
		require.False(t, c.Writer.Written())
		c, w = bindImageCheck(t, svc, body)
		const m = "gpt-6.3-astra"
		const raw = `{"model":"gpt-6.3-astra","choices":[{"message":{"role":"assistant","content":"sentinel"}}],"usage":{"prompt_tokens":20204,"completion_tokens":100,"prompt_tokens_details":{"cached_tokens":19853}}}`
		resp := &http.Response{Body: io.NopCloser(strings.NewReader(raw)), StatusCode: 200, Header: http.Header{}}
		res, err := svc.bufferRawChatCompletions(c, resp, account, m, m, m, nil, nil, time.Now())
		if mode == "strict" {
			var rejected *UpstreamFailoverError
			require.ErrorAs(t, err, &rejected)
			require.Equal(t, OpenAIImageUnverifiedReason, rejected.Reason)
			require.Nil(t, res)
			require.False(t, c.Writer.Written())
			require.Empty(t, w.Body.String())
		} else {
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Contains(t, w.Body.String(), "sentinel")
		}
	}
}

func TestPrompt9900RawChatBeforeWrite(t *testing.T) {
	s := imageGuardGateway(&imageCheckSettings{integrity: true, shortReply: true})
	for _, tokens := range []int{9900, 32246} {
		c, out := bindImageCheck(t, s, imageGuardRequest(41, ""))
		body := fmt.Sprintf(`{"model":"gpt-6.3-astra","choices":[{"message":{"role":"assistant","content":"TEST_BODY"}}],"usage":{"prompt_tokens":%d,"completion_tokens":49,"prompt_tokens_details":{"cached_tokens":9728}}}`, tokens)
		resp := &http.Response{Body: io.NopCloser(strings.NewReader(body)), StatusCode: http.StatusOK, Header: http.Header{"X-Request-Id": []string{"test"}}}
		const m = "gpt-6.3-astra"
		result, err := s.bufferRawChatCompletions(c, resp, structuredInputRetryTestAccount(), m, m, m, nil, nil, time.Now())
		if tokens == 9900 {
			var fo *UpstreamFailoverError
			require.ErrorAs(t, err, &fo)
			require.Nil(t, result)
			require.False(t, c.Writer.Written())
			require.Empty(t, out.Body.String())
		} else {
			require.NoError(t, err)
			require.NotNil(t, result)
			require.EqualValues(t, int64(tokens), gjson.Get(out.Body.String(), "usage.prompt_tokens").Int())
		}
	}
}
