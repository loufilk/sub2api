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
	err                   error
	reads                 atomic.Int64
}

func (f *imageCheckSettings) GetMultiple(_ context.Context, keys []string) (map[string]string, error) {
	f.reads.Add(1)
	return map[string]string{SettingKeyOpenAIChatImageIntegrityEnabled: fmt.Sprint(f.integrity), SettingKeyOpenAIPrompt9900FailoverEnabled: fmt.Sprint(f.shortReply)}, f.err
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
	svc.BindChatImageChecks(c, env, body)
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
			rejected := checkChatPrompt9900(c, a, usage, "req")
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
	require.Nil(t, checkChatPrompt9900(c, a, usage, ""))
	c, _ = bindImageCheck(t, svc, imageGuardRequest(41, ""))
	_, _ = c.Writer.WriteString("started")
	require.Nil(t, checkChatPrompt9900(c, a, usage, ""))
	c, _ = bindImageCheck(t, svc, imageGuardRequest(41, ""))
	ctx, cancel := context.WithCancel(c.Request.Context())
	cancel()
	c.Request = c.Request.WithContext(ctx)
	for _, err := range []*UpstreamFailoverError{checkChatPrompt9900(c, a, usage, ""), verifyChatImages(c, a, []byte(`{"input":[]}`), true)} {
		require.NotNil(t, err)
		require.False(t, err.ShouldRetryNextAccount())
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
