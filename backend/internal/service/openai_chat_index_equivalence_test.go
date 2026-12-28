//go:build unit

package service

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Compare the indexed paths with the independent full readers for the same
// request. No index is reused after a rewrite.
func checkIndexedChat(t *testing.T, raw string) {
	t.Helper()
	b := []byte(raw)
	e, ok := ParseOpenAIRequestEnvelope(b)
	if !ok || !e.IndexedChat() {
		return
	}
	ctx := WithOpenAIRequestEnvelope(context.Background(), e)
	want := !gjson.GetBytes(b, "stream").Bool() && gjson.ValidBytes(b) && !openAIGroupAntiDistillationRequestHasOpaqueHistory(b) && !openAIGroupAntiDistillationRequestHasMedia(b)
	require.Equal(t, want, eligibleChatProtectionBody(ctx, b))
	svc := &OpenAIGatewayService{}
	actual, _ := svc.WithOpenAIMediaRequest(ctx, b).Value(mediaRouteKey{}).(*mediaRoute)
	var required openAIMediaCapability
	if actual != nil {
		required = actual.required
	}
	require.Equal(t, openAIMediaRequirements(b), required)
	if e.PromptCacheKey == "" {
		c := &gin.Context{Request: httptest.NewRequestWithContext(ctx, "POST", "/v1/chat/completions", nil)}
		x, y := deriveOpenAIBodySessionHashes(b, false)
		p, q := svc.chatSessionHashes(c, b, e, false)
		require.Equal(t, x, p)
		require.Equal(t, y, q)
	}
	for _, model := range []string{"gpt-6.3-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-5.4"} {
		require.Equal(t, validateGPT61CompatRequest(b, model), validateChatEffort(ctx, b, model))
	}
	require.Nil(t, OpenAIRequestEnvelopeFor(ctx, []byte(strings.Clone(raw))))
}
func TestIndexedChatEquivalent(t *testing.T) {
	for _, content := range []string{
		`""`, `"plain"`, `"quoted \" value"`, `"中文\n下一行"`, `"\u003ctext\u003e"`,
		`[{"text":"x", "type":"text"}]`, `[{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,abcd"}}]`,
		`[{"type":"input_audio","input_audio":{"format":"wav","data":"AAAA"}}]`,
		`[{"type":"input_video_reference","file_id":"test"}]`,
		`[{"type":"text","unused":{"image_url":"x"},"text":"hello"}]`,
		`[{"type":"text","output":[{"type":"output_audio"}],"text":"hello"}]`,
		`[{"url":"x","type":"image_url"}]`, `[{"image_url":false}]`,
		`[{"type":"text","text":"x","extra":[{"type":"input_audio"}]}]`,
	} {
		for _, extra := range []string{"", `,"stream":true`, `,"audio":{}`, `,"response_modalities":["audio"]`, `,"conversation_id":"a"`, `,"thread_id":1`, `,"reasoning_effort":" minimal "`, `,"thinking":{"type":"disabled"}`, `,"tools":[{"type":"video_read","execution":"server"}]`, `,"instructions":"hello"`, `,"functions":[]`} {
			raw := `{"model":"gpt-6.3-astra","messages":[{"content":"first","role":"developer"},{"role":"user","content":` + content + `},{"role":"system","content":"late"}]` + extra + `}`
			env, ok := ParseOpenAIRequestEnvelope([]byte(raw))
			require.True(t, ok)
			require.True(t, env.IndexedChat())
			checkIndexedChat(t, raw)
		}
	}
}
func FuzzIndexedChat(f *testing.F) {
	for _, raw := range []string{`{"model":"x","messages":[{"role":"user","content":"ok"}]}`, `{"messages":[{"content":[{"type":"image_url","image_url":{"url":"x"}}],"role":"user"}],"model":"gpt-6.3-astra"}`, `{"model":"x","messages":[],"tools":[]}`} {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) < 32768 {
			checkIndexedChat(t, raw)
		}
	})
}

func TestIndexedChatSessionMigration(t *testing.T) {
	body := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://img.invalid/a"}}]}]}`)
	e, ok := ParseOpenAIRequestEnvelope(body)
	require.True(t, ok && e.IndexedChat())
	current, legacy := deriveOpenAIBodySessionHashes(body, false)
	require.NotEmpty(t, legacy)
	for _, read := range []bool{false, true} {
		for _, write := range []bool{false, true} {
			cfg := &config.Config{}
			cfg.Gateway.OpenAIWS.SessionHashReadOldFallback = read
			cfg.Gateway.OpenAIWS.SessionHashDualWriteOld = write
			svc := &OpenAIGatewayService{cfg: cfg}
			c := &gin.Context{Request: httptest.NewRequest("POST", "/v1/chat/completions", nil)}
			SetOpenAIRequestEnvelope(c, e)
			require.Equal(t, current, svc.GenerateSessionHash(c, body))
			old := openAILegacySessionHashFromContext(c.Request.Context())
			if read || write {
				require.Equal(t, legacy, old)
			} else {
				require.Empty(t, old)
			}
		}
	}
}
