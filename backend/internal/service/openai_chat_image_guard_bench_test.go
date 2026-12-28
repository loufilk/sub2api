//go:build unit && distill

package service

import (
	"bytes"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// Same payload and route in all arms, with no external network or real keys.
// Includes validation, conversion, upstream request construction, body
// consumption and response aggregation. Run after warming the settings cache.
func BenchmarkChatImageRelay(b *testing.B) {
	gin.SetMode(gin.TestMode)
	body := bytes.ReplaceAll(imageGuardRequest(41, ""), []byte("YWJj"), bytes.Repeat([]byte("YWJj"), 16800))
	for _, tc := range []struct {
		name           string
		enabled, short bool
	}{
		{"disabled", false, false}, {"verify", true, false}, {"both", true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			settings := &imageCheckSettings{integrity: tc.enabled, shortReply: tc.short}
			checks := imageGuardGateway(settings)
			checks.settingService.imagePolicy(b.Context())
			fixture, ctx := gatewayProtocolFixture(PlatformOpenAI)
			fixture.account.Credentials["base_url"] = "https://gateway.example"
			fixture.account.Credentials["upstream_kind"] = "sub2api"
			repo := &distillGatewayBenchRepository{gatewayProtocolAdmissionRepo: fixture}
			const model = "gpt-6.3-astra"
			ctx = WithGatewayOpenAISelection(ctx, model, model)
			svc := &OpenAIGatewayService{cfg: structuredInputRetryTestConfig(), accountRepo: repo, httpUpstream: distillBenchUpstream{}}
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				env, ok := ParseOpenAIRequestEnvelope(body)
				if !ok {
					b.Fatal("invalid envelope")
				}
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(body)).WithContext(ctx)
				c.Set("api_key", &APIKey{GroupID: &fixture.group.ID, AllowLongContext: true})
				SetOpenAIRequestEnvelope(c, env)
				checks.BindChatImageChecks(c, env, body, 1)
				if (chatCheck(c) != nil) != tc.enabled {
					b.Fatal("image guard not exercised")
				}
				result, err := svc.ForwardAsChatCompletions(c.Request.Context(), c, fixture.account, body, "synthetic", "")
				if err != nil || result == nil || rec.Code != 200 || !strings.Contains(rec.Body.String(), "summary") {
					b.Fatalf("forward failed: %v", err)
				}
			}
			b.ReportMetric(float64(settings.reads.Load()), "config_reads")
		})
	}
}

func BenchmarkChatTextGuardSkip(b *testing.B) {
	body := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":"hello world"}]}`)
	env, ok := ParseOpenAIRequestEnvelope(body)
	if !ok {
		b.Fatal("invalid text input")
	}
	f := &imageCheckSettings{integrity: true, shortReply: true}
	svc := imageGuardGateway(f)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	b.ReportAllocs()
	for b.Loop() {
		svc.BindChatImageChecks(c, env, body, 1)
	}
	if f.reads.Load() != 0 || chatCheck(c) != nil {
		b.Fatal("looked up image settings for text")
	}
}
