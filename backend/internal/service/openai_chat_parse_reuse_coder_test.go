package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOpenAIChatParseReuseInjectPromptCacheKey(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"missing", `{"model":"gpt-5"}`, `{"model":"gpt-5","prompt_cache_key":"derived"}`},
		{"empty", `{"prompt_cache_key":""}`, `{"prompt_cache_key":"derived"}`},
		{"blank", `{"prompt_cache_key":" \t "}`, `{"prompt_cache_key":"derived"}`},
		{"preserve", `{ "prompt_cache_key": " keep " }`, `{ "prompt_cache_key": " keep " }`},
		{"null", `{"prompt_cache_key":null}`, `{"prompt_cache_key":"derived"}`},
		{"non-string", `{"prompt_cache_key":7}`, `{"prompt_cache_key":"derived"}`},
		{"duplicate-last-null", `{"prompt_cache_key":"valid","prompt_cache_key":null}`, `{"prompt_cache_key":"derived"}`},
		{"duplicate-last-string", `{"prompt_cache_key":null,"prompt_cache_key":"valid"}`, `{"prompt_cache_key":null,"prompt_cache_key":"valid"}`},
		{"escaped-duplicate", `{"prompt_cache_key":"valid","prompt_cache_\u006bey":null}`, `{"prompt_cache_key":"derived"}`},
		{"nested", `{"x":[{"prompt_cache_key":"1e999"}],"prompt_cache_key":null,"n":1e308}`, `{"x":[{"prompt_cache_key":"1e999"}],"prompt_cache_key":"derived","n":1e308}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := injectPromptCacheKey([]byte(tc.body), "derived")
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestOpenAIChatParseReuseInjectPromptCacheKeyErrors(t *testing.T) {
	for _, body := range []string{
		`{"model":"gpt-5","x":1e999}`,
		`{"prompt_cache_key":"keep","x":[{"n":-1.8E308}]}`,
		`{"x":` + strings.Repeat("9", 309) + `}`,
		`{"x":invalid}`,
		`{} {}`,
	} {
		var obj map[string]any
		want := json.Unmarshal([]byte(body), &obj)
		require.Error(t, want)
		_, err := injectPromptCacheKey([]byte(body), "derived")
		require.Equal(t, want, err, body)
	}
}

func TestOpenAIChatParseReuseCloneAndInvalidation(t *testing.T) {
	ctx := WithOpenAIChatParseCache(context.Background())
	body := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}]}`)
	req, seeds, err := cachedChatRequest(ctx, nil, body, "standard")
	require.NoError(t, err)
	require.NotEmpty(t, seeds)
	req.Model = "mutated"
	req2, _, err := cachedChatRequest(ctx, nil, body, "standard")
	require.NoError(t, err)
	require.Equal(t, "gpt-5.4", req2.Model)
	changed := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"changed"}]}`)
	req3, _, err := cachedChatRequest(ctx, nil, changed, "standard")
	require.NoError(t, err)
	require.Equal(t, "changed", string(req3.Messages[0].Content[1:len(req3.Messages[0].Content)-1]))
}

func TestOpenAIChatParseReuseGinCarrierAndBound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	for i := 0; i < 6; i++ {
		b := []byte(fmt.Sprintf(`{"model":"gpt-5.4-%d","messages":[]}`, i))
		_, _, err := cachedChatRequest(context.Background(), c, b, "standard")
		require.NoError(t, err)
	}
	v, ok := c.Get(openAIChatParseCacheGinKey)
	require.True(t, ok)
	require.LessOrEqual(t, len(v.(*openAIChatParseCache).entries), 4)
}

func BenchmarkChatParseReuse(b *testing.B) {
	body := []byte(`{"model":"gpt-5.4","messages":[{"role":"system","content":"help"},{"role":"user","content":"hello"}]}`)
	ctx := WithOpenAIChatParseCache(context.Background())
	_, _, _ = cachedChatRequest(ctx, nil, body, "standard")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _ = cachedChatRequest(ctx, nil, body, "standard")
	}
}

func BenchmarkPromptCacheKey(b *testing.B) {
	body := []byte(`{"model":"gpt-5.4","messages":[{"role":"system","content":"help"},{"role":"user","content":"hello"}]}`)
	ctx := WithOpenAIChatParseCache(context.Background())
	req, seeds, _ := cachedChatRequest(ctx, nil, body, "standard")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = deriveCompatPromptCacheKeyWithSeeds(req, "gpt-5.4", seeds)
	}
}
