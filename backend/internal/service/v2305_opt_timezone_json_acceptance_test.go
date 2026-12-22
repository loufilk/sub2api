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

func TestV2305OptTimezone_EgressProxySwitchAndFallback(t *testing.T) {
	ctx := v2305OptEgressContext()
	original := v2305OptSyntheticPayload(v2305Opt512KiB, v2305Timezone)
	frozen := bytes.Clone(original)
	headers := []string{"X-Timezone", "Oai-Client-Timezone", "X-Openai-Timezone"}
	request := func(ctx context.Context) *http.Request {
		req := v2305OptTimezoneRequest(t, ctx, original)
		for _, h := range headers {
			req.Header.Set(h, "UTC")
		}
		return req
	}
	read := func(body io.ReadCloser) []byte {
		t.Helper()
		data, err := io.ReadAll(body)
		require.NoError(t, err)
		require.NoError(t, body.Close())
		return data
	}
	req := request(ctx)
	for _, tc := range []struct{ proxy, zone string }{{"proxy-a", "Asia/Tokyo"}, {"proxy-b", "America/New_York"}, {"proxy-a", "Asia/Tokyo"}} {
		bound, err := BindOpenAIRequestTimezone(req, tc.proxy)
		require.NoError(t, err)
		for _, h := range headers {
			require.Equal(t, tc.zone, bound.Header.Get(h))
			require.Equal(t, "UTC", req.Header.Get(h))
		}
		data := read(bound.Body)
		require.True(t, gjson.ValidBytes(data))
		require.Equal(t, "<environment_context><timezone>"+tc.zone+"</timezone></environment_context>", gjson.GetBytes(data, "input.0.content").String())
		require.Equal(t, tc.zone, gjson.GetBytes(data, "tools.1.user_location.timezone").String())
		require.Equal(t, int64(len(data)), bound.ContentLength)
		replay, err := bound.GetBody()
		require.NoError(t, err)
		require.Equal(t, data, read(replay))
		require.Equal(t, frozen, original)
	}
	require.Equal(t, frozen, read(req.Body))

	failed, err := BindOpenAIRequestTimezone(request(ctx), "proxy-fail")
	require.NoError(t, err)
	require.Equal(t, "UTC", failed.Header.Get("X-Timezone"))
	require.Equal(t, frozen, read(failed.Body))

	preserved := context.WithValue(ctx, openAIAgentRecoveryContextKey{}, &openAIAgentRecoveryRequest{omittedHistory: true})
	require.True(t, openAIAgentRecoveryPreservesHistory(preserved))
	bound, err := BindOpenAIRequestTimezone(request(preserved), "proxy-b")
	require.NoError(t, err)
	require.True(t, openAIAgentRecoveryPreservesHistory(bound.Context()))
	require.Equal(t, "America/New_York", bound.Header.Get("X-Timezone"))
	require.Equal(t, frozen, read(bound.Body))

	bare := request(context.Background())
	got, err := BindOpenAIRequestTimezone(bare, "proxy-a")
	require.NoError(t, err)
	require.Same(t, bare, got)
	require.Equal(t, frozen, read(got.Body))
	noReplay := request(ctx)
	noReplay.GetBody = nil
	got, err = BindOpenAIRequestTimezone(noReplay, "proxy-b")
	require.NoError(t, err)
	require.Equal(t, "America/New_York", got.Header.Get("X-Timezone"))
	require.Equal(t, frozen, read(got.Body))
}

type v2305OptIdentity struct{ key, session string }

func v2305OptWireIdentity(t *testing.T, upstream *httpUpstreamRecorder, model string, chat bool) v2305OptIdentity {
	t.Helper()
	require.Len(t, upstream.requests, 1)
	wire := upstream.lastBody
	require.True(t, gjson.ValidBytes(wire))
	require.Equal(t, model, gjson.GetBytes(wire, "model").String())
	require.True(t, gjson.GetBytes(wire, "stream").Bool())
	require.Equal(t, "lookup_fixture", gjson.GetBytes(wire, "tools.0.name").String())
	require.Equal(t, "call_fixture", gjson.GetBytes(wire, `input.#(type=="function_call").call_id`).String())
	require.Equal(t, "synthetic result", gjson.GetBytes(wire, `input.#(type=="function_call_output").output`).String())
	key := gjson.GetBytes(wire, "prompt_cache_key")
	got := v2305OptIdentity{key.String(), upstream.lastReq.Header.Get("session_id")}
	if chat {
		require.NotEmpty(t, got.key)
		require.NotEmpty(t, got.session)
		require.Equal(t, generateSessionUUID(got.key), got.session)
	} else {
		// Responses input without an explicit key must never inherit a Chat identity.
		require.False(t, key.Exists())
		require.Empty(t, got.session)
	}
	return got
}

func TestV2305OptChatJSON_MultiTenantAndRetryInvariance(t *testing.T) {
	engine := gin.New()
	for _, tc := range []struct {
		name string
		size int
	}{{"512KiB", v2305Opt512KiB}, {"1300KiB", v2305Opt1300KiB}} {
		t.Run(tc.name, func(t *testing.T) {
			body := v2305OptSyntheticPayload(tc.size, v2305Chat)
			frozen := bytes.Clone(body)
			changed := bytes.Replace(body, []byte("Check these"), []byte("Count these"), 1)
			responses := v2305OptSyntheticPayload(tc.size, v2305Responses)
			upstream := &httpUpstreamRecorder{}
			svc := &OpenAIGatewayService{cfg: structuredInputRetryTestConfig(), httpUpstream: upstream}
			account := structuredInputRetryTestAccount()
			const model = "gpt-5.4"
			baselines := map[int64]v2305OptIdentity{}
			seenKeys, seenSessions := map[string]bool{}, map[string]bool{}
			for _, retry := range []struct {
				name    string
				payload []byte
				mapped  string
			}{
				{"unchanged", body, model}, {"body", changed, model}, {"model", body, "gpt-5.5"}, {"protocol", responses, model},
			} {
				for _, id := range []int64{101, 202} {
					// Keep the same Gin context across both attempts. Only the retry input varies.
					rec := httptest.NewRecorder()
					c := v2305OptChatContext(engine, rec, body, id)
					*upstream = httpUpstreamRecorder{responses: []*http.Response{
						{StatusCode: 503, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"synthetic unavailable"}}`))},
						v2305OptSSE(),
					}}
					_, err := svc.ForwardAsChatCompletions(context.Background(), c, account, body, "", model)
					var failure *UpstreamFailoverError
					require.ErrorAs(t, err, &failure)
					require.Equal(t, 503, failure.StatusCode)
					require.False(t, c.Writer.Written())
					first := v2305OptWireIdentity(t, upstream, model, true)
					if retry.name == "unchanged" {
						baselines[id] = first
					} else {
						require.Equal(t, baselines[id], first)
					}

					upstream.requests = nil
					upstream.bodies = nil
					result, err := svc.ForwardAsChatCompletions(context.Background(), c, account, retry.payload, "", retry.mapped)
					require.NoError(t, err, "tenant %d retry %s", id, retry.name)
					require.NotNil(t, result)
					require.Equal(t, http.StatusOK, rec.Code)
					require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")
					require.Contains(t, rec.Body.String(), "fixture-ok")
					require.Contains(t, rec.Body.String(), "data: [DONE]")
					got := v2305OptWireIdentity(t, upstream, retry.mapped, retry.name != "protocol")
					if retry.name == "protocol" {
						continue
					}
					if retry.name == "unchanged" {
						require.Equal(t, first, got)
					}
					if retry.name == "body" {
						require.True(t, bytes.Contains(upstream.lastBody, []byte("Count these inventory records.")))
					}
					var parsed apicompat.ChatCompletionsRequest
					require.NoError(t, json.Unmarshal(retry.payload, &parsed))
					seed := deriveCompatPromptCacheKey(&parsed, retry.mapped)
					require.Equal(t, isolateOpenAISessionID(id, seed), got.key)
					require.False(t, seenKeys[got.key], "reused prompt cache key on %s retry for tenant %d", retry.name, id)
					require.False(t, seenSessions[got.session], "reused session header on %s retry for tenant %d", retry.name, id)
					seenKeys[got.key], seenSessions[got.session] = true, true
				}
			}
			require.Equal(t, frozen, body)
		})
	}
}
