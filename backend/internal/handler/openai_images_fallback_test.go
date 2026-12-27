//go:build unit

package handler

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type fallbackImageProbe struct {
	service.HTTPUpstream
	t                    *testing.T
	status, targetStatus int
	calls                []int64
	models               []string
}

func (p *fallbackImageProbe) Do(r *http.Request, _ string, id int64, _ int) (*http.Response, error) {
	p.calls = append(p.calls, id)
	var model string
	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
		require.NoError(p.t, r.ParseMultipartForm(1<<20))
		defer r.MultipartForm.RemoveAll()
		model = r.FormValue("model")
		require.Equal(p.t, "same prompt", r.FormValue("prompt"))
		f, _, e := r.FormFile("image")
		require.NoError(p.t, e)
		defer f.Close()
		b, e := io.ReadAll(f)
		require.NoError(p.t, e)
		require.Equal(p.t, "fixture", string(b))
	} else {
		b, e := io.ReadAll(r.Body)
		require.NoError(p.t, e)
		model = gjson.GetBytes(b, "model").String()
		require.Equal(p.t, "same prompt", gjson.GetBytes(b, "prompt").String())
	}
	p.models = append(p.models, model)
	status := p.status
	if id == 2 {
		status = p.targetStatus
		require.Equal(p.t, "https://flow.example/v1", strings.TrimSuffix(strings.TrimSuffix(r.URL.String(), "/images/generations"), "/images/edits"))
		require.Equal(p.t, "Bearer local-target", r.Header.Get("Authorization"))
	}
	answer := `{"created":1750000000,"data":[{"b64_json":"aW1hZ2U="}],"usage":{"input_tokens":12,"output_tokens":32}}`
	if status != 200 {
		answer = `{"error":{"code":"source_mismatch","type":"invalid_request_error","message":"Image format unsupported"}}`
		if id == 2 {
			answer = `{"error":{"code":"second_rejected","message":"Not accepted by provider"}}`
		}
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}, "X-Request-Id": []string{"test-id"}}, Body: io.NopCloser(strings.NewReader(answer))}, nil
}

func TestImageHTTPFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name, source             string
		status, target, expected int
		edit                     bool
		calls                    []int64
	}{
		{"flare", "gpt-image-2.6-flare", 400, 200, 200, true, []int64{1, 2}},
		{"sunburst", "gpt-image-2.6-sunburst", 400, 200, 200, false, []int64{1, 2}},
		{"older-flare", "gpt-image-2.5-flare", 400, 200, 200, false, []int64{1, 2}},
		{"older-sunburst", "gpt-image-2.5-sunburst", 400, 200, 200, true, []int64{1, 2}},
		{"normal", "gpt-image-2.6-flare", 200, 200, 200, false, []int64{1}},
		{"upstream-429", "gpt-image-2.6-flare", 429, 200, 200, true, []int64{1, 2}},
		{"upstream-502", "gpt-image-2.6-sunburst", 502, 200, 200, false, []int64{1, 2}},
		{"upstream-503", "gpt-image-2.5-flare", 503, 200, 200, false, []int64{1, 2}},
		{"disabled-400", "gpt-image-2.6-flare", 400, 200, 400, true, []int64{1}},
		{"target-rejection", "gpt-image-2.6-sunburst", 502, 400, 400, true, []int64{1, 2}},
		{"second-error", "gpt-image-2.6-sunburst", 400, 400, 400, false, []int64{1, 2}},
		{"group-off", "gpt-image-2.6-flare", 400, 200, 400, false, []int64{1}},
		{"no-config", "gpt-image-2.6-flare", 400, 200, 400, false, []int64{1}},
		{"user-denied", "gpt-image-2.6-flare", 400, 200, 400, false, []int64{1}},
		{"key-restricted", "gpt-image-2.6-flare", 400, 200, 400, false, []int64{1}},
		{"target-offline", "gpt-image-2.6-flare", 400, 200, 400, false, []int64{1}},
		{"different-origin", "gpt-image-2.6-flare", 400, 200, 400, false, []int64{1}},
		{"not-400", "gpt-image-2.6-flare", 422, 200, 422, false, []int64{1}},
		{"invalid", "gpt-image-2.6-flare", 400, 200, 400, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := int64(6)
			dst := tc.source + "-超分"
			cfg := &config.Config{RunMode: config.RunModeSimple}
			rule := &config.ImageHTTPFallback{GroupID: group, AccountID: 2, BaseURL: "https://flow.example/v1", Routes: []config.ImageHTTPRoute{{From: tc.source, To: dst}}}
			if tc.name != "flare" {
				rule.StatusCodes = []int{400, 429, 502, 503}
			}
			if tc.name == "disabled-400" {
				rule.StatusCodes = []int{429, 502, 503}
			}
			if tc.name != "no-config" {
				cfg.Gateway.ImageHTTPFallback = rule
			}
			if tc.name == "group-off" {
				rule.GroupID = 7
			}
			if tc.name == "different-origin" {
				rule.BaseURL = "https://wrong.example/v1"
			}
			acct := []service.Account{
				{ID: 1, Name: "primary", Type: service.AccountTypeOAuth, Platform: service.PlatformOpenAI, GroupIDs: []int64{group}, Status: service.StatusActive, Schedulable: true, Credentials: map[string]any{"access_token": "test-source", "model_mapping": map[string]any{tc.source: tc.source}}},
				{ID: 2, Name: "target", Type: service.AccountTypeAPIKey, Platform: service.PlatformOpenAI, GroupIDs: []int64{group}, Status: service.StatusActive, Schedulable: true, Credentials: map[string]any{"api_key": "local-target", "base_url": "https://flow.example/v1", "model_mapping": map[string]any{dst: dst}}},
			}
			if tc.name == "target-offline" {
				acct = acct[:1]
			}
			repo := openAIImagesFailoverAccountRepo{accounts: acct}
			u := &fallbackImageProbe{t: t, status: tc.status, targetStatus: tc.target}
			deferred := service.NewDeferredService(repo, nil, time.Minute)
			gateway := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, service.NewBillingService(cfg, nil), nil, nil, u, deferred, nil, nil, nil, nil, nil, nil, nil)
			billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
			t.Cleanup(billing.Stop)
			h := NewOpenAIGatewayHandler(gateway, service.NewConcurrencyService(nil), billing, service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg), nil, nil, nil, nil, cfg)
			var buf bytes.Buffer
			path := "/v1/images/generations"
			typ := "application/json"
			if tc.edit {
				path = "/v1/images/edits"
				m := multipart.NewWriter(&buf)
				require.NoError(t, m.WriteField("model", tc.source))
				require.NoError(t, m.WriteField("prompt", "same prompt"))
				part, e := m.CreateFormFile("image", "test.png")
				require.NoError(t, e)
				_, e = part.Write([]byte("fixture"))
				require.NoError(t, e)
				require.NoError(t, m.Close())
				typ = m.FormDataContentType()
			} else if tc.name != "invalid" {
				require.NoError(t, json.NewEncoder(&buf).Encode(map[string]any{"model": tc.source, "prompt": "same prompt"}))
			}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", path, &buf)
			c.Request.Header.Set("Content-Type", typ)
			key := &service.APIKey{ID: 42, UserID: 55, GroupID: &group, Group: &service.Group{ID: group, Platform: service.PlatformOpenAI, AllowImageGeneration: true}, User: &service.User{ID: 55}}
			if tc.name == "user-denied" {
				key.User.UserGroupDeniedModels = []string{dst}
			}
			if tc.name == "key-restricted" {
				key.AllowedAccountIDs = []int64{1}
			}
			c.Set(string(middleware.ContextKeyAPIKey), key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 55})
			h.Images(c)
			require.Equal(t, tc.expected, rec.Code, rec.Body.String())
			require.Equal(t, tc.calls, u.calls, rec.Body.String())
			require.True(t, json.Valid(rec.Body.Bytes()), rec.Body.String())
			if len(u.calls) == 2 {
				require.Equal(t, []string{tc.source, dst}, u.models)
			}
			if tc.expected == 200 {
				require.NotContains(t, rec.Body.String(), "source_mismatch")
				require.Contains(t, rec.Body.String(), "aW1hZ2U=")
			}
			if tc.name == "second-error" || tc.name == "target-rejection" {
				require.Contains(t, rec.Body.String(), "second_rejected")
			}
		})
	}
}
