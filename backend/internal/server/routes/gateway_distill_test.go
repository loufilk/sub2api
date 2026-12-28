package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func testGatewayInventory(distill bool) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: &handler.OpenAIGatewayHandler{}}
	register := RegisterGatewayRoutes
	if distill {
		register = RegisterDistillGatewayRoutes
	}
	register(r, h, func(c *gin.Context) { c.AbortWithStatus(http.StatusUnauthorized) }, nil, nil, nil, nil, nil, &config.Config{})
	return r
}

func TestDistillGatewayRoutes(t *testing.T) {
	d, full := testGatewayInventory(true), testGatewayInventory(false)
	paths := func(r *gin.Engine) map[string]bool {
		got := make(map[string]bool)
		for _, row := range r.Routes() {
			got[row.Method+" "+row.Path] = true
		}
		return got
	}
	slim, normal := paths(d), paths(full)
	t.Logf("registered routes: distill=%d full=%d", len(slim), len(normal))
	for key := range slim {
		require.True(t, normal[key], key)
	}
	for _, key := range []string{
		"POST /v1/chat/completions", "POST /chat/completions", "POST /v1/responses", "GET /v1/responses",
		"POST /responses", "POST /v1/messages", "POST /v1/messages/count_tokens", "GET /v1/models",
		"GET /v1/usage", "GET /v1/usage/records", "GET /v1/sub2api/billing", "GET /v1/sub2api/group-health",
		"POST /backend-api/codex/responses", "GET /v1/files", "GET /v1beta/models", "GET /antigravity/models",
		"POST /v1/tools/ocr", "POST /v1/images/generations", "POST /images/edits",
	} {
		require.True(t, slim[key], key)
		method, url, _ := strings.Cut(key, " ")
		w := httptest.NewRecorder()
		d.ServeHTTP(w, httptest.NewRequest(method, url, nil))
		require.Equal(t, 401, w.Code, key)
	}
	// All image handlers, including task access, cancellation and downloads,
	// retain exactly the same registered HTTP method and route.
	for key := range normal {
		if strings.Contains(key, "/images/") || strings.Contains(key, "/bps-images/") || strings.Contains(key, "/files") || strings.Contains(key, "/models/") {
			require.True(t, slim[key], key)
		}
	}
	for _, key := range []string{"POST /v1/embeddings", "POST /v1/videos", "POST /v1/tts", "POST /v1/live", "POST /v1/tools/search", "GET /realtime", "POST /v1/contents/generations/tasks"} {
		require.True(t, normal[key], key)
		require.False(t, slim[key], key)
		method, url, _ := strings.Cut(key, " ")
		w := httptest.NewRecorder()
		d.ServeHTTP(w, httptest.NewRequest(method, url, nil))
		require.Equal(t, 404, w.Code, key)
	}
}
