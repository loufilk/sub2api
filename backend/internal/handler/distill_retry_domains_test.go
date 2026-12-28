//go:build unit && distill

package handler

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestDistillDomainAdmissionReselection(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, route := range []string{"/v1/chat/completions", "/v1/responses"} {
		t.Run(route, func(t *testing.T) {
			repo := &initialAdmissionRepo{changed: map[int64]bool{1: true}}
			upstream := &excelBPSFailoverUpstream{answer: func(int) *http.Response { return excelBPSCompleted() }}
			h := newInitialAdmissionHandler(t, repo, upstream)
			// Two high-priority accounts share the native host. The first fails
			// the final eligibility check without reaching the transport.
			other := repo.accounts[1]
			other.ID = 3
			other.Priority = 30
			other.Type = service.AccountTypeAPIKey
			other.Credentials = map[string]any{"api_key": "synthetic-only", "base_url": "https://api.openai.com"}
			other.Extra = map[string]any{"openai_responses_supported": true}
			repo.accounts = append(repo.accounts, other)
			h.maxAccountSwitches = 1
			c, rec := newExcelBPSFailoverTestContext(context.Background(), false)
			c.Request.URL.Path = route
			body := `{"model":"gpt-6-astra","input":"hello","stream":false,"store":false}`
			if route == "/v1/chat/completions" {
				body = `{"model":"gpt-6-astra","stream":false,"messages":[{"role":"user","content":"hello"}]}`
			}
			c.Request.Body = io.NopCloser(strings.NewReader(body))
			c.Request.ContentLength = int64(len(body))
			if route == "/v1/chat/completions" {
				h.ChatCompletions(c)
			} else {
				h.Responses(c)
			}
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.NotEmpty(t, repo.initialReads)
			require.Equal(t, int64(1), repo.initialReads[0])
			require.Equal(t, []int64{3}, upstream.calls())
			repo.slots.mu.Lock()
			acquired, released := repo.slots.accountAcquireCalls, repo.slots.accountReleaseCalls
			repo.slots.mu.Unlock()
			require.Equal(t, 2, acquired)
			require.Equal(t, acquired, released)
			_, recorded := c.Get(service.OpsUpstreamErrorsKey)
			require.False(t, recorded)
		})
	}
}
