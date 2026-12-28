//go:build unit

package handler

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestChatImageGuardRetryResponse(t *testing.T) {
	for _, reason := range []service.GatewayFailureReason{
		service.OpenAIImageTransferReason, service.OpenAIImageUnverifiedReason, service.OpenAIPrompt9900Reason,
	} {
		t.Run(string(reason), func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			err := &service.UpstreamFailoverError{
				Stage: service.GatewayFailureStageRequestCompatibility, Reason: reason,
				StatusCode: http.StatusBadGateway, ClientStatusCode: http.StatusTooManyRequests,
				ClientMessage: "Image input could not be verified. Please retry.",
			}
			require.False(t, err.IsGateway429(c.Request.Context()))
			h := &OpenAIGatewayHandler{}
			h.handleFailoverExhausted(c, err, false)
			require.Equal(t, http.StatusTooManyRequests, rec.Code)
			require.Equal(t, "3", rec.Header().Get("Retry-After"))
			require.Equal(t, "rate_limit_error", gjson.Get(rec.Body.String(), "error.type").Str)
			require.Equal(t, string(reason), gjson.Get(rec.Body.String(), "error.code").Str)
			require.False(t, gjson.Get(rec.Body.String(), "usage").Exists())
			require.False(t, gjson.Get(rec.Body.String(), "choices").Exists())
		})
	}
}
