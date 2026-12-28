package middleware

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

type groupAntiDistillationChecker func(context.Context, *service.APIKey) (time.Duration, error)

func GroupAntiDistillation(check groupAntiDistillationChecker) gin.HandlerFunc {
	return func(c *gin.Context) {
		key, ok := GetAPIKeyFromContext(c)
		if !ok || key == nil || key.Group == nil || !service.SupportsGroupAntiDistillation(key.Group.Platform) || check == nil || !isAntiDistillationGeneration(c) {
			c.Next()
			return
		}
		body, ok := readAdmissionRequestBody(c)
		if !ok {
			return
		}
		// Invalid requests retain the normal handler error. Streams (including WS)
		// never install a pause revalidator, so queued streaming clients stay usable.
		model, stream := admissionChatFields(c, body)
		if stream || strings.TrimSpace(model) == "" {
			c.Next()
			return
		}
		ctx := service.WithGroupAntiDistillationRequestStart(c.Request.Context(), time.Now())
		ctx = service.WithGroupAntiDistillationModel(ctx, model)
		boundedCheck := func(ctx context.Context) (time.Duration, error) {
			bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			return check(bounded, key)
		}
		remaining, err := boundedCheck(ctx)
		if err != nil {
			slog.Warn("group anti-distillation admission unavailable", "group_id", key.Group.ID)
		}
		if err == nil && remaining > 0 {
			service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalPolicyDenied)
			c.Header("Retry-After", strconv.Itoa(int(math.Ceil(remaining.Seconds()))))
			payload := gin.H{"error": gin.H{
				"type": "rate_limit_error", "code": "group_anti_distillation_paused",
				"message": "此分组和模型的零缓存保护已暂停非流式新请求，流式请求仍可使用；请按 Retry-After 等待恢复，此信号不代表已认定蒸馏。",
			}}
			if strings.HasSuffix(strings.TrimSuffix(c.Request.URL.Path, "/"), "/messages") {
				payload["type"] = "error"
			}
			c.AbortWithStatusJSON(http.StatusTooManyRequests, payload)
			return
		}
		ctx = service.WithGroupAntiDistillationAdmission(ctx, boundedCheck)
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

func isAntiDistillationGeneration(c *gin.Context) bool {
	if c.Request == nil {
		return false
	}
	return c.Request.Method == http.MethodPost && streamOnlyJSONRoutes[c.FullPath()]
}

// Keep eligibility and pause checks in place. Only share the validation and
// model/stream lookup with the handler for the same immutable byte slice.
func admissionChatFields(c *gin.Context, body []byte) (string, bool) {
	if c.FullPath() == "/v1/chat/completions" {
		if env, ok := service.ParseOpenAIRequestEnvelope(body); ok && env.IndexedChat() {
			service.SetOpenAIRequestEnvelope(c, env)
			return env.Model, env.Stream
		}
	}
	if !gjson.ValidBytes(body) || jsonBodyRequestsStreamValidated(body) {
		return "", true
	}
	model := gjson.GetBytes(body, "model")
	if model.Type != gjson.String {
		return "", false
	}
	return model.String(), false
}
