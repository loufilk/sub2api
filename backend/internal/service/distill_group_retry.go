package service

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const (
	SettingKeyDistillGroupRetry = "distill_safe_group_retry"
	DistillMaxGroupSwitches     = 2
	distillFastRejection        = 2 * time.Second
	distillSwitchWindow         = 5 * time.Second
)

// The legacy retry_count applies to same-account and transport retries. The
// additional group policy never raises it, and never clears an account cooldown.
func (s *SettingService) distillGroupRetryEnabled(ctx context.Context, groupID int64) bool {
	if s == nil || s.settingRepo == nil || groupID <= 0 {
		return false
	}
	groups, err := s.distillRetryGroups.get(ctx, SettingKeyDistillGroupRetry, func(ctx context.Context) (map[int64]bool, bool, error) {
		read, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		v, e := s.settingRepo.GetValue(read, SettingKeyDistillGroupRetry)
		var allow map[int64]bool
		if e != nil || json.Unmarshal([]byte(v), &allow) != nil {
			return nil, true, nil
		}
		return allow, true, nil
	})
	return err == nil && groups[groupID]
}

// DistillGroupRetry is request-local. Switches already consumed for other
// failures, including image rejections, count towards the same ceiling.
type DistillGroupRetry struct {
	active  bool
	groupID int64
}
type DistillRetryDecision uint8

const (
	DistillRetryDefault DistillRetryDecision = iota
	DistillRetrySwitch
	DistillRetryStop
)

func (g *DistillGroupRetry) Decide(s *OpenAIGatewayService, c *gin.Context, groupID *int64, a *Account, body []byte, f *UpstreamFailoverError, result *OpenAIForwardResult, streamStarted bool, requestStart, attemptStart time.Time, switches int) DistillRetryDecision {
	if !config.DistillBuild || f == nil || f.Stage == GatewayFailureStageRequestCompatibility {
		return DistillRetryDefault
	}
	switch f.StatusCode {
	case 429, 500, 502, 503:
	default:
		return DistillRetryDefault
	}
	fallback := DistillRetryDefault
	if g.active {
		fallback = DistillRetryStop
	}
	if s == nil || c == nil || c.Writer == nil || c.Request == nil || groupID == nil || *groupID <= 0 || a == nil || a.ID <= 0 || !f.distillHTTPRejection || result != nil || streamStarted || c.Writer.Written() || IsResponseCommitted(c) || GetOpsCyberPolicy(c) != nil || GetOpsOpenAISafety(c) != nil {
		return fallback
	}
	ctx := c.Request.Context()
	if ctx.Err() != nil || isControlledExperiment(ctx) || OpenAIAgentRecoveryNoReplay(ctx) || OpenAIAgentToolResultContinuation(ctx) || IsOpenAIResponsesCompactPath(c) {
		return fallback
	}
	if !a.IsGateway() && !(a.IsOpenAI() && (a.Type == AccountTypeAPIKey || usesOpenAIOAuthRetryAffinity(a)) && !a.IsOpenAIAgentIdentity() && !a.IsOpenAIPersonalAccessToken() && !a.IsShadow()) {
		return fallback
	}
	if !f.ShouldRetryNextAccount() || f.Stage == GatewayFailureStageAccountAuth || f.BoundUpstreamPassthrough || f.HeaderTimeoutSubmitted || f.ConnectionResetBeforeOutput || f.StreamFailedFrame != nil || f.Scope == GatewayFailureScopeProvider || f.Reason != "" {
		return fallback
	}
	if (f.SameAccountRetryOnly() || f.Scope == GatewayFailureScopeRequest || f.RequestScopedTransient) && !f.distillOAuthAffinity {
		return fallback
	}
	if g.active {
		if g.groupID != *groupID || switches >= DistillMaxGroupSwitches {
			return DistillRetryStop
		}
	} else if !s.settingService.distillGroupRetryEnabled(ctx, *groupID) {
		return DistillRetryDefault
	}
	if !fastStatelessRejection(a, f) {
		return fallback
	}
	for _, key := range []string{"X-Previous-Response-Id", "X-Conversation-Id", "X-Session-Id", "Session-Id", "X-OpenAI-Session-Id", "Idempotency-Key"} {
		if c.GetHeader(key) != "" {
			return fallback
		}
	}
	// Only inspect the request body on an eligible failure. Reuse this decision
	// on the next attempt, which receives the original immutable body.
	if !g.active && !distillStatelessInput(body) {
		return fallback
	}
	if switches >= DistillMaxGroupSwitches || time.Since(requestStart) > distillSwitchWindow || time.Since(attemptStart) > distillFastRejection {
		return DistillRetryStop
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 2*time.Second {
		return DistillRetryStop
	}
	if f.StatusCode == http.StatusTooManyRequests {
		b := gateway429From(ctx)
		if b == nil || b.stopped.Load() || b.used.Load() != 0 || b.settings == nil {
			return fallback
		}
		cfg := b.settings.gateway429Policy(ctx)
		if !cfg.Enabled || cfg.RetryCount != 0 {
			return fallback
		}
	}
	if ctx.Err() != nil {
		return DistillRetryStop
	}
	g.groupID = *groupID
	g.active = true
	return DistillRetrySwitch
}

// Accept only a bounded, complete HTTP rejection. Exclude response artifacts,
// ambiguous execution, global capacity windows and policy or quota denials.
func fastStatelessRejection(a *Account, f *UpstreamFailoverError) bool {
	body := f.ResponseBody
	if len(body) == 0 || len(body) > 32768 || !openAIEncryptedJSONUnambiguous(body) {
		return false
	}
	v := parseRawJSONView(body)
	if !v.IsObject() || !(v.Get("error").Exists() || v.Get("detail").Type == gjson.String || v.Get("message").Type == gjson.String) {
		return false
	}
	for _, k := range []string{"id", "response", "usage", "choices", "output", "result", "data", "response_id", "completed_at", "error.usage", "error.response", "error.output", "task_id", "job_id", "error.request_accepted", "error.response_id", "error.choices", "error.result", "error.job_id", "error.task_id", "request_accepted", "executed", "error.executed", "error.completed_at", "error.partial", "error.stream_started"} {
		if v.Get(k).Exists() {
			return false
		}
	}
	if hit, _, _ := detectOpenAICyberPolicy(body); hit {
		return false
	}
	if hit, _, _, _, _ := DetectOpenAIUpstreamSafetyRefusal(f.StatusCode, body); hit {
		return false
	}
	if isOpenAIRequestScopedCapacityResponse(f.StatusCode, f.ResponseHeaders, body) || isOpenAIQuotaExhaustedResponse(body) {
		return false
	}
	raw := strings.ToLower(string(body))
	for _, term := range []string{"timed out", "timeout", "deadline", "stream ended", "stream error", "incomplete", "partial output", "connection reset", "broken pipe", "eof", "already processed", "already accepted", "in progress", "idempotency", "tool_call", "content_filter", "safety", "policy", "moderation", "permission", "quota", "insufficient", "billing", "payment", "balance", "exhausted quota", "organization", "workspace", "project limit", "global limit", "per ip", "ip limit", "provider limit", "model limit", "daily limit", "weekly limit", "tokens per minute", "requests per minute"} {
		if strings.Contains(raw, term) {
			return false
		}
	}
	if f.StatusCode == http.StatusTooManyRequests {
		disposition, _ := classifyOpenAIOAuth429(f.ResponseHeaders, body)
		if disposition != openAIOAuth429Transient {
			return false
		}
		scope := strings.ToLower(strings.TrimSpace(f.ResponseHeaders.Get("X-RateLimit-Scope")))
		if scope == "" {
			scope = strings.ToLower(v.Get("error.scope").Str)
		}
		if scope == "" {
			scope = strings.ToLower(v.Get("scope").Str)
		}
		if scope != "" && scope != "account" {
			return false
		}
		local := scope == "account" || f.Scope == GatewayFailureScopeAccount || v.Get("error.code").Str == "account_rate_limited"
		// An unknown-scope Retry-After is a floor across routes. Do not bypass it.
		if wait, ok := parseUpstreamRetryAfterDelay(f.ResponseHeaders, body); ok && wait > 0 && !local {
			return false
		}
		if !local && f.UpstreamRetryAfter > 0 {
			return false
		}
		// A native OAuth provider's standalone per-credential rejection may
		// carry just the short rate-limit message, without a numeric error code.
		msg := strings.TrimSpace(strings.ToLower(extractUpstreamErrorMessage(body)))
		if msg == "" {
			msg = strings.ToLower(strings.TrimSpace(v.Get("detail").Str))
		}
		return local || (a.IsOpenAIOAuth() && strings.TrimSuffix(msg, ".") == "rate limit exceeded")
	}
	if delay, ok := parseUpstreamRetryAfterDelay(f.ResponseHeaders, body); ok && delay > 0 {
		return false
	}
	// A generic provider error type is not evidence of non-execution.
	msg := strings.ToLower(strings.TrimSpace(extractUpstreamErrorMessage(body)))
	if msg == "" {
		msg = strings.ToLower(strings.TrimSpace(v.Get("detail").Str))
	}
	for _, term := range []string{"service unavailable", "service temporarily unavailable", "no available account", "no available channel", "no healthy upstream", "failed to connect", "connection refused", "server busy", "request body buffering capacity", "unavailable before execution", "request was not processed", "server overloaded"} {
		if strings.HasPrefix(msg, term) {
			return true
		}
	}
	switch strings.ToLower(v.Get("error.code").Str) {
	case "upstream_connect_error", "service_unavailable", "server_busy", "gateway_unavailable", "server_overloaded":
		return true
	}
	if f.StatusCode == http.StatusBadGateway && strings.TrimSuffix(msg, ".") == "bad gateway" {
		return true
	}
	return false
}

// Never add dispatches for tools, bound sessions, file handles, encrypted
// state or background jobs. Only ordinary text or inline images are portable.
func distillStatelessInput(body []byte) bool {
	if len(body) == 0 || len(body) > 16<<20 || !openAIEncryptedJSONUnambiguous(body) {
		return false
	}
	root := parseRawJSONView(body)
	if !root.IsObject() {
		return false
	}
	for _, key := range []string{"tools", "functions", "tool_choice", "function_call", "web_search_options", "previous_response_id", "conversation", "conversation_id", "session_id", "task_id", "prompt_cache_key", "prompt", "background", "include", "file_id", "audio", "modalities", "response_id", "truncation", "computer_use", "encrypted_content", "mcp_servers"} {
		if root.Get(key).Exists() {
			return false
		}
	}
	if root.Get("store").Exists() && root.Get("store").Type != gjson.False {
		return false
	}
	items := root.Get("messages")
	input := root.Get("input")
	if items.Exists() == input.Exists() {
		return false
	}
	if input.Exists() {
		if root.Get("store").Type != gjson.False {
			return false
		}
		if input.Type == gjson.String {
			return input.Str != ""
		}
		items = input
	}
	if !items.IsArray() {
		return false
	}
	seen := false
	for _, m := range items.Array() {
		if !m.IsObject() || m.Get("tool_calls").Exists() || m.Get("tool_call_id").Exists() || m.Get("function_call").Exists() || m.Get("id").Exists() || m.Get("encrypted_content").Exists() {
			return false
		}
		if kind := m.Get("type").Str; kind != "" && kind != "message" {
			return false
		}
		switch m.Get("role").Str {
		case "system", "developer":
		case "user":
			seen = true
		default:
			return false
		}
		data := m.Get("content")
		if data.Type == gjson.String {
			continue
		}
		if !data.IsArray() {
			return false
		}
		for _, p := range data.Array() {
			if p.Get("file_id").Exists() {
				return false
			}
			switch p.Get("type").Str {
			case "text", "input_text":
				if p.Get("text").Type != gjson.String {
					return false
				}
			case "image_url", "input_image":
				url := p.Get("image_url")
				if url.IsObject() {
					url = url.Get("url")
				}
				if !strings.HasPrefix(url.Str, "data:image/") {
					return false
				}
			default:
				return false
			}
		}
	}
	return seen
}
