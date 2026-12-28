package service

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

const (
	OpenAIPrompt9900Reason      GatewayFailureReason = "image_prompt_9900"
	OpenAIImageUnverifiedReason GatewayFailureReason = "image_input_unverified"
	OpenAIImageTransferReason   GatewayFailureReason = "image_transfer_mismatch"
	OpenAIImageMaxSwitches                           = 2
	chatImageCheckKey                                = "__openai_chat_image_check"
)

type chatImagePolicy struct {
	verify, shortReply bool
	// Numeric IDs from the authenticated API key, never client headers.
	// A key may opt into direct errors on transfer mismatch ("verify")
	// or also on known multi-frame anomalies ("strict"). "failover" checks
	// the same patterns and lets the scheduler select a different account.
	keyModes map[int64]string
}

// One coalesced settings read per process per cache period during image
// traffic. The admin writer invalidates the cache on the same node.
func (s *SettingService) imagePolicy(ctx context.Context) chatImagePolicy {
	if s == nil || s.settingRepo == nil {
		return chatImagePolicy{}
	}
	v, _ := s.chatImagePolicy.get(ctx, chatImageCheckKey, func(ctx context.Context) (chatImagePolicy, bool, error) {
		ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		m, err := s.settingRepo.GetMultiple(ctx, []string{SettingKeyOpenAIChatImageIntegrityEnabled, SettingKeyOpenAIPrompt9900FailoverEnabled, SettingKeyOpenAIChatImageKeyModes})
		if err != nil {
			return chatImagePolicy{}, true, nil
		}
		var modes map[int64]string
		if raw := m[SettingKeyOpenAIChatImageKeyModes]; raw != "" {
			if err := json.Unmarshal([]byte(raw), &modes); err != nil {
				modes = nil // never apply a partially parsed allowlist
			}
		}
		return chatImagePolicy{
			keyModes:   modes,
			verify:     m[SettingKeyOpenAIChatImageIntegrityEnabled] == "true",
			shortReply: m[SettingKeyOpenAIPrompt9900FailoverEnabled] == "true",
		}, true, nil
	})
	return v
}

type chatImageRef struct{ url, detail string }
type chatImageCheck struct {
	policy                   chatImagePolicy
	direct, strict, failover bool
	body                     []byte
	expected                 []chatImageRef
}

// Register only on the public Chat handler, before any account-specific
// rewrites. Indexed text requests never read settings or allocate a check.
func (s *OpenAIGatewayService) BindChatImageChecks(c *gin.Context, env *OpenAIRequestEnvelope, body []byte, apiKeyID int64) {
	if s == nil || c == nil || c.Request == nil || !env.MatchesBody(body) || !env.StreamValid || !env.HasMessages || env.HasInput ||
		env.MessagesPlainTextOnly || env.IndexedChat() && !env.chat.imageKey {
		return
	}
	if !env.chat.imageKey && !bytes.Contains(body, []byte("image_url")) && !bytes.Contains(body, []byte{'\\'}) {
		return
	}
	policy := s.settingService.imagePolicy(c.Request.Context())
	astra := !env.Stream && env.TrimmedModel == "gpt-6.3-astra" && !env.gatewayModelNeedsFallback
	standalone := astra && !env.hasToolEntries && !env.HasConversation && !env.HasPreviousResponseID
	mode := policy.keyModes[apiKeyID]
	failover := apiKeyID > 0 && standalone && mode == "failover"
	direct := astra && apiKeyID > 0 && (mode == "verify" || mode == "strict" || (mode == "failover" && !standalone))
	policy.verify = policy.verify || direct || failover
	policy.shortReply = policy.shortReply && standalone
	if !policy.verify && !policy.shortReply {
		return
	}
	expected, ok := chatWireImages(body, false, 0)
	if !ok || len(expected) == 0 {
		return
	}
	c.Set(chatImageCheckKey, &chatImageCheck{
		policy: policy, body: body, expected: expected, direct: direct,
		strict: failover || (direct && standalone && mode == "strict"), failover: failover,
	})
}

func chatImageString(raw []byte) string {
	if len(raw) < 2 || raw[0] != '"' {
		return ""
	}
	if bytes.IndexByte(raw, '\\') >= 0 {
		return parseRawJSONView(raw).Str
	}
	return openAIWSPayloadStringView(raw[1 : len(raw)-1])
}

func usableChatImage(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	if strings.HasPrefix(s, "data:") {
		_, payload, ok := strings.Cut(s, ",")
		return ok && strings.TrimSpace(payload) != ""
	}
	return true
}

// A single traversal of the JSON structure. Borrow image strings, skip
// unrelated subtrees, and never decode base64 or log image identifiers.
// Only real parts under user messages count, including repeated frames.
func chatWireImages(body []byte, responses bool, hint int) ([]chatImageRef, bool) {
	field, typ := "messages", "image_url"
	if responses {
		field, typ = "input", "input_image"
	}
	pos := skipOpenAIWSJSONSpace(body, 0)
	if pos == len(body) || body[pos] != '{' {
		return nil, false
	}
	var refs []chatImageRef
	if hint > 0 {
		refs = make([]chatImageRef, 0, hint)
	}
	const (
		root = iota
		messages
		message
		content
		part
		image
	)
	level := root
	var role, kind string
	var first int
	var ref chatImageRef
	key := func(m jsonMetaMember) string {
		if m.escapedKey {
			end, _ := jsonMetaKeyEnd(body, m.start)
			if end > m.start {
				return parseRawJSONView(body[m.start:end]).Str
			}
		}
		return m.key
	}
	enter := func(m jsonMetaMember, open byte) bool {
		switch level {
		case root:
			if open != '[' || key(m) != field {
				return false
			}
		case messages:
			if open != '{' {
				return false
			}
			role = ""
			first = len(refs)
		case message:
			if open != '[' || key(m) != "content" {
				return false
			}
		case content:
			if open != '{' {
				return false
			}
			kind = ""
			ref = chatImageRef{}
		case part:
			if responses || open != '{' || key(m) != "image_url" {
				return false
			}
		default:
			return false
		}
		level++
		return true
	}
	after := func(m jsonMetaMember, entered bool) {
		if entered {
			if level == part && kind == typ && usableChatImage(ref.url) {
				refs = append(refs, ref)
			}
			if level == message && role != "user" {
				refs = refs[:first]
			}
			level--
			return
		}
		switch level {
		case message:
			if key(m) == "role" {
				role = chatImageString(m.raw)
			}
		case part:
			switch key(m) {
			case "type":
				kind = chatImageString(m.raw)
			case "image_url":
				ref.url = chatImageString(m.raw)
			case "detail":
				if responses {
					ref.detail = chatImageString(m.raw)
				}
			}
		case image:
			switch key(m) {
			case "url":
				ref.url = chatImageString(m.raw)
			case "detail":
				ref.detail = chatImageString(m.raw)
			}
		}
	}
	end := scanJSONMetaEnd(body, pos, 0, nil, nil, &jsonMetaStream{enter: enter, after: after})
	return refs, end > 0 && level == root && skipOpenAIWSJSONSpace(body, end) == len(body)
}

func chatCheck(c *gin.Context) *chatImageCheck {
	if c == nil {
		return nil
	}
	v, _ := c.Get(chatImageCheckKey)
	check, _ := v.(*chatImageCheck)
	return check
}

// ChatImageFailoverEnabled returns the immutable, key-scoped decision from
// ingress. An account switch must not change a running request's policy.
func ChatImageFailoverEnabled(c *gin.Context) bool {
	check := chatCheck(c)
	return check != nil && check.failover
}

// Run at the provider-specific JSON boundary, before compression and I/O.
// Identical raw passthrough needs no second scan. Explicit detail must survive;
// a provider may fill a default when the client omitted it.
func verifyChatImages(c *gin.Context, account *Account, body []byte, responses bool) *UpstreamFailoverError {
	check := chatCheck(c)
	if check == nil || !check.policy.verify || account == nil || !account.IsOpenAI() {
		return nil
	}
	if !responses && len(body) > 0 && len(body) == len(check.body) && &body[0] == &check.body[0] {
		return nil
	}
	got, ok := chatWireImages(body, responses, len(check.expected))
	if ok && len(got) == len(check.expected) {
		match := true
		for i, want := range check.expected {
			if want.url != got[i].url || (want.detail != "" && got[i].detail != want.detail) {
				match = false
				break
			}
		}
		if match {
			return nil
		}
	}
	return chatImageFailure(c, account, OpenAIImageTransferReason, "", "Image transfer verification failed before sending the request.")
}

// Match the provider-reported counts as observed. Never normalize usage for
// billing. A token total alone, or an absent image usage field, proves nothing.
func knownFrameReply(u *OpenAIUsage) bool {
	switch u.InputTokens {
	case 9900:
		switch u.CacheReadInputTokens {
		case 0, 2176, 5760, 5888, 9088, 9728, 9856:
			return u.OutputTokens == 45 || u.OutputTokens == 48 || u.OutputTokens == 49 || u.OutputTokens == 50
		}
	case 12375:
		switch u.CacheReadInputTokens {
		case 0, 7200, 7360, 12160:
			return u.OutputTokens == 61
		}
	case 20204, 20216:
		switch u.CacheReadInputTokens {
		case 0, 11755, 12016, 18547, 19853:
			return u.OutputTokens == 92 || u.OutputTokens == 98 || u.OutputTokens == 100 || u.OutputTokens == 102
		}
	}
	return false
}

func checkChatImageResponse(c *gin.Context, account *Account, usage *OpenAIUsage, requestID string) *UpstreamFailoverError {
	if usage == nil || !knownFrameReply(usage) {
		return nil
	}
	check := chatCheck(c)
	if check == nil || account == nil || c.Request == nil || c.Writer == nil || c.Writer.Written() || IsResponseCommitted(c) ||
		GetOpsCyberPolicy(c) != nil || GetOpsOpenAISafety(c) != nil || isControlledExperiment(c.Request.Context()) || OpenAIAgentRecoveryNoReplay(c.Request.Context()) {
		return nil
	}
	// Keep the previous, separately configured 9900 failover policy intact.
	// The per-key policy also checks the other known frame-batch variants.
	strict := check.strict && len(check.expected) >= 32
	legacy := check.policy.shortReply && usage.InputTokens == 9900 && usage.CacheReadInputTokens == 9728 && usage.OutputTokens == 49
	if !strict && !legacy {
		return nil
	}
	entry, err := directChatRequest(c, check.body, "standard")
	if err != nil {
		return nil
	}
	req := &entry.request
	if req.Stream || strings.TrimSpace(req.Model) != "gpt-6.3-astra" || len(req.Tools) != 0 || len(req.Functions) != 0 || len(req.WebSearchOptions) != 0 || len(req.FunctionCall) != 0 || len(req.ToolChoice) != 0 {
		return nil
	}
	if strict {
		return chatImageFailure(c, account, OpenAIImageUnverifiedReason, requestID, "Image input could not be verified. Please retry.")
	}
	return chatImageFailure(c, account, OpenAIPrompt9900Reason, requestID, "The image response matched a known anomalous usage pattern.")
}

func chatImageFailure(c *gin.Context, account *Account, reason GatewayFailureReason, requestID, message string) *UpstreamFailoverError {
	action := NextAccountRetry
	ctx := c.Request.Context()
	check := chatCheck(c)
	if (reason == OpenAIImageUnverifiedReason && (check == nil || !check.failover)) || (reason == OpenAIImageTransferReason && check != nil && check.direct) ||
		ctx.Err() != nil || c.Writer.Written() || IsResponseCommitted(c) || isControlledExperiment(ctx) || OpenAIAgentRecoveryNoReplay(ctx) {
		action = NextAccountStop
	}
	status := 0
	if reason == OpenAIPrompt9900Reason || reason == OpenAIImageUnverifiedReason {
		status = http.StatusOK
	}
	appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
		AccountID: account.ID, AccountName: account.Name, Platform: account.Platform,
		UpstreamStatusCode: status, UpstreamRequestID: requestID, Kind: "failover", Reason: string(reason), Message: message,
	})
	// A nil forward result closes this attempt's wallet intent without a debit.
	return &UpstreamFailoverError{
		Stage: GatewayFailureStageRequestCompatibility, Scope: GatewayFailureScopeAccount, Reason: reason,
		NextAccountAction: action, StatusCode: http.StatusBadGateway, ClientStatusCode: http.StatusTooManyRequests, ClientMessage: message,
	}
}
