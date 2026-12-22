package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
)

const compatPromptCacheKeyPrefix = "compat_cc_"

func shouldAutoInjectPromptCacheKeyForCompat(model string) bool {
	trimmed := strings.TrimSpace(strings.ToLower(model))
	canonical := canonicalizeOpenAIModelAliasSpelling(trimmed)
	// GPT-6 Sol/Luna, GPT-6.1 Sol/Terra, GPT-6.2, and GPT-6.3 share the supported Responses cache identity contract.
	if openai.GPT63ModelID(canonical) != "" || openai.GPT62ModelID(canonical) != "" || canonical == "gpt-6" || canonical == "gpt-6-astra" || openai.IsGPT6SolOrLunaModelSpelling(canonical) || openai.IsGPT61SolModelSpelling(canonical) || openai.IsGPT61TerraModelSpelling(canonical) {
		return true
	}
	// 仅对 Responses 兼容路径支持的 GPT-5 族开启自动注入，避免 normalizeCodexModel
	// 的默认兜底把任意模型（如 gpt-4o、claude-*）误判为 gpt-5.4。
	if !strings.Contains(trimmed, "gpt-5") && !strings.Contains(trimmed, "codex") {
		return false
	}
	normalized := strings.TrimSpace(strings.ToLower(normalizeCodexModel(trimmed)))
	return strings.HasPrefix(normalized, "gpt-5") || strings.Contains(normalized, "codex")
}
func deriveCompatPromptCacheKey(req *apicompat.ChatCompletionsRequest, mappedModel string) string {
	if req == nil {
		return ""
	}
	h := sha256.New()
	writeStringNoCopy(h, "model=")
	writeStringNoCopy(h, compatSeedModel(req, mappedModel))
	if req.ReasoningEffort != "" {
		writeStringNoCopy(h, "|reasoning_effort=")
		writeStringNoCopy(h, strings.TrimSpace(req.ReasoningEffort))
	}
	valid := true
	writeJSON := func(label string, raw []byte) {
		if !valid {
			return
		}
		writeStringNoCopy(h, label)
		v := bytes.Trim(raw, " \t\r\n")
		if plainCompatSeedString(v) {
			h.Write(v)
			return
		}
		valid = writeCanonicalSeedJSON(h, unsafe.String(unsafe.SliceData(raw), len(raw)))
	}
	if len(req.ToolChoice) > 0 {
		writeJSON("|tool_choice=", req.ToolChoice)
	}
	if len(req.Tools) > 0 {
		if raw, err := json.Marshal(req.Tools); err == nil {
			writeJSON("|tools=", raw)
		}
	}
	if len(req.Functions) > 0 {
		if raw, err := json.Marshal(req.Functions); err == nil {
			writeJSON("|functions=", raw)
		}
	}
	firstUser := true
	for i := range req.Messages {
		msg := &req.Messages[i]
		switch strings.TrimSpace(msg.Role) {
		case "system":
			writeJSON("|system=", msg.Content)
		case "user":
			if firstUser {
				writeJSON("|first_user=", msg.Content)
				firstUser = false
			}
		}
	}
	if !valid {
		// Canonicalization may have written a partial value before declining
		// duplicate keys or excessive nesting. Restart with the legacy codec.
		return deriveCompatPromptCacheKeyWithSeeds(req, mappedModel, compatBodySeedParts(req))
	}
	var digest [sha256.Size]byte
	var encoded [sha256.Size * 2]byte
	h.Sum(digest[:0])
	hex.Encode(encoded[:], digest[:])
	// BASE_R0 uses hashSensitiveValueForLog, truncated to eight bytes.
	return compatPromptCacheKeyPrefix + string(encoded[:16])
}

func plainCompatSeedString(v []byte) bool {
	return len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' &&
		!bytes.Contains(v, []byte(`\u`)) && !bytes.Contains(v, []byte(`\/`)) &&
		!bytes.ContainsAny(v, "<>&") && !bytes.Contains(v, []byte("\u2028")) &&
		!bytes.Contains(v, []byte("\u2029")) && utf8.Valid(v)
}

func compatSeedModel(req *apicompat.ChatCompletionsRequest, mappedModel string) string {
	normalizedModel := normalizeCodexModel(strings.TrimSpace(mappedModel))
	if normalizedModel == "" {
		normalizedModel = normalizeCodexModel(strings.TrimSpace(req.Model))
	}
	if normalizedModel == "" {
		normalizedModel = strings.TrimSpace(req.Model)
	}

	return normalizedModel
}

func deriveCompatPromptCacheKeyWithSeeds(req *apicompat.ChatCompletionsRequest, mappedModel string, bodyParts []string) string {
	normalizedModel := compatSeedModel(req, mappedModel)
	seedParts := []string{"model=" + normalizedModel}
	seedParts = append(seedParts, bodyParts...)
	return compatPromptCacheKeyPrefix + hashSensitiveValueForLog(strings.Join(seedParts, "|"))
}

func compatBodySeedParts(req *apicompat.ChatCompletionsRequest) []string {
	if req == nil {
		return nil
	}
	seedParts := make([]string, 0, 6)
	if req.ReasoningEffort != "" {
		seedParts = append(seedParts, "reasoning_effort="+strings.TrimSpace(req.ReasoningEffort))
	}
	if len(req.ToolChoice) > 0 {
		seedParts = append(seedParts, "tool_choice="+normalizeCompatSeedJSON(req.ToolChoice))
	}
	if len(req.Tools) > 0 {
		if raw, err := json.Marshal(req.Tools); err == nil {
			seedParts = append(seedParts, "tools="+normalizeCompatSeedJSON(raw))
		}
	}
	if len(req.Functions) > 0 {
		if raw, err := json.Marshal(req.Functions); err == nil {
			seedParts = append(seedParts, "functions="+normalizeCompatSeedJSON(raw))
		}
	}

	firstUserCaptured := false
	for _, msg := range req.Messages {
		switch strings.TrimSpace(msg.Role) {
		case "system":
			seedParts = append(seedParts, "system="+normalizeCompatSeedJSON(msg.Content))
		case "user":
			if !firstUserCaptured {
				seedParts = append(seedParts, "first_user="+normalizeCompatSeedJSON(msg.Content))
				firstUserCaptured = true
			}
		}
	}

	return seedParts
}

func deriveAnthropicCompatPromptCacheKey(req *apicompat.AnthropicRequest, mappedModel string) string {
	if req == nil {
		return ""
	}
	if anchorKey := deriveAnthropicCacheControlPromptCacheKey(req); anchorKey != "" {
		return anchorKey
	}

	normalizedModel := normalizeCodexModel(strings.TrimSpace(mappedModel))
	if normalizedModel == "" {
		normalizedModel = normalizeCodexModel(strings.TrimSpace(req.Model))
	}
	if normalizedModel == "" {
		normalizedModel = strings.TrimSpace(req.Model)
	}

	seedParts := []string{"model=" + normalizedModel}
	if req.OutputConfig != nil && strings.TrimSpace(req.OutputConfig.Effort) != "" {
		seedParts = append(seedParts, "effort="+strings.TrimSpace(req.OutputConfig.Effort))
	}
	if len(req.ToolChoice) > 0 {
		seedParts = append(seedParts, "tool_choice="+normalizeCompatSeedJSON(req.ToolChoice))
	}
	if len(req.Tools) > 0 {
		if raw, err := json.Marshal(req.Tools); err == nil {
			seedParts = append(seedParts, "tools="+normalizeCompatSeedJSON(raw))
		}
	}
	if len(req.System) > 0 {
		seedParts = append(seedParts, "system="+normalizeCompatSeedJSON(req.System))
	}

	firstUserCaptured := false
	for _, msg := range req.Messages {
		if strings.TrimSpace(msg.Role) != "user" || firstUserCaptured {
			continue
		}
		seedParts = append(seedParts, "first_user="+normalizeCompatSeedJSON(msg.Content))
		firstUserCaptured = true
	}

	return compatPromptCacheKeyPrefix + hashSensitiveValueForLog(strings.Join(seedParts, "|"))
}

func deriveAnthropicCacheControlPromptCacheKey(req *apicompat.AnthropicRequest) string {
	if req == nil {
		return ""
	}

	var parts []string
	var systemBlocks []apicompat.AnthropicContentBlock
	if len(req.System) > 0 && json.Unmarshal(req.System, &systemBlocks) == nil {
		for _, block := range systemBlocks {
			if block.Type == "text" &&
				block.CacheControl != nil &&
				strings.TrimSpace(block.CacheControl.Type) == "ephemeral" &&
				strings.TrimSpace(block.Text) != "" {
				parts = append(parts, "system:"+strings.TrimSpace(block.Text))
			}
		}
	}

	firstUserAnchor := ""
	for _, msg := range req.Messages {
		var blocks []apicompat.AnthropicContentBlock
		if len(msg.Content) == 0 || json.Unmarshal(msg.Content, &blocks) != nil {
			continue
		}
		role := strings.TrimSpace(msg.Role)
		for _, block := range blocks {
			if block.Type != "text" ||
				block.CacheControl == nil ||
				strings.TrimSpace(block.CacheControl.Type) != "ephemeral" ||
				strings.TrimSpace(block.Text) == "" {
				continue
			}
			switch role {
			case "user":
				if firstUserAnchor == "" {
					firstUserAnchor = strings.TrimSpace(block.Text)
				}
			case "assistant":
				parts = append(parts, "assistant:"+strings.TrimSpace(block.Text))
			}
		}
	}
	if firstUserAnchor != "" {
		parts = append(parts, "user_anchor:"+firstUserAnchor)
	}
	if len(parts) == 0 {
		return ""
	}
	sum := sha256.Sum256([]byte("anthropic-cache:" + strings.Join(parts, "\n")))
	return fmt.Sprintf("anthropic-cache-%x", sum[:16])
}

func normalizeCompatSeedJSON(v json.RawMessage) string {
	if len(v) == 0 {
		return ""
	}
	// Ordinary JSON strings already match encoding/json output. Handle
	// noncanonical escapes, HTML and line separators with the string codec.
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		if plainCompatSeedString(v) && json.Valid(v) {
			return string(v)
		}
		var str string
		if json.Unmarshal(v, &str) == nil {
			out, _ := json.Marshal(str)
			return string(out)
		}
	}
	var tmp any
	if err := json.Unmarshal(v, &tmp); err != nil {
		return string(v)
	}
	out, err := json.Marshal(tmp)
	if err != nil {
		return string(v)
	}
	return string(out)
}
