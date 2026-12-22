package service

import (
	"bytes"
	"context"
	"strings"
	"unsafe"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// OpenAIRequestEnvelope borrows an immutable request body. Replace the
// envelope whenever a rewrite returns a different slice.
type OpenAIRequestEnvelope struct {
	bodyPtr                                                                            *byte
	bodyLen                                                                            int
	InputSpan, MessagesSpan, ToolsSpan, MetadataSpan, ClientMetadataSpan               [2]int
	Model, TrimmedModel, ServiceTierNorm, PromptCacheKey, PreviousResponseID           string
	MetadataUserID, ClientMetadataSessionID, ReasoningEffortField, FlatReasoningEffort string
	OutputConfigEffort, ThinkingType, ExplicitRequestedEffort                          string
	ServiceTierErr                                                                     error
	ModelValid, Stream, StreamValid, StoreIsFalse, MessagesPlainTextOnly               bool
	HasInput, HasMessages, HasTools, HasFunctions, HasReasoning, HasReasoningEffort    bool
	HasOutputConfig, HasServiceTier, HasPromptCacheKey, HasPreviousResponseID          bool
	HasConversation, HasMetadata, HasClientMetadata, HasPersistentReasoning            bool
	policyEfforts                                                                      [3]string
	hasToolEntries, hasResponse, persistentObject, object                              bool
}

func (e *OpenAIRequestEnvelope) MatchesBody(b []byte) bool {
	return e != nil && len(b) == e.bodyLen && len(b) > 0 && unsafe.SliceData(b) == e.bodyPtr
}

func ParseOpenAIRequestEnvelope(body []byte) (*OpenAIRequestEnvelope, bool) {
	if !fastValidJSONBytes(body) {
		return nil, false
	}
	return ParseOpenAIRequestEnvelopeValidated(body), true
}

func envelopeSpan(body []byte, v gjson.Result) [2]int {
	if len(v.Raw) == 0 {
		return [2]int{}
	}
	i := v.Index
	if i < 0 || i > len(body)-len(v.Raw) || &body[i] != unsafe.StringData(v.Raw) {
		i = int(uintptr(unsafe.Pointer(unsafe.StringData(v.Raw))) - uintptr(unsafe.Pointer(unsafe.SliceData(body))))
		if i < 0 || i > len(body)-len(v.Raw) {
			return [2]int{}
		}
	}
	return [2]int{i, i + len(v.Raw)}
}

func envelopeScalar(s string) string {
	return strings.Clone(s)
}

func ParseOpenAIRequestEnvelopeValidated(body []byte) *OpenAIRequestEnvelope {
	root := parseRawJSONView(body)
	base := OpenAIRequestEnvelope{bodyPtr: unsafe.SliceData(body), bodyLen: len(body), StreamValid: true, object: root.IsObject()}
	e := base
	if !e.object {
		return &e
	}
	fields := [...]string{"model", "stream", "service_tier", "prompt_cache_key", "previous_response_id", "input", "messages", "tools", "functions", "metadata", "client_metadata", "reasoning", "reasoning_effort", "output_config", "thinking", "store", "conversation", "response"}
	var seen uint32
	escaped := false
	root.ForEach(func(k, v gjson.Result) bool {
		if strings.Contains(k.Raw, `\u`) {
			escaped = true
			return false
		}
		for i, name := range fields {
			if k.Str != name {
				continue
			}
			bit := uint32(1) << i
			if seen&bit == 0 {
				seen |= bit
				e.readField(body, name, v)
			}
			break
		}
		return true
	})
	if escaped {
		e = base
		for _, name := range fields {
			if v := root.Get(name); v.Exists() {
				e.readField(body, name, v)
			}
		}
	}
	e.ExplicitRequestedEffort = firstNonEmpty(e.ReasoningEffortField, e.FlatReasoningEffort, e.OutputConfigEffort)
	if e.HasInput && e.InputSpan[1] > e.InputSpan[0] {
		if _, latest := latestInputArrayEffort(parseRawJSONView(body[e.InputSpan[0]:e.InputSpan[1]]), nil); latest != "" {
			e.ExplicitRequestedEffort = envelopeScalar(latest)
		}
	} else if !e.HasInput && e.HasMessages && e.MessagesSpan[1] > e.MessagesSpan[0] {
		e.MessagesPlainTextOnly = plainChatMessages(body[e.MessagesSpan[0]:e.MessagesSpan[1]])
	}
	return &e
}

func (e *OpenAIRequestEnvelope) readField(body []byte, name string, v gjson.Result) {
	scalar := func(r gjson.Result) string { return envelopeScalar(strings.TrimSpace(r.String())) }
	switch name {
	case "model":
		e.Model = envelopeScalar(v.Str)
		e.ModelValid = v.Type == gjson.String && e.Model != ""
		e.TrimmedModel = strings.TrimSpace(e.Model)
	case "stream":
		e.Stream = v.Type == gjson.True
		e.StreamValid = e.Stream || v.Type == gjson.False
	case "service_tier":
		e.HasServiceTier = true
		e.ServiceTierNorm, e.ServiceTierErr = ValidateOpenAIServiceTierResult(v)
		e.ServiceTierNorm = envelopeScalar(e.ServiceTierNorm)
	case "prompt_cache_key":
		e.HasPromptCacheKey = true
		e.PromptCacheKey = scalar(v)
	case "previous_response_id":
		e.HasPreviousResponseID = true
		e.PreviousResponseID = scalar(v)
	case "input":
		e.HasInput = true
		e.InputSpan = envelopeSpan(body, v)
	case "messages":
		e.HasMessages = true
		e.MessagesSpan = envelopeSpan(body, v)
	case "tools":
		e.HasTools = true
		e.ToolsSpan = envelopeSpan(body, v)
		e.hasToolEntries = e.hasToolEntries || gjsonArrayHasElements(v)
	case "functions":
		e.HasFunctions = true
		e.hasToolEntries = e.hasToolEntries || gjsonArrayHasElements(v)
	case "metadata":
		e.HasMetadata = true
		e.MetadataSpan = envelopeSpan(body, v)
		e.MetadataUserID = scalar(v.Get("user_id"))
	case "client_metadata":
		e.HasClientMetadata = true
		e.ClientMetadataSpan = envelopeSpan(body, v)
		e.ClientMetadataSessionID = scalar(v.Get("session_id"))
	case "reasoning":
		e.HasReasoning = true
		field := v.Get("effort")
		e.ReasoningEffortField = scalar(field)
		if field.Type == gjson.String {
			e.policyEfforts[0] = e.ReasoningEffortField
		}
		p := v.Get("experimental.persistent")
		e.HasPersistentReasoning = p.Exists()
		e.persistentObject = p.IsObject()
	case "reasoning_effort":
		e.HasReasoningEffort = true
		field := v
		e.FlatReasoningEffort = scalar(field)
		if field.Type == gjson.String {
			e.policyEfforts[1] = e.FlatReasoningEffort
		}
	case "output_config":
		e.HasOutputConfig = true
		field := v.Get("effort")
		e.OutputConfigEffort = scalar(field)
		if field.Type == gjson.String {
			e.policyEfforts[2] = e.OutputConfigEffort
		}
	case "thinking":
		e.ThinkingType = scalar(v.Get("type"))
	case "store":
		e.StoreIsFalse = v.Type == gjson.False
	case "conversation":
		e.HasConversation = true
	case "response":
		e.hasResponse = true
	}
}

// Jump to candidate closing quotes using the optimized byte search. Only
// count backslashes immediately preceding a quote.
func scanJSONStringEnd(b []byte, i int) int {
	for i++; i < len(b); i++ {
		n := bytes.IndexByte(b[i:], '"')
		if n < 0 {
			return len(b)
		}
		i += n
		j := i
		for j > 0 && b[j-1] == '\\' {
			j--
		}
		if (i-j)%2 == 0 {
			return i + 1
		}
	}
	return len(b)
}

// Only flat message objects qualify. Unknown nested data or escaped keys
// go through the full media classifier.
func plainChatMessages(b []byte) bool {
	if len(b) < 2 || b[0] != '[' {
		return false
	}
	inMessage, content := false, false
	for i := 1; i < len(b); {
		switch b[i] {
		case '{':
			if inMessage {
				return false
			}
			inMessage = true
			content = false
		case '}':
			if !content {
				return false
			}
			inMessage = false
		case '[':
			return false
		case '"':
			if !inMessage {
				return false
			}
			end := scanJSONStringEnd(b, i)
			j := end
			for j < len(b) && b[j] <= ' ' {
				j++
			}
			if j < len(b) && b[j] == ':' {
				key := b[i+1 : end-1]
				if bytes.IndexByte(key, '\\') >= 0 {
					return false
				}
				switch string(key) {
				case "audio", "image_url", "type", "output":
					return false
				case "content":
					j++
					for j < len(b) && b[j] <= ' ' {
						j++
					}
					if j >= len(b) || (b[j] != '"' && b[j] != 'n') {
						return false
					}
					content = true
				}
			}
			i = end
			continue
		default:
			if !inMessage && b[i] > ' ' && b[i] != ',' && b[i] != ']' {
				return false
			}
		}
		i++
	}
	return !inMessage
}

type openAIEnvelopeKey struct{}

func WithOpenAIRequestEnvelope(ctx context.Context, e *OpenAIRequestEnvelope) context.Context {
	return context.WithValue(ctx, openAIEnvelopeKey{}, e)
}
func OpenAIRequestEnvelopeFor(ctx context.Context, body []byte) *OpenAIRequestEnvelope {
	if ctx != nil {
		if e, _ := ctx.Value(openAIEnvelopeKey{}).(*OpenAIRequestEnvelope); e.MatchesBody(body) {
			return e
		}
	}
	return nil
}

const envelopeGinKey = "openai_request_envelope"

func SetOpenAIRequestEnvelope(c *gin.Context, e *OpenAIRequestEnvelope) {
	c.Set(envelopeGinKey, e)
	if c.Request != nil {
		c.Request = c.Request.WithContext(WithOpenAIRequestEnvelope(c.Request.Context(), e))
	}
}
func OpenAIRequestEnvelopeFromGin(c *gin.Context, body []byte) *OpenAIRequestEnvelope {
	if c == nil {
		return nil
	}
	v, _ := c.Get(envelopeGinKey)
	e, _ := v.(*OpenAIRequestEnvelope)
	if e.MatchesBody(body) {
		return e
	}
	if c.Request != nil {
		return OpenAIRequestEnvelopeFor(c.Request.Context(), body)
	}
	return nil
}

type envelopeJSONCursor []byte

func fastValidJSONBytes(body []byte) bool {
	p := envelopeJSONCursor(body)
	return p.value(0) && skipOpenAIWSJSONSpace(p, 0) == len(p)
}

func (p *envelopeJSONCursor) take(c byte) bool {
	*p = (*p)[skipOpenAIWSJSONSpace(*p, 0):]
	if len(*p) == 0 || (*p)[0] != c {
		return false
	}
	*p = (*p)[1:]
	return true
}

func (p *envelopeJSONCursor) value(depth int) bool {
	var end byte
	switch {
	case p.take('"'):
		return p.stringBody()
	case p.take('{'):
		end = '}'
	case p.take('['):
		end = ']'
	default:
		// Only delegate unquoted scalars so gjson cannot recurse.
		n := 0
		for n < len(*p) && !isCanonicalJSONDelimiter((*p)[n]) {
			n++
		}
		token := (*p)[:n]
		*p = (*p)[n:]
		return n > 0 && strings.ContainsRune("-0123456789tfn", rune(token[0])) && gjson.ValidBytes(token)
	}
	// Match encoding/json's maxNestingDepth of 10,000 to guard against stack exhaustion.
	if depth >= 10000 {
		return false
	}
	for first := true; !p.take(end); first = false {
		if !first && !p.take(',') {
			return false
		}
		if end == '}' && !(p.take('"') && p.stringBody() && p.take(':')) {
			return false
		}
		if !p.value(depth + 1) {
			return false
		}
	}
	return true
}

func (p *envelopeJSONCursor) stringBody() bool {
	for b := *p; len(b) > 0; {
		b = b[openAIResponsesJSONPlainStringRun(b):]
		if len(b) == 0 {
			return false
		}
		switch c := b[0]; {
		case c == '"':
			*p = b[1:]
			return true
		case c == '\\' && len(b) >= 2 && strings.ContainsRune(`"\/bfnrt`, rune(b[1])):
			b = b[2:]
		case c == '\\' && len(b) >= 6 && b[1] == 'u':
			if _, ok := parseJSONHex4(b[2:6]); !ok {
				return false
			}
			b = b[6:]
		default:
			return false
		}
	}
	return false
}
