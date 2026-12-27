package apicompat

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/pkg/jsonspan"
)

// chatTextToken accepts one string prefix only when decoding and re-marshaling
// would preserve the bytes inside it (apart from raw HTML characters). We never
// copy arbitrary JSON into the wire format. Fall back for noncanonical escapes,
// malformed text and surrogate pairs so encoding/json remains authoritative.
func chatTextToken(src []byte) (token []byte, html bool) {
	if len(src) < 2 || src[0] != '"' {
		return nil, false
	}
	for i := 1; i < len(src); i++ {
		if src[i] < utf8.RuneSelf && len(src)-i >= 16 {
			if html {
				i += jsonspan.Plain(src[i:])
			} else {
				i += jsonspan.Encoded(src[i:])
			}
			if i == len(src) {
				break
			}
		}
		switch c := src[i]; c {
		case '"':
			return src[:i+1], html
		case '<', '>', '&':
			html = true
		case '\\':
			i++
			if i >= len(src) {
				return nil, false
			}
			switch src[i] {
			case '"', '\\', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if i+4 >= len(src) {
					return nil, false
				}
				switch string(src[i+1 : i+5]) {
				case "003c", "003e", "0026", "2028", "2029":
					i += 4
				default:
					return nil, false
				}
			default:
				return nil, false
			}
		default:
			if c < 0x20 {
				return nil, false
			}
			if c >= utf8.RuneSelf {
				r, size := utf8.DecodeRune(src[i:])
				if size == 1 {
					return nil, false
				}
				html = html || r == 0x2028 || r == 0x2029
				i += size - 1
			}
		}
	}
	return nil, false
}

func appendChatTextToken(dst, token []byte, html bool) []byte {
	if !html {
		return append(dst, token...)
	}
	// Preserve the same escaping as json.Marshal, even on raw HTML in code.
	b := bytes.NewBuffer(dst)
	json.HTMLEscape(b, token)
	return b.Bytes()
}

func trimChatSpace(v []byte) []byte { return bytes.TrimLeft(v, " \t\r\n") }

// A complete, unescaped URL can be borrowed. Omit detail just like the
// typed bridge. Anything requiring normalization stays on the typed path.
func plainChatImage(raw []byte) (token []byte, html bool, rest []byte) {
	if len(raw) == 0 || raw[0] != '{' {
		return nil, false, nil
	}
	raw = trimChatSpace(raw[1:])
	detail := false
	for i := 0; i < 2; i++ {
		key, _ := chatTextToken(raw)
		if key == nil {
			return nil, false, nil
		}
		raw = trimChatSpace(raw[len(key):])
		if len(raw) == 0 || raw[0] != ':' {
			return nil, false, nil
		}
		raw = trimChatSpace(raw[1:])
		v, h := chatTextToken(raw)
		if v == nil {
			return nil, false, nil
		}
		switch string(key) {
		case "\"url\"":
			if token != nil || len(v) <= 2 || bytes.IndexByte(v, '\\') >= 0 {
				return nil, false, nil
			}
			if isEmptyBase64DataURI(v[1 : len(v)-1]) {
				return nil, false, nil
			}
			token, html = v, h
		case "\"detail\"":
			if detail {
				return nil, false, nil
			}
			detail = true
		default:
			return nil, false, nil
		}
		raw = trimChatSpace(raw[len(v):])
		if len(raw) == 0 {
			return nil, false, nil
		}
		if raw[0] == '}' {
			return token, html, trimChatSpace(raw[1:])
		}
		if raw[0] != ',' {
			return nil, false, nil
		}
		raw = trimChatSpace(raw[1:])
	}
	return nil, false, nil
}

// The discriminator and payload must agree. Unknown, duplicate or extra
// members (including cache directives) require the full typed converter.
func plainChatPart(raw []byte, allowImage bool) (token []byte, html, image bool, rest []byte) {
	if len(raw) == 0 || raw[0] != '{' {
		return
	}
	raw = trimChatSpace(raw[1:])
	kind := ""
	for i := 0; i < 2; i++ {
		k, _ := chatTextToken(raw)
		if k == nil {
			return
		}
		raw = trimChatSpace(raw[len(k):])
		if len(raw) == 0 || raw[0] != ':' {
			return
		}
		raw = trimChatSpace(raw[1:])
		switch string(k) {
		case "\"type\"":
			if kind != "" {
				return
			}
			if bytes.HasPrefix(raw, []byte("\"text\"")) {
				kind = "text"
				raw = raw[6:]
			} else if allowImage && bytes.HasPrefix(raw, []byte("\"image_url\"")) {
				kind = "image_url"
				raw = raw[11:]
			} else {
				return
			}
		case "\"text\"":
			if token != nil {
				return
			}
			token, html = chatTextToken(raw)
			if len(token) <= 2 {
				return
			}
			raw = raw[len(token):]
		case "\"image_url\"":
			if !allowImage || token != nil {
				return
			}
			image = true
			token, html, raw = plainChatImage(raw)
			if token == nil {
				return
			}
		default:
			return
		}
		raw = trimChatSpace(raw)
		if len(raw) == 0 || (i == 0 && raw[0] != ',') || (i == 1 && raw[0] != '}') {
			return
		}
		raw = trimChatSpace(raw[1:])
	}
	if kind != "" && token != nil && image == (kind == "image_url") {
		rest = raw
	}
	return
}

// appendPlainChatMessage writes only the common shapes. On false the caller
// discards the partial output and marshals the full original message.
func appendPlainChatMessage(dst []byte, m ChatMessage) ([]byte, bool) {
	if m.Role != "user" && m.Role != "system" && m.Role != "developer" && m.Role != "assistant" {
		return nil, false
	}
	assistant := m.Role == "assistant"
	if assistant && (m.ReasoningContent != "" || len(m.ToolCalls) != 0 || m.FunctionCall != nil) {
		return nil, false
	}
	raw := trimChatSpace(m.Content)
	if len(raw) < 2 {
		return nil, false
	}
	dst = append(dst, "{\"type\":\"message\",\"role\":\""...)
	dst = append(dst, m.Role...)
	dst = append(dst, "\",\"content\":"...)
	if assistant {
		dst = append(dst, "[{\"type\":\"output_text\",\"text\":"...)
	}
	switch raw[0] {
	case '"':
		token, html := chatTextToken(raw)
		if token == nil || len(trimChatSpace(raw[len(token):])) != 0 || (assistant && len(token) == 2) {
			return nil, false
		}
		dst = appendChatTextToken(dst, token, html)
	case '[':
		if !assistant {
			dst = append(dst, '[')
		}
		raw = trimChatSpace(raw[1:])
		for count := 0; ; count++ {
			tok, html, image, next := plainChatPart(raw, !assistant)
			if tok == nil || len(next) == 0 {
				return nil, false
			}
			if assistant {
				// The typed conversion concatenates output text without a separator.
				if count > 0 {
					dst = dst[:len(dst)-1]
					tok = tok[1:]
				}
				dst = appendChatTextToken(dst, tok, html)
			} else {
				if count > 0 {
					dst = append(dst, ',')
				}
				if image {
					dst = append(dst, "{\"type\":\"input_image\",\"image_url\":"...)
				} else {
					dst = append(dst, "{\"type\":\"input_text\",\"text\":"...)
				}
				dst = appendChatTextToken(dst, tok, html)
				dst = append(dst, '}')
			}
			if next[0] == ']' && len(trimChatSpace(next[1:])) == 0 {
				break
			}
			if next[0] != ',' {
				return nil, false
			}
			raw = trimChatSpace(next[1:])
		}
		if !assistant {
			dst = append(dst, ']')
		}
	default:
		return nil, false
	}
	if assistant {
		dst = append(dst, '}', ']')
	}
	return append(dst, '}'), true
}
