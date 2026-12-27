package apicompat

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/pkg/jsonspan"
)

// extractRawJSONStringLiteral returns a view of a single JSON string token.
// Leave Unicode escape normalization and invalid UTF-8 replacement to encoding/json.
func extractRawJSONStringLiteral(raw json.RawMessage) (json.RawMessage, bool) {
	trimmed := bytes.Trim(raw, " \t\r\n")
	if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
		return nil, false
	}
	for s := trimmed[1 : len(trimmed)-1]; len(s) > 0; {
		s = s[jsonspan.Plain(s):]
		if len(s) == 0 {
			break
		}
		switch c := s[0]; {
		case c < 0x20 || c == '"':
			return nil, false
		case c == '\\':
			if len(s) < 2 {
				return nil, false
			}
			switch s[1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				s = s[2:]
			default:
				return nil, false
			}
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRune(s)
			if r == utf8.RuneError && size == 1 {
				return nil, false
			}
			s = s[size:]
		default:
			s = s[1:]
		}
	}
	return trimmed, true
}

func isPlainChatRole(role string) bool {
	return role == "system" || role == "developer" || role == "user"
}
