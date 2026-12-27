//go:build unit

package apicompat

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInlineChatPartMatchesReference(t *testing.T) {
	for _, item := range []struct {
		part string
		fast bool
	}{
		{`{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,abcd"}}`, true},
		{`{ "image_url": {"detail":"auto","url":"https://example.invalid/a?x=1&y=2"}, "type": "image_url" }`, true},
		{`{"type":"image_url","image_url":{"url":"data:image/png;base64,` + strings.Repeat("YWJj", 1<<18) + `","detail":"low"}}`, true},
		{`{"type":"image_url","image_url":{"url":"data:image/png;base64,  "}}`, false},
		{`{"type":"image_url","image_url":{"url":""}}`, false},
		{`{"type":"image_url","image_url":{"url":"a","url":"b"}}`, false},
		{`{"type":"image_url","image_url":{"url":"a","detail":42}}`, false},
		{`{"type":"image_url","image_url":{"url":"a","detail":"a","detail":"b"}}`, false},
		{`{"type":"image_url","image_url":{"url":"\u0061"}}`, false},
		{`{"type":"image_url","image_url":{"url":"x"},"cache_control":{"type":"ephemeral"}}`, false},
		{`{"type":"text","image_url":{"url":"x"}}`, false},
		{`{"type":"image_url","text":"not-an-image"}`, false},
		{`{"type":"image_url","image_url":null}`, false},
		{`{"type":"image_url","image_url":{"url":"x",}}`, false},
	} {
		for _, role := range []string{"user", "assistant", "system", "developer"} {
			msg := ChatMessage{Role: role, Content: json.RawMessage(`[{"type":"text","text":"你好"},` + item.part + `,{"text":"ok","type":"text"}]`)}
			original := bytes.Clone(msg.Content)
			_, fast := appendPlainChatMessage(nil, msg)
			require.Equal(t, item.fast && role != "assistant", fast)
			for _, bridge := range []bool{false, true} {
				want, refErr := referenceChatInput([]ChatMessage{msg}, bridge)
				got, err := AppendChatMessagesResponsesInputJSON([]byte("prefix"), []ChatMessage{msg}, bridge, true)
				require.Equal(t, refErr == nil, err == nil)
				if refErr == nil {
					require.True(t, bytes.Equal(want, got[6:]), role+" converted bytes differ")
				}
			}
			require.True(t, bytes.Equal(original, msg.Content))
		}
	}
}
