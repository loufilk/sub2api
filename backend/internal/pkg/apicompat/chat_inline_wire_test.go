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
		{`{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,abcd","detail":"high"}}`, true},
		{`{"type":"image_url","image_url":{"detail":"","url":"https://img.invalid/a"}}`, true},
		{`{"type":"image_url","image_url":{"detail":"x<&>\"y","url":"https://img.invalid/a"}}`, true},
		{`{"type":"image_url","image_url":{"detail":"\u0068igh","url":"https://img.invalid/a"}}`, false},
		{`{"type":"image_url","image_url":{"detail":null,"url":"https://img.invalid/a"}}`, false},
		{`{"type":"image_url","image_url":{"url":"a","detail":"low","detail":"high"}}`, false},
		{`{"type":"image_url","image_url":{"url":"a","detail":"low"},"prompt_cache_breakpoint":{"mode":"explicit"}}`, false},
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

func TestChatToResponsesImageDetailPerPart(t *testing.T) {
	// Compare against an explicit Responses payload. Equivalence between
	// the two encoders alone cannot catch a field omitted by both.
	const in = `[
		{"type":"text","text":"Describe each frame."},
		{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,YWJj","detail":"high"}},
		{"image_url":{"detail":"low","url":"https://img.invalid/b?a=1&b=2"},"type":"image_url"},
		{"type":"image_url","image_url":{"url":"https://img.invalid/c"}},
		{"type":"image_url","image_url":{"url":"https://img.invalid/d","detail":"auto"}},
		{"type":"image_url","image_url":{"url":"https://img.invalid/e","detail":"original"}},
		{"type":"text","text":"end"}
	]`
	const want = `[
		{"type":"input_text","text":"Describe each frame."},
		{"type":"input_image","image_url":"data:image/jpeg;base64,YWJj","detail":"high"},
		{"type":"input_image","image_url":"https://img.invalid/b?a=1&b=2","detail":"low"},
		{"type":"input_image","image_url":"https://img.invalid/c"},
		{"type":"input_image","image_url":"https://img.invalid/d","detail":"auto"},
		{"type":"input_image","image_url":"https://img.invalid/e","detail":"original"},
		{"type":"input_text","text":"end"}
	]`
	for _, role := range []string{"user", "developer", "system"} {
		t.Run(role, func(t *testing.T) {
			msg := ChatMessage{Role: role, Content: json.RawMessage(in)}
			buf, ok := appendPlainChatMessage(nil, msg)
			require.True(t, ok)
			expected := `{"type":"message","role":"` + role + `","content":` + want + `}`
			require.JSONEq(t, expected, string(buf))
			typed, err := referenceChatInput([]ChatMessage{msg}, false)
			require.NoError(t, err)
			require.JSONEq(t, "["+expected+"]", string(typed))
			req, err := ChatCompletionsToResponses(&ChatCompletionsRequest{Model: "gpt-6.3-astra", Messages: []ChatMessage{msg}})
			require.NoError(t, err)
			require.JSONEq(t, "["+expected+"]", string(req.Input))
			require.Equal(t, in, string(msg.Content))
		})
	}
}

func TestChatToResponsesImageDetailFallback(t *testing.T) {
	const raw = `[{"type":"image_url","prompt_cache_breakpoint":{"mode":"explicit"},"image_url":{"detail":"\u0068igh","url":"https:\/\/img.invalid\/frame"}}]`
	msg := ChatMessage{Role: "user", Content: json.RawMessage(raw)}
	_, fast := appendPlainChatMessage(nil, msg)
	require.False(t, fast)
	got, err := AppendChatMessagesResponsesInputJSON(nil, []ChatMessage{msg}, false, true)
	require.NoError(t, err)
	require.JSONEq(t, `[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"https://img.invalid/frame","detail":"high","prompt_cache_breakpoint":{"mode":"explicit"}}]}]`, string(got))
}
