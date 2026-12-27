package handler

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestChatReservationMaxOutputMatchesFullReader(t *testing.T) {
	for _, fields := range []string{
		`"max_completion_tokens":128,"max_tokens":1,"max_output_tokens":7`,
		`"max_tokens":-1,"max_completion_tokens":1.9,"max_output_tokens":64`,
		`"max_tokens":"12","max_completion_tokens":true,"max_output_tokens":3e2`,
		`"max_tokens":0,"max_output_tokens":999999999999999999999`,
		`"max\u005ftokens":9`, `"generation_config":{"max_output_tokens":5}`,
		`"generationConfig":{"maxOutputTokens":33}`, `"max_tokens":2,"max_tokens":80`,
		`"temperature":0.2`,
	} {
		b := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":"max_tokens"}],` + fields + `}`)
		e, ok := service.ParseOpenAIRequestEnvelope(b)
		require.True(t, ok, fields)
		if n, indexed := e.ChatMaxOutputTokens(); indexed {
			require.Equal(t, requestMaxOutputTokens(b), n, fields)
		}
	}
}
