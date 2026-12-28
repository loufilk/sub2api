package handler

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestParseOpenAIResponsesIngressFields(t *testing.T) {
	body := []byte(`{
		"model": "gpt-6.2-astra",
		"stream": true,
		"service_tier": "fast",
		"previous_response_id": " resp_abc ",
		"reasoning": {"effort": " medium "},
		"reasoning_effort": " high ",
		"output_config": {"effort": " low "}
	}`)
	fields := service.ParseOpenAIRequestEnvelopeValidated(body)
	require.True(t, fields.ModelValid)
	require.Equal(t, "gpt-6.2-astra", fields.Model)
	require.True(t, fields.StreamValid)
	require.True(t, fields.Stream)
	require.Equal(t, "resp_abc", fields.PreviousResponseID)
	require.Equal(t, "medium", fields.ReasoningEffortField)
	require.Equal(t, "high", fields.FlatReasoningEffort)
	require.Equal(t, "low", fields.OutputConfigEffort)

	require.NoError(t, fields.ServiceTierErr)
	require.Equal(t, "priority", fields.ServiceTierNorm)

	// Invalid stream type.
	badStream := service.ParseOpenAIRequestEnvelopeValidated([]byte(`{"model":"gpt-6.2-astra","stream":"true"}`))
	require.True(t, badStream.ModelValid)
	require.False(t, badStream.StreamValid)

	// Missing/non-string model.
	missingModel := service.ParseOpenAIRequestEnvelopeValidated([]byte(`{"stream":false}`))
	require.False(t, missingModel.ModelValid)
	require.True(t, missingModel.StreamValid)
	require.False(t, missingModel.Stream)

	// Escaped keys.
	escaped := service.ParseOpenAIRequestEnvelopeValidated([]byte(`{"\u006dodel":"gpt-6.2-astra","\u0073tream":true,"service_tier":"invalid"}`))
	require.True(t, escaped.ModelValid)
	require.Equal(t, "gpt-6.2-astra", escaped.Model)
	require.True(t, escaped.StreamValid)
	require.True(t, escaped.Stream)
	require.Error(t, escaped.ServiceTierErr)

	// Non-object root.
	arr := service.ParseOpenAIRequestEnvelopeValidated([]byte(`[{"model":"x"}]`))
	require.False(t, arr.ModelValid)
	require.True(t, arr.StreamValid)

	// Duplicate parent keys keep scanning until nested effort exists.
	dupParent := service.ParseOpenAIRequestEnvelopeValidated([]byte(`{"model":"gpt-6.2-astra","reasoning":{},"reasoning":{"effort":"xhigh"},"output_config":null,"output_config":{"effort":"low"}}`))
	require.Equal(t, "xhigh", dupParent.ReasoningEffortField)
	require.Equal(t, "low", dupParent.OutputConfigEffort)
}

func TestRequestMaxOutputTokensSinglePassPriority(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
	}{
		{
			name: "max_tokens wins even when last",
			body: `{"generation_config":{"max_output_tokens":50},"generationConfig":{"maxOutputTokens":40},"max_output_tokens":30,"max_completion_tokens":20,"max_tokens":10}`,
			want: 10,
		},
		{
			name: "max_completion_tokens wins when max_tokens absent or non-positive",
			body: `{"max_tokens":0,"max_output_tokens":30,"max_completion_tokens":20}`,
			want: 20,
		},
		{
			name: "max_output_tokens wins over generationConfig",
			body: `{"generationConfig":{"maxOutputTokens":40},"max_output_tokens":30}`,
			want: 30,
		},
		{
			name: "generationConfig camelCase wins over snake_case",
			body: `{"generation_config":{"max_output_tokens":50},"generationConfig":{"maxOutputTokens":40}}`,
			want: 40,
		},
		{
			name: "generation_config snake_case fallback",
			body: `{"generation_config":{"max_output_tokens":50}}`,
			want: 50,
		},
		{
			name: "absent or non-object returns zero",
			body: `[{"max_tokens":10}]`,
			want: 0,
		},
		{
			name: "duplicate parent keys keep scanning for nested maxOutputTokens",
			body: `{"generationConfig":null,"generationConfig":{"maxOutputTokens":40},"generation_config":{"max_output_tokens":50}}`,
			want: 40,
		},
		{
			name: "duplicate snake_case parent keys keep scanning for nested max_output_tokens",
			body: `{"generation_config":{},"generation_config":{"max_output_tokens":55}}`,
			want: 55,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, requestMaxOutputTokens([]byte(tc.body)))
		})
	}
}
