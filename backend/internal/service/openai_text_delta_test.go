//go:build unit

package service

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func checkSimpleTextDelta(t *testing.T, raw string) bool {
	t.Helper()
	var fast, ref apicompat.ResponsesStreamEvent
	b := []byte(raw)
	index, ok := simpleTextDelta(b, &fast)
	if !ok {
		require.Equal(t, apicompat.ResponsesStreamEvent{}, fast)
		return false
	}
	require.NoError(t, json.Unmarshal(b, &ref))
	require.Equal(t, ref, fast)
	require.Equal(t, gjson.Get(raw, "output_index").Exists(), index.Exists())
	require.EqualValues(t, ref.OutputIndex, index.Int())
	require.Equal(t, "response.output_text.delta", ref.Type)
	require.Nil(t, ref.Usage)
	require.Nil(t, ref.Response)
	return true
}

func TestSimpleTextDelta(t *testing.T) {
	const base = `{"type":"response.output_text.delta","delta":"ok"`
	var regular, fast openAICompatOutputSlots
	for _, raw := range []string{
		base + "}", base + `,"output_index":0,"item_id":"abc"}`,
		` {"output_index":1,"content_index":2,"item_id":"a","sequence_number":12,"delta":"一次\n测试","type":"response.output_text.delta","obfuscation":"x","logprobs":[]} `,
		`{"delta":"\\\"","type":"response.output_text.delta","item_id":"a","output_index":1}`,
		`{"type":"response.output_text.delta","delta":"","output_index":1}`,
	} {
		require.True(t, checkSimpleTextDelta(t, raw))
		b := []byte(raw)
		regular.Observe(b)
		var e apicompat.ResponsesStreamEvent
		index, _ := simpleTextDelta(b, &e)
		if e.Delta != "" {
			fast.slotForIndex(index, false, "message", e.ItemID, "", false, true).text.write(int64(e.ContentIndex), e.Delta)
		}
	}
	require.Len(t, fast.slots, len(regular.slots))
	for i, want := range regular.slots {
		got := fast.slots[i]
		require.Equal(t, want.indexed, got.indexed)
		require.Equal(t, want.index, got.index)
		require.Equal(t, want.id, got.id)
		for j := range 3 {
			require.Equal(t, want.text.at(int64(j)), got.text.at(int64(j)))
		}
	}
	for _, suffix := range []string{
		`,"usage":{"input_tokens":12}}`, `,"response":{"usage":{}}}`, `,"model":"x"}`,
		`,"item":{"type":"function_call"}}`, `,"error":{"code":"denied"}}`, `,"refusal":"no"}`,
		`,"delta":"duplicate"}`, `,"type":"response.completed"}`, `,"Type":"error"}`, `,"d\u0065lta":"x"}`,
		`,"output_index":-1}`, `,"output_index":0.1}`, `,"output_index":"0"}`, `,"sequence_number":2147483648}`,
		`,"content_index":null}`, `,"item_id":true}`, `,"foo":1}`, `,"logprobs":[1]}`,
		`,}`, `}{}`, "}\u00a0", strings.Repeat(" ", 1<<17) + "}",
	} {
		require.False(t, checkSimpleTextDelta(t, base+suffix), suffix)
	}
}

func FuzzSimpleTextDelta(f *testing.F) {
	f.Add(`{"type":"response.output_text.delta","delta":"ok","item_id":"id","content_index":0,"output_index":0,"sequence_number":10}`)
	f.Add(`{"type":"response.output_text.delta","delta":"a\nb","usage":{"output_tokens":3}}`)
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) < 8192 {
			checkSimpleTextDelta(t, s)
			checkSimpleTextDelta(t, `{"type":"response.output_text.delta","delta":`+s+"}")
		}
	})
}
