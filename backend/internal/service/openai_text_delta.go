package service

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/tidwall/gjson"
)

// A simple text delta carries no model, usage, safety event, tool or other
// side-band data. Accept only an entire validated object with known, unique
// fields. All extensions (including progressive usage) use the full reader.
// Missing output_index must remain distinct from explicit zero for slot repair.
func simpleTextDelta(payload []byte, event *apicompat.ResponsesStreamEvent) (gjson.Result, bool) {
	const kind = "response.output_text.delta"
	if len(payload) > 64<<10 {
		return gjson.Result{}, false
	}
	raw := strings.Trim(openAIWSPayloadStringView(payload), " \r\t\n")
	if len(raw) == 0 || raw[0] != '{' || !strings.Contains(raw, kind) || strings.Contains(raw, `\u`) || !utf8.ValidString(raw) || !gjson.Valid(raw) {
		return gjson.Result{}, false
	}
	var e apicompat.ResponsesStreamEvent
	var index gjson.Result
	var seen uint8
	ok := true
	gjson.Parse(raw).ForEach(func(k, v gjson.Result) bool {
		var field uint8
		switch k.Raw {
		case `"type"`:
			field = 1
			ok = v.Str == kind
			e.Type = kind
		case `"delta"`:
			field = 2
			ok = v.Type == gjson.String
			e.Delta = v.Str
		case `"item_id"`:
			field = 4
			ok = v.Type == gjson.String
			e.ItemID = v.Str
		case `"content_index"`, `"output_index"`, `"sequence_number"`:
			n, err := strconv.Atoi(v.Raw)
			ok = err == nil && n >= 0 && n <= 1<<31-1
			switch k.Str {
			case "content_index":
				field = 8
				e.ContentIndex = n
			case "output_index":
				field = 16
				e.OutputIndex = n
				index = v
			case "sequence_number":
				field = 32
				e.SequenceNumber = n
			}
		case `"obfuscation"`:
			field = 64
			ok = v.Type == gjson.String
		case `"logprobs"`:
			field = 128
			ok = v.Raw == "[]"
		default:
			ok = false
		}
		ok = ok && seen&field == 0
		seen |= field
		return ok
	})
	if !ok || seen&3 != 3 {
		return gjson.Result{}, false
	}
	*event = e
	return index, true
}
