//go:build unit

package handler

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type workloadGroups struct{ service.GroupRepository }

func (workloadGroups) GetByIDLite(context.Context, int64) (*service.Group, error) {
	return &service.Group{ID: 1, Platform: service.PlatformOpenAI, Status: service.StatusActive}, nil
}

// Local request path with an in-process Responses upstream and a counting ledger.
// Payloads are synthetic. The fraction of inline image parts is a scenario,
// not a measurement: the access log records byte lengths but not request bodies.
type workloadUpstream struct {
	service.HTTPUpstream
	calls    atomic.Int64
	validate bool
	oauth    bool
}

const workloadReply = "verified-response"
const workloadSSE = `data: {"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"verified-response"}

data: {"type":"response.completed","response":{"id":"resp_test","object":"response","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"verified-response"}]}],"usage":{"input_tokens":10,"input_tokens_details":{"cached_tokens":0},"output_tokens":2,"total_tokens":12}}}

data: [DONE]

`

func (u *workloadUpstream) Do(req *http.Request, proxy string, _ int64, _ int) (*http.Response, error) {
	req, err := service.BindOpenAIRequestTimezone(req, proxy)
	if err != nil {
		return nil, err
	}
	defer req.Body.Close()
	if !strings.HasSuffix(req.URL.Path, "/responses") || (req.Header.Get("Content-Encoding") == "zstd") != u.oauth {
		return nil, fmt.Errorf("unexpected upstream route or encoding")
	}
	if u.validate {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if u.oauth {
			dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
			if err != nil {
				return nil, err
			}
			body, err = dec.DecodeAll(body, nil)
			dec.Close()
			if err != nil {
				return nil, err
			}
		}
		if !json.Valid(body) || !gjson.GetBytes(body, "input").IsArray() || !gjson.GetBytes(body, "stream").Bool() || !bytes.Contains(body, []byte("end-marker")) {
			return nil, fmt.Errorf("unexpected Responses body")
		}
	} else if n, err := distillDrain(req.Body); err != nil || n == 0 || n != req.ContentLength {
		return nil, fmt.Errorf("incomplete upstream body")
	}
	u.calls.Add(1)
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(workloadSSE))}, nil
}

type workload struct {
	routers  [2]http.Handler
	upstream [2]*workloadUpstream
	servers  [2]*distillReplay
	pool     []distillFixture
	next     atomic.Int64
}

func newWorkload(t testing.TB, parts int, validate bool) *workload {
	gin.SetMode(gin.TestMode)
	w := &workload{}
	for i, kind := range []string{"oauth", "apikey"} {
		d := &distillReplay{distillConfig: distillConfig{account: kind, concurrency: 128, mode: "A"}}
		d.billing.records = make(map[string]int)
		w.servers[i] = d
		w.upstream[i] = &workloadUpstream{oauth: i == 0, validate: validate}
		w.routers[i] = d.routerFor(t, w.upstream[i], true)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	defer encoder.Close()
	rng := rand.New(rand.NewPCG(13, 27))
	for i := range 100 {
		stream := (i*37)%100 < 26
		compressed := (i*37)%100 >= 56
		size := distillSize((i*71+43)%100 + 1)
		if validate {
			size = 4096 + i
		}
		raw := make([]byte, (size*3)/4)
		for j := range raw {
			raw[j] = byte(rng.Uint32())
		}
		data := base64.StdEncoding.EncodeToString(raw)
		content := any(data + " end-marker")
		if (i*59+19)%100 < parts {
			content = []any{map[string]any{"type": "text", "text": "Compare the sample."}, map[string]any{"type": "image_url", "image_url": map[string]string{"url": "data:image/png;base64," + data, "detail": "auto"}}, map[string]string{"type": "text", "text": "end-marker"}}
		}
		model := "gpt-6.3-astra"
		if i%100 >= 96 {
			model = "gpt-6.1-terra"
		} else if i%100 >= 82 {
			model = "gpt-6.2-sol"
		}
		doc := map[string]any{"model": model, "stream": stream, "max_completion_tokens": 4096, "messages": []any{map[string]string{"role": "system", "content": "Use the synthetic data."}, map[string]any{"role": "user", "content": content}}}
		if stream {
			doc["stream_options"] = map[string]bool{"include_usage": true}
		}
		b, err := json.Marshal(doc)
		require.NoError(t, err)
		if compressed {
			b = encoder.EncodeAll(b, nil)
		}
		w.pool = append(w.pool, distillFixture{body: b, stream: stream, compressed: compressed, reply: workloadReply})
	}
	return w
}

func (w *workload) send() error {
	n := w.next.Add(1) - 1
	i := int(n % 100)
	lane := 0
	if (i*41+9)%100 >= 59 {
		lane = 1
	}
	f := w.pool[i]
	id := strconv.FormatInt(n, 10)
	req := httptest.NewRequestWithContext(context.WithValue(context.Background(), ctxkey.ClientRequestID, id), http.MethodPost, distillPath, bytes.NewReader(f.body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fixture-ID", id)
	if f.compressed {
		req.Header.Set("Content-Encoding", "zstd")
	}
	rec := httptest.NewRecorder()
	w.routers[lane].ServeHTTP(rec, req)
	if rec.Code != 200 || !distillValidate(f, rec.Header().Get("Content-Type"), rec.Body.Bytes()) {
		return fmt.Errorf("case=%d lane=%d status=%d response=%.240s", i, lane, rec.Code, rec.Body.String())
	}
	return nil
}

func (w *workload) check(t testing.TB) {
	t.Helper()
	billed := int64(0)
	for i, d := range w.servers {
		d.billing.mu.Lock()
		for _, n := range d.billing.records {
			if n != 1 {
				t.Errorf("receipt repeated %d times", n)
			}
		}
		count := int64(len(d.billing.records))
		d.billing.mu.Unlock()
		require.Equal(t, w.upstream[i].calls.Load(), count)
		billed += count
	}
	require.Equal(t, w.next.Load(), billed)
}

func TestDistillMixedContract(t *testing.T) {
	for _, parts := range []int{0, 100} {
		w := newWorkload(t, parts, true)
		for range w.pool {
			require.NoError(t, w.send())
		}
		w.check(t)
	}
}
func BenchmarkDistillHandler(b *testing.B) {
	for _, parts := range []int{0, 50, 100} {
		b.Run(fmt.Sprintf("parts-%03d", parts), func(b *testing.B) {
			w := newWorkload(b, parts, false)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(p *testing.PB) {
				for p.Next() {
					if err := w.send(); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			w.check(b)
		})
	}
}
