//go:build integration && distill

package repository_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

type replayPeer struct {
	service.HTTPUpstream
	dst        *url.URL
	client     *http.Client
	calls      atomic.Int64
	compressed atomic.Int64
}

func (p *replayPeer) Do(r *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	if !strings.HasSuffix(r.URL.Path, "/responses") {
		return nil, fmt.Errorf("unexpected route %s", r.URL.Path)
	}
	req := r.Clone(r.Context())
	req.URL.Scheme, req.URL.Host, req.Host = p.dst.Scheme, p.dst.Host, p.dst.Host
	req.Header.Del("Authorization")
	return p.client.Do(req)
}
func (p *replayPeer) DoWithTLS(r *http.Request, proxy string, id int64, n int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return p.Do(r, proxy, id, n)
}

func makeChatPool(t *testing.T, percent int) [][]byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	defer enc.Close()
	rng := rand.New(rand.NewPCG(11, 19))
	var pool [][]byte
	for i := range 100 {
		// Include small requests and a long tail, independent of the image scenario.
		n := []int{225000, 405000, 580000, 710000, 820000, 900000, 980000, 1080000, 1150000, 1220000, 1300000, 1400000, 1500000, 1650000, 1880000, 2050000, 2220000, 2460000, 2860000, 3580000}[(i*7+i/20)%20]
		src := make([]byte, n*3/4)
		for j := range src {
			src[j] = byte(rng.Uint32())
		}
		data := base64.StdEncoding.EncodeToString(src)
		var content any = data + " finish"
		if (i*59+19)%100 < percent {
			content = []any{map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + data}}, map[string]string{"type": "text", "text": "finish"}}
		}
		model := "gpt-6.3-astra"
		if i >= 96 {
			model = "gpt-6.1-terra"
		} else if i >= 82 {
			model = "gpt-6.2-sol"
		}
		doc := map[string]any{"model": model, "stream": i < 26, "max_completion_tokens": 2048, "messages": []any{map[string]string{"role": "system", "content": "Synthetic task."}, map[string]any{"role": "user", "content": content}}}
		if i < 26 {
			doc["stream_options"] = map[string]bool{"include_usage": true}
		}
		body, err := json.Marshal(doc)
		require.NoError(t, err)
		if i >= 56 {
			body = enc.EncodeAll(body, nil)
		}
		pool = append(pool, body)
	}
	return pool
}

// Opt in only. Exercise both HTTP legs, real API key verification, scheduler,
// slots, the billing queue and durable reconciliation on a private database.
// The synthetic upstream has no provider delay or rate limit.
func TestDistillHTTPWithLedger(t *testing.T) {
	n, err := strconv.Atoi(os.Getenv("DISTILL_DB_REPLAY"))
	if err != nil || n < 1 {
		t.Skip("set DISTILL_DB_REPLAY to the number of requests")
	}
	require.LessOrEqual(t, n, 100000)
	lanes := 16
	if v, err := strconv.Atoi(os.Getenv("DISTILL_DB_CONCURRENCY")); err == nil {
		lanes = v
	}
	require.True(t, lanes >= 1 && lanes <= 96)
	gin.SetMode(gin.ReleaseMode)
	logger.InitBootstrap()
	_ = logger.SetLevel("error")
	peer := &replayPeer{}
	frames := 268
	if v, err := strconv.Atoi(os.Getenv("DISTILL_DB_FRAMES")); err == nil {
		frames = v
	}
	require.True(t, frames >= 1 && frames <= 8192)
	const delta = `data: {"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"ok"}

`
	const completed = `data: {"type":"response.completed","response":{"id":"resp_synthetic","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"%s"}]}],"usage":{"input_tokens":7200,"input_tokens_details":{"cached_tokens":0},"output_tokens":%d,"total_tokens":%d}}}

data: [DONE]

`
	reply := strings.Repeat("ok", frames)
	frame := strings.Repeat(delta, frames) + fmt.Sprintf(completed, reply, frames, 7200+frames)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") == "zstd" {
			peer.compressed.Add(1)
		}
		if length, err := io.Copy(io.Discard, r.Body); err != nil || length < 80000 || length != r.ContentLength {
			http.Error(w, "incomplete upstream payload", 400)
			return
		}
		peer.calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, frame)
	}))
	defer upstream.Close()
	peer.client = upstream.Client()
	peer.dst, err = url.Parse(upstream.URL)
	require.NoError(t, err)
	f := repository.NewDistillHTTPFixture(t, peer)
	h := handler.NewOpenAIGatewayHandler(f.Gateway, f.Slots, f.Cache, f.Key, f.Writer, nil, nil, nil, f.Cfg)
	router := gin.New()
	auth := middleware.NewAPIKeyAuthMiddleware(f.Key, nil, f.Cfg)
	handlers := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: h}
	routes.RegisterDistillGatewayRoutes(router, handlers, auth, f.Key, nil, nil, nil, nil, f.Cfg)
	site := httptest.NewServer(router)
	defer site.Close()
	cli := site.Client()
	cli.Timeout = 45 * time.Second
	cli.Transport.(*http.Transport).MaxIdleConnsPerHost = lanes
	peer.client.Transport.(*http.Transport).MaxIdleConnsPerHost = lanes
	images := 50
	if v, err := strconv.Atoi(os.Getenv("DISTILL_DB_IMAGE_PERCENT")); err == nil {
		images = v
	}
	require.True(t, images >= 0 && images <= 100)
	pool := makeChatPool(t, images)
	send := func(i int) error {
		j := i % len(pool)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, site.URL+"/v1/chat/completions", bytes.NewReader(pool[j]))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		lane := 0
		if (j*41+9)%100 >= 59 {
			lane = 1
		}
		req.Header.Set("Authorization", "Bearer "+f.Secrets[lane])
		if j >= 56 {
			req.Header.Set("Content-Encoding", "zstd")
		}
		resp, err := cli.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		valid := bytes.Contains(b, []byte(reply))
		if j < 26 {
			valid = bytes.HasSuffix(bytes.TrimSpace(b), []byte("data: [DONE]")) && bytes.Count(b, []byte(`"content":"ok"`)) == frames
		}
		if resp.StatusCode != http.StatusOK || !valid {
			return fmt.Errorf("case %d status %d reply %.200s", j, resp.StatusCode, b)
		}
		return nil
	}
	durations := make([]time.Duration, n)
	errors := make([]error, n)
	var wg sync.WaitGroup
	var index atomic.Int64
	var failed atomic.Bool
	started := time.Now()
	for range min(n, lanes) {
		wg.Go(func() {
			for !failed.Load() {
				i := int(index.Add(1)) - 1
				if i >= n {
					return
				}
				a := time.Now()
				errors[i] = send(i)
				durations[i] = time.Since(a)
				if errors[i] != nil {
					failed.Store(true)
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(started)
	for _, err := range errors {
		require.NoError(t, err)
	}
	require.EqualValues(t, n, peer.calls.Load())
	compressed := 0
	for i := range n {
		if (i*41+9)%100 < 59 {
			compressed++
		}
	}
	require.EqualValues(t, compressed, peer.compressed.Load())
	slices.Sort(durations)
	require.Eventually(t, func() bool {
		var recorded int
		err := f.DB.QueryRowContext(t.Context(), `SELECT count(*) FROM usage_billing_quotes WHERE wallet_debit>0`).Scan(&recorded)
		return err == nil && recorded == n
	}, 30*time.Second, 100*time.Millisecond)
	var exact bool
	require.NoError(t, f.DB.QueryRowContext(t.Context(), `SELECT count(*)=$1 AND count(DISTINCT l.request_id)=$1
   AND bool_and(l.user_id=$2 AND q.debited_user_id=l.user_id AND q.wallet_debit=l.actual_cost AND d.request_fingerprint=q.request_fingerprint AND l.output_tokens=$3)
   AND sum(q.wallet_debit)=10000-(select balance from users where id=$2)
   FROM usage_logs l JOIN usage_billing_dedup d USING(request_id,api_key_id)
   JOIN usage_billing_quotes q USING(request_id,api_key_id)`, n, f.User, frames).Scan(&exact))
	require.True(t, exact)
	t.Logf("tcp_wallet requests=%d lanes=%d frames=%d images_pct=%d seconds=%.3f rps=%.2f p50_ms=%.2f p95_ms=%.2f including_ledger=%.3f", n, lanes, frames, images, elapsed.Seconds(), float64(n)/elapsed.Seconds(), float64(durations[n/2])/1e6, float64(durations[n*95/100])/1e6, time.Since(started).Seconds())
}
