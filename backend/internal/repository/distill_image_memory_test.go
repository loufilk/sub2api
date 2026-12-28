//go:build integration && distill

package repository_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

type distillFrame struct {
	URL    string `json:"url"`
	Detail string `json:"detail,omitempty"`
}

func makeDistillFrameBatch(t *testing.T) ([]byte, []distillFrame) {
	t.Helper()
	rng := rand.New(rand.NewPCG(41, 99))
	frames := make([]distillFrame, 41)
	parts := []any{map[string]string{"type": "text", "text": "Describe each frame in sequence. <test>"}}
	img := image.NewGray(image.Rect(0, 0, 1024, 192))
	for i := range frames {
		for j := range img.Pix {
			img.Pix[j] = byte(rng.Uint32())
		}
		var b bytes.Buffer
		require.NoError(t, jpeg.Encode(&b, img, &jpeg.Options{Quality: 63}))
		frames[i] = distillFrame{"data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(b.Bytes()), []string{"high", "low", "auto", ""}[i%4]}
		if i == 31 {
			frames[i] = frames[0]
		}
		parts = append(parts, map[string]any{"type": "image_url", "image_url": frames[i]})
	}
	raw, err := json.Marshal(map[string]any{"model": "gpt-6.3-astra", "messages": []any{map[string]any{"role": "user", "content": parts}}, "stream": false})
	require.NoError(t, err)
	return raw, frames
}

func checkDistillFrameBatch(r *http.Request, want []distillFrame) error {
	wire, err := io.ReadAll(r.Body)
	if err != nil || int64(len(wire)) != r.ContentLength {
		return fmt.Errorf("wire length %d/%d: %v", len(wire), r.ContentLength, err)
	}
	if r.Header.Get("Content-Encoding") == "zstd" {
		dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return err
		}
		wire, err = dec.DecodeAll(wire, nil)
		dec.Close()
		if err != nil {
			return err
		}
	}
	var req struct {
		Input []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if err = json.Unmarshal(wire, &req); err != nil {
		return err
	}
	n := 0
	for _, item := range req.Input {
		if item.Role != "user" {
			continue
		}
		var parts []struct {
			Type   string
			Image  string `json:"image_url"`
			Detail string
		}
		if err := json.Unmarshal(item.Content, &parts); err != nil {
			return err
		}
		for _, part := range parts {
			if part.Type != "input_image" {
				continue
			}
			if n >= len(want) || part.Image != want[n].URL || part.Detail != want[n].Detail {
				return fmt.Errorf("image or detail mismatch at %d", n)
			}
			n++
		}
	}
	if n != len(want) {
		return fmt.Errorf("got %d images, want %d", n, len(want))
	}
	return nil
}

// Hold requests at both network boundaries; the client, Redis, PostgreSQL,
// scheduler and HTTP serialization are real. Only the provider is local.
func TestDistillImageWireInFlight(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	payload, frames := makeDistillFrameBatch(t)
	profile := os.Getenv("DISTILL_IMAGE_PROFILE") == "1"
	n := 2
	if profile {
		n = 12
	}
	arrivals := make(chan error, n*3)
	headers := make(chan struct{}, n*3)
	allowHeaders := make(chan struct{}, n*3)
	allowDone := make(chan struct{}, n*3)
	var conns, compressed, verified atomic.Int64
	var rejectNext atomic.Bool
	mock := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") == "zstd" {
			compressed.Add(1)
		}
		err := checkDistillFrameBatch(r, frames)
		arrivals <- err
		if err != nil {
			http.Error(w, "image mismatch", 400)
			return
		}
		verified.Add(1)
		if rejectNext.Swap(false) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `{"error":{"type":"server_error","message":"temporary error"}}`)
			return
		}
		select {
		case <-allowHeaders:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": open\n\n")
		w.(http.Flusher).Flush()
		headers <- struct{}{}
		select {
		case <-allowDone:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, `data: {"type":"response.completed","response":{"id":"resp_fake","status":"completed","model":"gpt-6.3-astra","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checked"}]}],"usage":{"input_tokens":32246,"output_tokens":16,"total_tokens":32262}}}

data: [DONE]

`)
	}))
	mock.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			conns.Add(1)
		}
	}
	mock.Start()
	defer mock.Close()
	dst, err := url.Parse(mock.URL)
	require.NoError(t, err)
	peer := &replayPeer{dst: dst, client: mock.Client()}
	peer.client.Transport.(*http.Transport).MaxIdleConnsPerHost = n
	f := repository.NewDistillHTTPFixture(t, peer)
	f.Cfg.Gateway.MaxAccountSwitches = 1
	var groups [2]int64
	for i := range f.Secrets {
		require.NoError(t, f.DB.QueryRowContext(t.Context(), "SELECT group_id FROM api_keys WHERE key=$1", f.Secrets[i]).Scan(&groups[i]))
	}
	_, err = f.DB.ExecContext(t.Context(), `INSERT INTO settings(key,value,updated_at) VALUES ($1,$2,now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()`, service.SettingKeyDistillGroupRetry, fmt.Sprintf(`{"%d":true,"%d":true}`, groups[0], groups[1]))
	require.NoError(t, err)
	_, err = f.DB.ExecContext(t.Context(), `INSERT INTO settings(key,value,updated_at) VALUES ($1,'true',now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()`, service.SettingKeyOpenAIChatImageIntegrityEnabled)
	require.NoError(t, err)
	h := handler.NewOpenAIGatewayHandler(f.Gateway, f.Slots, f.Cache, f.Key, f.Writer, nil, nil, nil, f.Cfg)
	router := gin.New()
	handlers := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: h}
	routes.RegisterDistillGatewayRoutes(router, handlers, middleware.NewAPIKeyAuthMiddleware(f.Key, nil, f.Cfg), f.Key, nil, nil, f.Settings, nil, f.Cfg)
	site := httptest.NewServer(router)
	defer site.Close()
	defer close(allowHeaders)
	defer close(allowDone)
	cli := site.Client()
	cli.Timeout = 60 * time.Second
	cli.Transport.(*http.Transport).MaxIdleConnsPerHost = n
	send := func(i int) error {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, site.URL+"/v1/chat/completions", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+f.Secrets[i%2])
		req.Header.Set("Content-Type", "application/json")
		res, err := cli.Do(req)
		if err != nil {
			return err
		}
		b, err := io.ReadAll(res.Body)
		if closeErr := res.Body.Close(); closeErr != nil {
			return closeErr
		}
		if err != nil || res.StatusCode != 200 || !bytes.Contains(b, []byte("checked")) {
			return fmt.Errorf("incomplete response status=%d bytes=%d err=%v", res.StatusCode, len(b), err)
		}
		return nil
	}
	snapshot := func(phase string) uint64 {
		if !profile {
			return 0
		}
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		t.Logf("retained phase=%s heap=%d alloc=%d", phase, m.HeapAlloc, m.TotalAlloc)
		if phase != "idle" {
			distillLargeAllocations(t)
		}
		return m.HeapAlloc
	}
	for i := range 2 {
		allowHeaders <- struct{}{}
		allowDone <- struct{}{}
		require.NoError(t, send(i))
		require.NoError(t, <-arrivals)
		<-headers
	}
	idle := snapshot("idle")
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() { errs <- send(i) })
	}
	for range n {
		select {
		case e := <-arrivals:
			require.NoError(t, e)
		case e := <-errs:
			t.Fatalf("early result: %v", e)
		case <-time.After(35 * time.Second):
			t.Fatal("upstream did not receive all frames")
		}
	}
	before := snapshot("wait-headers")
	for range n {
		allowHeaders <- struct{}{}
	}
	for range n {
		select {
		case <-headers:
		case <-time.After(20 * time.Second):
			t.Fatal("headers not delivered")
		}
	}
	time.Sleep(120 * time.Millisecond)
	after := snapshot("wait-output")
	for range n {
		allowDone <- struct{}{}
	}
	wg.Wait()
	for range n {
		require.NoError(t, <-errs)
	}
	require.Equal(t, int64((n+2)/2), compressed.Load())
	// Force a switch after the first upload was fully consumed, on both
	// the compressed native and uncompressed gateway routes.
	for lane := range 2 {
		rejectNext.Store(true)
		allowHeaders <- struct{}{}
		allowDone <- struct{}{}
		require.NoError(t, send(lane))
		require.Len(t, arrivals, 2)
		require.NoError(t, <-arrivals)
		require.NoError(t, <-arrivals)
		<-headers
	}
	require.Equal(t, int64(n+6), verified.Load())
	require.Equal(t, int64(n/2+3), compressed.Load())
	require.Eventually(t, func() bool {
		var count int
		err := f.DB.QueryRowContext(t.Context(), `SELECT count(*) FROM usage_logs l JOIN usage_billing_quotes q USING(request_id,api_key_id) JOIN usage_billing_dedup d USING(request_id,api_key_id) WHERE q.wallet_debit=l.actual_cost AND q.wallet_debit>0 AND d.request_fingerprint=q.request_fingerprint`).Scan(&count)
		return err == nil && count == n+4
	}, 15*time.Second, 100*time.Millisecond)
	t.Logf("image_wire n=%d bytes=%d conns=%d images=%d billed=%d wait_header_MiB=%.2f wait_output_MiB=%.2f", n, len(payload), conns.Load(), (n+6)*len(frames), n+4, (float64(before)-float64(idle))/float64(n<<20), (float64(after)-float64(idle))/float64(n<<20))
}

func distillLargeAllocations(t *testing.T) {
	n, _ := runtime.MemProfile(nil, false)
	p := make([]runtime.MemProfileRecord, n+128)
	n, ok := runtime.MemProfile(p, false)
	if !ok {
		return
	}
	p = p[:n]
	slices.SortFunc(p, func(a, b runtime.MemProfileRecord) int { return int(b.InUseBytes() - a.InUseBytes()) })
	for _, r := range p[:min(12, len(p))] {
		if r.InUseBytes() < 1<<20 {
			break
		}
		iter := runtime.CallersFrames(r.Stack())
		var names []string
		for len(names) < 8 {
			f, more := iter.Next()
			if !strings.HasPrefix(f.Function, "runtime.") {
				names = append(names, f.Function[strings.LastIndex(f.Function, "/")+1:])
			}
			if !more {
				break
			}
		}
		t.Logf("heap_source %.2f %s", float64(r.InUseBytes())/(1<<20), strings.Join(names, " "))
	}
}
