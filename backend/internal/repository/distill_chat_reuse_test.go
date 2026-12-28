//go:build unit && distill

package repository

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/stretchr/testify/require"
)

func TestDistillChatReuseAfterTerminal(t *testing.T) {
	// Make the tail a separate HTTP chunk. The first response will never
	// reach EOF if the caller abandons the body after just the terminal.
	const terminal = "data: response.completed\n\n"
	var connections atomic.Int32
	release := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, terminal)
		w.(http.Flusher).Flush()
		if r.URL.Path == "/first" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	defer server.CloseClientConnections()
	s, do := lifecycleClient(t, server, false)
	for i, path := range []string{"/first", "/again"} {
		ctx, success := httputil.WithBufferedSSECompletion(t.Context())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, nil)
		require.NoError(t, err)
		res, err := do(req)
		require.NoError(t, err)
		part := make([]byte, len(terminal))
		_, err = io.ReadFull(res.Body, part)
		require.NoError(t, err)
		require.Equal(t, terminal, string(part))
		success.Store(true)
		if i == 0 {
			close(release)
		}
		require.NoError(t, res.Body.Close())
		require.NoError(t, res.Body.Close())
	}
	requireNoUpstreamInFlight(t, s)
	require.EqualValues(t, 1, connections.Load(), "the next request must reuse the original socket")
}

func TestDistillChatReuseBoundedTail(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "x")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer server.Close()
	defer server.CloseClientConnections()
	s, do := lifecycleClient(t, server, false)
	for _, concurrent := range []bool{false, true} {
		ctx, done := httputil.WithBufferedSSECompletion(t.Context())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, nil)
		require.NoError(t, err)
		res, err := do(req)
		require.NoError(t, err)
		_, err = io.ReadFull(res.Body, make([]byte, 1))
		require.NoError(t, err)
		done.Store(true)
		stopped := make(chan struct{})
		if concurrent {
			go func() { defer close(stopped); _, _ = res.Body.Read(make([]byte, 16)) }()
		}
		start := time.Now()
		require.NoError(t, res.Body.Close())
		require.Less(t, time.Since(start), 500*time.Millisecond, "an open provider must not block the next request")
		if concurrent {
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("reader leaked")
			}
		}
	}
	requireNoUpstreamInFlight(t, s)
}

func TestDistillChatDrainRequiresCompletionAndIsCapped(t *testing.T) {
	for _, ok := range []bool{false, true} {
		done := new(atomic.Bool)
		done.Store(ok)
		raw := strings.NewReader(strings.Repeat("x", 64<<10))
		body := &cancelOnCloseBody{ReadCloser: io.NopCloser(raw), cancel: func() {}, completion: done}
		require.NoError(t, body.Close())
		want := 64 << 10
		if ok {
			want -= 8 << 10
		}
		require.Equal(t, want, raw.Len())
	}
}
