//go:build unit

package repository

import (
	"net/http"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

// resetUpstreamCompressionStatsForTest clears both codings between tests.
func resetUpstreamCompressionStatsForTest() {
	for _, stats := range upstreamCompressionStats {
		stats.attempts.Store(0)
		stats.applied.Store(0)
		stats.bypassed.Store(0)
		stats.rawBytes.Store(0)
		stats.compressedBytes.Store(0)
		stats.durationNanos.Store(0)
	}
}

func TestUpstreamCompressionStats(t *testing.T) {
	const host = "upstream.example"
	body := gzipRepeatableJSON()
	for _, coding := range []string{"gzip", "zstd"} {
		t.Run(coding, func(t *testing.T) {
			resetUpstreamCompressionStatsForTest()
			t.Cleanup(resetUpstreamCompressionStatsForTest)
			var wireBytes int64
			transport := &upstreamRequestCompressionTransport{
				rules:     []config.UpstreamRequestCompressionRule{{Origin: "https://" + host, Encoding: coding}},
				cooldowns: &sync.Map{},
				base: compressionTestTransport(func(req *http.Request) (*http.Response, error) {
					defer req.Body.Close()
					if wireBytes == 0 {
						require.Equal(t, coding, req.Header.Get("Content-Encoding"))
						wireBytes = req.ContentLength
						return &http.Response{StatusCode: http.StatusUnsupportedMediaType, Body: http.NoBody}, nil
					}
					require.Empty(t, req.Header.Get("Content-Encoding"))
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				}),
			}
			// A rejection starts a cooldown. The next eligible body and a
			// below-threshold body should both pass through unchanged.
			for _, payload := range []string{body, body, "{}"} {
				resp, err := transport.RoundTrip(newGzipJSONRequest(t, host, payload))
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
			}
			stats := SnapshotUpstreamCompressionStats()[coding]
			require.Equal(t, uint64(3), stats.Attempts)
			require.Equal(t, uint64(1), stats.Applied)
			require.Equal(t, uint64(2), stats.Bypassed)
			require.Equal(t, uint64(len(body)), stats.RawBytes)
			require.Positive(t, wireBytes)
			require.Equal(t, uint64(wireBytes), stats.CompressedBytes)
			require.Positive(t, stats.DurationNanos)
			resetUpstreamCompressionStatsForTest()
			require.Equal(t, map[string]UpstreamCompressionStatsSnapshot{"gzip": {}, "zstd": {}}, SnapshotUpstreamCompressionStats())
		})
	}
}

func TestUpstreamCompressionStatsGzipAllowlist(t *testing.T) {
	resetUpstreamCompressionStatsForTest()
	t.Cleanup(resetUpstreamCompressionStatsForTest)
	const host = "upstream.example"
	svc := newGzipTestService(host)
	body := gzipRepeatableJSON()
	out := svc.gzipUpstreamRequestBody(newGzipJSONRequest(t, host, body))
	require.Equal(t, body, gunzipTestBody(t, out.Body))
	small := newGzipJSONRequest(t, host, "{}")
	require.Same(t, small, svc.gzipUpstreamRequestBody(small))
	require.NoError(t, small.Body.Close())

	snapshot := SnapshotUpstreamCompressionStats()
	require.Zero(t, snapshot["zstd"])
	stats := snapshot["gzip"]
	require.Equal(t, uint64(2), stats.Attempts)
	require.Equal(t, uint64(1), stats.Applied)
	require.Equal(t, uint64(1), stats.Bypassed)
	require.Equal(t, uint64(len(body)), stats.RawBytes)
	require.Equal(t, uint64(out.ContentLength), stats.CompressedBytes)
	require.Positive(t, stats.DurationNanos)
}
