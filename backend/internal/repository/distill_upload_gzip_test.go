//go:build unit && distill

package repository

import (
	"bytes"
	"compress/gzip"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/stretchr/testify/require"
	"io"
	"strings"
	"testing"
)

func TestDistillGzipUploadColdReplay(t *testing.T) {
	data := []byte(`{"model":"test","input":[{"type":"input_image","image_url":"data:image/jpeg;base64,` + strings.Repeat("QUJD", 100000) + `","detail":"high"}]}`)
	req := newGzipJSONRequest(t, "gateway.invalid", string(data))
	u := httputil.NewCompactUpload(bytes.Clone(data), func() ([]byte, error) { return bytes.Clone(data), nil })
	req.Body, req.GetBody = u, u.GetBody
	out := newGzipTestService("gateway.invalid").gzipUpstreamRequestBody(req)
	require.Equal(t, "gzip", out.Header.Get("Content-Encoding"))
	first, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	require.NoError(t, out.Body.Close())
	require.EqualValues(t, len(first), out.ContentLength)
	replay, err := out.GetBody()
	require.NoError(t, err)
	defer replay.Close()
	again, err := io.ReadAll(replay)
	require.NoError(t, err)
	require.True(t, bytes.Equal(first, again))
	zr, err := gzip.NewReader(bytes.NewReader(again))
	require.NoError(t, err)
	defer zr.Close()
	decoded, err := io.ReadAll(zr)
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, decoded))
}
