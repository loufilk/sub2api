//go:build unit && distill

package repository

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/stretchr/testify/require"
)

type failedUploadClose struct {
	io.Reader
	err error
}

func (b failedUploadClose) Close() error { return b.err }

func TestDistillGzipReplayPropagatesCloseFailure(t *testing.T) {
	failure := errors.New("synthetic source close failure")
	body := compactGzipUpload([]byte("cache"), func() (io.ReadCloser, error) {
		return failedUploadClose{Reader: strings.NewReader("test"), err: failure}, nil
	}, 4)
	require.NoError(t, body.Close())
	replay, err := body.GetBody()
	require.ErrorIs(t, err, failure)
	require.Nil(t, replay)
}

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
	again, err := io.ReadAll(replay)
	require.NoError(t, replay.Close())
	require.NoError(t, err)
	require.True(t, bytes.Equal(first, again))
	zr, err := gzip.NewReader(bytes.NewReader(again))
	require.NoError(t, err)
	decoded, err := io.ReadAll(zr)
	require.NoError(t, zr.Close())
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, decoded))
}
