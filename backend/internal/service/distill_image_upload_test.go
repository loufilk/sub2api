//go:build unit && distill

package service

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/stretchr/testify/require"
)

func TestDistillImageUploadRetainsEveryFrame(t *testing.T) {
	const prefix = "data:image/jpeg;base64,"
	randSource := rand.NewChaCha8([32]byte{41})
	var in, out []string
	var frame []byte
	for i := range 41 {
		if i != 26 {
			raw := make([]byte, 13<<10)
			_, err := randSource.Read(raw)
			require.NoError(t, err)
			frame = []byte(prefix + base64.StdEncoding.EncodeToString(raw))
		}
		detail := []string{"high", "low", "auto"}[i%3]
		in = append(in, fmt.Sprintf(`{"type":"image_url","image_url":{"url":"%s","detail":"%s"}}`, frame, detail))
		out = append(out, fmt.Sprintf(`{"type":"input_image","image_url":"%s","detail":"%s"}`, frame, detail))
	}
	raw := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":[` + strings.Join(in, ",") + `]}]}`)
	wire := []byte(`{"model":"gpt-6.3-astra","input":[{"role":"user","content":[` + strings.Join(out, ",") + `]}],"stream":true}`)
	svc := imageGuardGateway(&imageCheckSettings{integrity: true})
	c, _ := bindImageCheck(t, svc, raw)
	require.NotNil(t, chatCheck(c))
	require.Nil(t, verifyChatImages(c, codexCompressionEnabledAccount(), wire, true))
	for _, compress := range []bool{false, true} {
		req := newCodexUpstreamTestRequest(t, chatgptCodexURL, wire)
		req.GetBody = openAIWireGetBody(wire)
		req.Body, _ = req.GetBody()
		plan := compactDistillChatUpload(c, req, wire)
		require.NotNil(t, plan)
		require.Len(t, plan.parts, 83)
		if compress {
			require.NoError(t, applyCodexRequestCompression(req, codexCompressionEnabledAccount()))
		}
		require.IsType(t, (*httputil.CompactUpload)(nil), req.Body)
		first, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		require.NoError(t, req.Body.Close())
		require.EqualValues(t, len(first), req.ContentLength)
		if compress {
			require.True(t, bytes.Equal(wire, decodeZstd(t, first)))
		} else {
			require.True(t, bytes.Equal(wire, first))
		}
		for range 3 {
			retry, err := readOpenAIWireBody(req.GetBody)
			require.NoError(t, err)
			require.True(t, bytes.Equal(first, retry), "replay must preserve every byte of the original wire")
		}
		restored := plan.bytes()
		require.True(t, bytes.Equal(restored, wire))
	}
	req := newCodexUpstreamTestRequest(t, chatgptCodexURL, wire)
	req.GetBody = openAIWireGetBody(wire)
	require.Nil(t, compactDistillChatUpload(c, req, wire))
	req.Body, _ = req.GetBody()
	// A middleware replacing the wire remains authoritative, even at equal length.
	req.GetBody = openAIWireGetBody(bytes.Clone(wire))
	require.Nil(t, compactDistillChatUpload(c, req, wire))
	req.GetBody = openAIWireGetBody(wire)
	req.Header.Set("Content-Encoding", "gzip")
	require.Nil(t, compactDistillChatUpload(c, req, wire))
	req.Header.Del("Content-Encoding")
	require.Nil(t, compactDistillChatUpload(nil, req, wire))
	require.Nil(t, planDistillImageWire(wire, nil))
	require.Nil(t, planDistillImageWire(append(bytes.Clone(wire), make([]byte, 512<<10)...), chatCheck(c).expected))
	corrupt := bytes.Replace(wire, []byte(prefix), []byte("data:image/png;base64,"), 1)
	require.NotNil(t, verifyChatImages(c, codexCompressionEnabledAccount(), corrupt, true))
	require.Nil(t, planDistillImageWire(corrupt, chatCheck(c).expected))
}

func TestDistillImageUploadColdReplayAfterCanceledSend(t *testing.T) {
	src := "data:image/jpeg;base64," + strings.Repeat("QUJD", 131072)
	raw := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"` + src + `"}}]}]}`)
	wire := []byte(`{"input":[{"role":"user","content":[{"type":"input_image","image_url":"` + src + `"}]}]}`)
	c, _ := bindImageCheck(t, imageGuardGateway(&imageCheckSettings{integrity: true}), raw)
	req, err := http.NewRequest(http.MethodPost, "https://gateway.invalid", bytes.NewReader(wire))
	require.NoError(t, err)
	req.GetBody = openAIWireGetBody(wire)
	req.Body, _ = req.GetBody()
	require.NotNil(t, compactDistillChatUpload(c, req, wire))
	_, err = io.CopyN(io.Discard, req.Body, 19)
	require.NoError(t, err)
	require.NoError(t, req.Body.Close())
	again, err := req.GetBody()
	require.NoError(t, err)
	b, err := io.ReadAll(again)
	require.NoError(t, again.Close())
	require.NoError(t, err)
	require.True(t, bytes.Equal(wire, b))
}
