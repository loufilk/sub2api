package service

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/klauspost/compress/zstd"
)

// codexRequestContentEncoding is the encoding the official Codex client uses
// for Responses request bodies sent to the ChatGPT Codex backend.
const codexRequestContentEncoding = "zstd"

// EncodeAll is safe for concurrent use. Keep the standard level for full
// builds. Distill favors encoding speed for large Chat and image requests.
var codexRequestZstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	level := zstd.SpeedDefault
	if config.DistillBuild {
		level = zstd.SpeedFastest
	}
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(level))
})

// Inline frames are already JPEG/PNG data. A short lossless history bounds
// per-encoder scratch without shrinking the window on ordinary text traffic.
var distillImageZstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithWindowSize(512<<10))
})

// codexResponsesEndpoint is the parsed form of chatgptCodexURL.
var codexResponsesEndpoint = sync.OnceValue(func() *url.URL {
	parsed, err := url.Parse(chatgptCodexURL)
	if err != nil {
		panic(fmt.Sprintf("invalid chatgptCodexURL %q: %v", chatgptCodexURL, err))
	}
	return parsed
})

// isCodexResponsesUpstreamRequest reports whether req targets the ChatGPT Codex
// Responses endpoint itself. Sub-paths such as /compact are left unchanged.
func isCodexResponsesUpstreamRequest(req *http.Request) bool {
	if req == nil || req.URL == nil || req.Method != http.MethodPost {
		return false
	}
	endpoint := codexResponsesEndpoint()
	return strings.EqualFold(req.URL.Scheme, endpoint.Scheme) &&
		strings.EqualFold(req.URL.Host, endpoint.Host) &&
		strings.TrimSuffix(req.URL.Path, "/") == endpoint.Path
}

// applyCodexRequestCompression compresses the final body of an upstream request
// to the ChatGPT Codex Responses endpoint with zstd when the account enables it,
// as the official Codex client does when signed in with ChatGPT. It must run
// after every step that reads or rewrites the request body. Requests that
// already carry a Content-Encoding, have no body, or target other endpoints are
// left unchanged.
func applyCodexRequestCompression(req *http.Request, account *Account) error {
	if !account.IsCodexRequestCompressionEnabled() || !isCodexResponsesUpstreamRequest(req) {
		return nil
	}
	if req.GetBody == nil || strings.TrimSpace(req.Header.Get("Content-Encoding")) != "" {
		return nil
	}

	// Borrow immutable payloads produced by the gateway. A transport that
	// replaces GetBody still supplies the authoritative bytes.
	body, err := readOpenAIWireBody(req.GetBody)
	if err != nil {
		return fmt.Errorf("read codex request body for compression: %w", err)
	}
	if len(body) == 0 {
		return nil
	}

	_, compact := req.Body.(*httputil.CompactUpload)
	newEncoder := codexRequestZstdEncoder
	if compact {
		newEncoder = distillImageZstdEncoder
	}
	encoder, err := newEncoder()
	if err != nil {
		return fmt.Errorf("create zstd encoder: %w", err)
	}
	// Leave room for incompressible inline assets without repeatedly growing
	// and copying the compressed buffer. Retain just the output on highly
	// compressible inputs where the reservation would outlive this call.
	compressed := encoder.EncodeAll(body, make([]byte, 0, encoder.MaxEncodedSize(len(body))))
	if cap(compressed) > 256<<10 && len(compressed) < cap(compressed)/4 {
		compressed = bytes.Clone(compressed)
	}

	if req.Body != nil {
		_ = req.Body.Close()
	}
	if compact {
		getBody := req.GetBody
		upload := httputil.NewEncodedUpload(compressed, func() ([]byte, error) {
			raw, err := readOpenAIWireBody(getBody)
			if err != nil {
				return nil, err
			}
			return encoder.EncodeAll(raw, make([]byte, 0, encoder.MaxEncodedSize(len(raw)))), nil
		})
		req.Body, req.GetBody = upload, upload.GetBody
	} else {
		req.Body = io.NopCloser(bytes.NewReader(compressed))
		req.GetBody = openAIWireGetBody(compressed)
	}
	req.ContentLength = int64(len(compressed))
	req.Header.Del("Content-Length")
	req.Header.Set("Content-Encoding", codexRequestContentEncoding)
	return nil
}
