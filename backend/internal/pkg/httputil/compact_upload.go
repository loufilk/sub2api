package httputil

import (
	"crypto/sha256"
	"errors"
	"io"
	"sync/atomic"
)

// CompactUpload drops its contiguous buffer when the transport has consumed
// it. The request, its clones and the returned Response.Request can outlive the
// write by minutes. Replay must capture only immutable input and a small plan,
// never the output buffer or an http.Request.
type CompactUpload struct {
	data   atomic.Pointer[[]byte]
	off    int // one reader per cursor, never accessed by Close or GetBody
	size   int
	replay func() ([]byte, error)
}

func NewCompactUpload(payload []byte, replay func() ([]byte, error)) *CompactUpload {
	u := &CompactUpload{size: len(payload), replay: replay}
	u.data.Store(&payload)
	return u
}

// NewEncodedUpload verifies the wire representation on a cold replay. In
// particular, don't silently send changed bytes under an old Content-Length.
func NewEncodedUpload(payload []byte, replay func() ([]byte, error)) *CompactUpload {
	digest := sha256.Sum256(payload)
	return NewCompactUpload(payload, func() ([]byte, error) {
		b, err := replay()
		if err != nil {
			return nil, err
		}
		if sha256.Sum256(b) != digest {
			return nil, errors.New("encoded upload replay mismatch")
		}
		return b, nil
	})
}

func (u *CompactUpload) Read(dst []byte) (int, error) {
	data := u.data.Load()
	if data == nil || u.off == u.size {
		return 0, io.EOF
	}
	n := copy(dst, (*data)[u.off:])
	u.off += n
	if u.off == u.size {
		u.data.Store(nil)
	}
	return n, nil
}

func (u *CompactUpload) Close() error {
	u.data.Store(nil)
	return nil
}

// Borrow returns read-only bytes only on a fresh cursor. They remain valid
// even if another goroutine closes the body.
func (u *CompactUpload) Borrow() ([]byte, bool) {
	if p := u.data.Load(); p != nil && u.off == 0 {
		return *p, true
	}
	return nil, false
}

func (u *CompactUpload) GetBody() (io.ReadCloser, error) {
	if data := u.data.Load(); data != nil {
		return NewCompactUpload(*data, u.replay), nil
	}
	b, err := u.replay()
	if err != nil {
		return nil, err
	}
	if len(b) != u.size {
		return nil, errors.New("upload replay length mismatch")
	}
	return NewCompactUpload(b, u.replay), nil
}
