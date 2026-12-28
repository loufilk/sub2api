package httputil

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCompactUploadReplayLifecycle(t *testing.T) {
	original := bytes.Repeat([]byte("frame-bytes-123"), 1<<12)
	var rebuilt atomic.Int32
	u := NewEncodedUpload(bytes.Clone(original), func() ([]byte, error) {
		rebuilt.Add(1)
		return bytes.Clone(original), nil
	})
	// A reader opened for inspection cannot consume or clear the actual POST.
	inspection, err := u.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	if err := inspection.Close(); err != nil {
		t.Fatal(err)
	}
	raw, ok := u.Borrow()
	if !ok || !bytes.Equal(raw, original) {
		t.Fatal("not intact after inspection")
	}
	const cut = 290
	buf := make([]byte, cut)
	if _, err := io.ReadFull(u, buf); err != nil {
		t.Fatal(err)
	}
	if _, ok := u.Borrow(); ok {
		t.Fatal("partial cursor must not expose a full borrowed slice")
	}
	again, err := u.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(u)
	if err != nil || !bytes.Equal(append(buf, rest...), original) || u.data.Load() != nil {
		t.Fatal("primary buffer not released at EOF")
	}
	b, err := io.ReadAll(again)
	_ = again.Close()
	if err != nil || !bytes.Equal(b, original) || rebuilt.Load() != 0 {
		t.Fatal("second cursor should start at zero without rebuilding")
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			cur, err := u.GetBody()
			if err != nil {
				t.Error(err)
				return
			}
			data, err := io.ReadAll(cur)
			if closeErr := cur.Close(); closeErr != nil {
				t.Error(closeErr)
			}
			if err != nil || !bytes.Equal(data, original) {
				t.Error("cold replay differs")
			}
		})
	}
	_ = u.Close()
	wg.Wait()
	if rebuilt.Load() != 6 || u.data.Load() != nil {
		t.Fatal("cold replays must not repopulate the root upload")
	}
}

func TestCompactUploadRejectsInvalidReplay(t *testing.T) {
	for _, f := range []func() ([]byte, error){
		func() ([]byte, error) { return []byte("wrong"), nil },
		func() ([]byte, error) { return nil, errors.New("unavailable") },
	} {
		u := NewEncodedUpload([]byte("right"), f)
		_ = u.Close()
		if _, err := u.GetBody(); err == nil {
			t.Error("stale encoding accepted")
		}
	}
	u := NewCompactUpload([]byte("right"), func() ([]byte, error) { return []byte("shorter-or-longer"), nil })
	_ = u.Close()
	if _, err := u.GetBody(); err == nil {
		t.Error("wrong length accepted")
	}
}
