package httputil

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"testing/iotest"
)

func TestKnownBodyTailKeepsBytesAndBudget(t *testing.T) {
	const chunk = requestBodyReadMaxInitCap
	for _, size := range []int{chunk - 1, chunk, chunk + 1, chunk + 512, 2*chunk - 1, 2 * chunk, 3*chunk + 41} {
		data := bytes.Repeat([]byte("f12B"), size/4+1)[:size]
		for _, delta := range []int{-7, 0, 7} {
			budget := NewBodyMemoryBudget(12 << 20)
			ctx, release := WithRequestBodyMemoryBudget(t.Context(), budget)
			reader := iotest.HalfReader(bytes.NewReader(data))
			result, err := readRequestBodyChunksWithBudget(ctx, reader, chunk, int64(size+delta))
			if err != nil || !bytes.Equal(result.data, data) {
				t.Fatalf("size=%d delta=%d length=%d err=%v", size, delta, len(result.data), err)
			}
			if used := requestBodyBudgetUsed(budget); used != int64(cap(result.data)) || used != result.charged {
				t.Fatalf("size=%d delta=%d retained=%d capacity=%d", size, delta, used, cap(result.data))
			}
			release()
			if requestBodyBudgetUsed(budget) != 0 {
				t.Fatal("reservation leaked")
			}
		}
	}
}

func TestKnownBodyTailChecksLimitAndCancellation(t *testing.T) {
	const chunk = requestBodyReadMaxInitCap
	data := bytes.Repeat([]byte{'z'}, chunk+3073)
	for _, mode := range []string{"extra", "read error", "cancel", "tight budget"} {
		t.Run(mode, func(t *testing.T) {
			budget := NewBodyMemoryBudget(int64(2 * len(data)))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx, release := WithRequestBodyMemoryBudget(ctx, budget)
			defer release()
			var reader io.Reader = bytes.NewReader(data)
			expected := io.ErrUnexpectedEOF
			length := int64(len(data) - 1)
			switch mode {
			case "extra":
				reader = http.MaxBytesReader(nil, io.NopCloser(reader), length)
			case "read error":
				reader = io.MultiReader(io.LimitReader(reader, length), iotest.ErrReader(expected))
			case "cancel":
				reader = io.MultiReader(io.LimitReader(reader, chunk), cancelOnBodyTail{cancel})
				expected = context.Canceled
			case "tight budget":
				budget.limit = int64(2 * chunk)
				expected = ErrRequestBodyMemoryBudget
			}
			got, err := readRequestBodyChunksWithBudget(ctx, reader, chunk, length)
			var limit *http.MaxBytesError
			if mode == "extra" && !errors.As(err, &limit) || mode != "extra" && !errors.Is(err, expected) {
				t.Fatalf("unexpected error %v", err)
			}
			if got.data != nil || requestBodyBudgetUsed(budget) != 0 {
				t.Fatal("failed input retained storage")
			}
		})
	}
}

type cancelOnBodyTail struct{ cancel context.CancelFunc }

func (r cancelOnBodyTail) Read([]byte) (int, error) { r.cancel(); return 0, io.EOF }

func BenchmarkKnownBodyTail(b *testing.B) {
	const chunk = requestBodyReadMaxInitCap
	data := bytes.Repeat([]byte{'q'}, chunk+chunk*3/4)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		got, err := readRequestBodyChunksWithBudget(b.Context(), bytes.NewReader(data), chunk, int64(len(data)))
		if err != nil || len(got.data) != len(data) {
			b.Fatal("wrong size", err)
		}
	}
}
