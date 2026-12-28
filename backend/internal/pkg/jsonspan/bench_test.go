package jsonspan

import (
	"bytes"
	"testing"
)

func BenchmarkStringSpans(b *testing.B) {
	src := bytes.Repeat([]byte("fEoU0wz1"), 1<<17)
	b.Run("plain", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		for b.Loop() {
			if Plain(src) != len(src) {
				b.FailNow()
			}
		}
	})
	b.Run("encoded", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		for b.Loop() {
			n := Encoded(src)
			if n != len(src) {
				b.FailNow()
			}
		}
	})
}
