package jsonspan

import (
	"bytes"
	"testing"
)

func TestChatValidatedIndexPlainRuns(t *testing.T) {
	for _, scan := range []struct {
		name   string
		run    func([]byte) int
		escape bool
	}{{"generic", plainGeneric, false}, {"native", Plain, false}, {"encoded-generic", encodedGeneric, true}, {"encoded", Encoded, true}} {
		t.Run(scan.name, func(t *testing.T) {
			data := bytes.Repeat([]byte{0x7f}, 260)
			for offset := 0; offset <= 129; offset++ {
				for n := 0; n <= 129; n++ {
					b := data[offset : offset+n : offset+n]
					if got := scan.run(b); got != n {
						t.Fatalf("offset %d length %d: stopped at %d", offset, n, got)
					}
					if n == 0 {
						continue
					}
					for _, c := range []byte{0, 31, '"', '\\', 0x80, 0xff} {
						b[n-1] = c
						if got := scan.run(b); got != n-1 {
							t.Fatalf("offset %d length %d byte %x: stopped at %d", offset, n, c, got)
						}
					}
					b[n-1] = 0x7f
				}
			}
			for i := 0; i <= 129; i++ {
				for c := 0; c < 256; c++ {
					data[i] = byte(c)
					want := len(data)
					if (scan.escape && (c == '<' || c == '>' || c == '&')) || c < 32 || c >= 128 || c == '"' || c == '\\' {
						want = i
					}
					if got := scan.run(data); got != want {
						t.Fatalf("offset %d byte %x: got %d, want %d", i, c, got, want)
					}
				}
				data[i] = 0x7f
			}
		})
	}
}
