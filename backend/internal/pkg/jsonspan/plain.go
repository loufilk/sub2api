// Package jsonspan scans immutable JSON string spans without allocating.
package jsonspan

import (
	"encoding/binary"
)

func zeroByte(w uint64) bool {
	return (w-0x0101010101010101)&^w&0x8080808080808080 != 0
}

func encodedGeneric(b []byte) int {
	for i, c := range b {
		if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return i
		}
	}
	return len(b)
}

// Stop on controls, non-ASCII, quotes and escapes. DEL is valid JSON text.
func plainGeneric(b []byte) int {
	i := 0
	for ; len(b)-i >= 8; i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if w&0x8080808080808080 != 0 ||
			zeroByte(w&0xe0e0e0e0e0e0e0e0) ||
			zeroByte(w^0x2222222222222222) ||
			zeroByte(w^0x5c5c5c5c5c5c5c5c) {
			break
		}
	}
	for ; i < len(b); i++ {
		if c := b[i]; c < 0x20 || c >= 0x80 || c == '"' || c == '\\' {
			break
		}
	}
	return i
}
