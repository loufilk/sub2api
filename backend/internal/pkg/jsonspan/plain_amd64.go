package jsonspan

import "golang.org/x/sys/cpu"

func Plain(b []byte) int {
	if len(b) >= 32 && cpu.X86.HasAVX2 {
		return plainAVX2(b, false)
	}
	return plainGeneric(b)
}

//go:noescape
func plainAVX2(b []byte, html bool) int

// Encoded returns the length of the plain span safe to copy into json.Marshal output.
func Encoded(b []byte) int {
	if len(b) >= 32 && cpu.X86.HasAVX2 {
		return plainAVX2(b, true)
	}
	return encodedGeneric(b)
}
