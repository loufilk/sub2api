//go:build !amd64

package jsonspan

func Plain(b []byte) int {
	return plainGeneric(b)
}

func Encoded(b []byte) int { return encodedGeneric(b) }
