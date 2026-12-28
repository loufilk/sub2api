package service

import (
	"net/http"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/gin-gonic/gin"
)

const distillCompactMinBytes = 256 << 10

// A verified Chat request already owns its original image strings for
// account failover. For large data URLs, retain only those strings and the
// exact non-image spans of the final Responses JSON. Field order, escaping,
// detail and repeated frames stay intact.
type distillImageWire struct {
	parts []string
	size  int
}

func planDistillImageWire(body []byte, refs []chatImageRef) *distillImageWire {
	if len(body) < distillCompactMinBytes || len(refs) == 0 || len(refs) > 512 {
		return nil
	}
	wire := openAIWSPayloadStringView(body)
	budget := min(len(body)/4, 256<<10)
	pos := 0
	var parts []string
	for _, ref := range refs {
		if len(ref.url) < 4096 || !strings.HasPrefix(ref.url, "data:image/") {
			continue
		}
		// Bound even an unsuccessful search by the allowed literal overhead.
		end := pos + min(len(wire)-pos, budget+len(ref.url))
		gap := strings.Index(wire[pos:end], ref.url)
		if gap < 0 {
			return nil
		}
		if parts == nil {
			parts = make([]string, 0, 2*len(refs)+1)
		}
		parts = append(parts, strings.Clone(wire[pos:pos+gap]), ref.url)
		budget -= gap
		pos += gap + len(ref.url)
	}
	if len(parts) == 0 || len(wire)-pos > budget {
		return nil
	}
	return &distillImageWire{parts: append(parts, strings.Clone(wire[pos:])), size: len(body)}
}

func (p *distillImageWire) bytes() []byte {
	dst := make([]byte, 0, p.size)
	for _, part := range p.parts {
		dst = append(dst, part...)
	}
	return dst
}

func (p *distillImageWire) replay() ([]byte, error) {
	return p.bytes(), nil
}

// Only replace a request we built from exactly this checked wire buffer.
// If a credential adapter replaced the bytes or encoding, leave it alone.
func compactDistillChatUpload(c *gin.Context, req *http.Request, body []byte) *distillImageWire {
	if !config.DistillBuild || len(body) < distillCompactMinBytes || req == nil || req.Body == nil || req.GetBody == nil ||
		req.ContentLength != int64(len(body)) || req.Header.Get("Content-Encoding") != "" {
		return nil
	}
	check := chatCheck(c)
	if check == nil || !check.policy.verify {
		return nil
	}
	initial, ok := req.Body.(*openAIWireReplay)
	if !ok || len(initial.data) != len(body) || initial.Len() != len(body) || &initial.data[0] != &body[0] {
		return nil
	}
	reader, err := req.GetBody()
	if err != nil || reader == nil {
		return nil
	}
	r, ok := reader.(*openAIWireReplay)
	same := ok && r != nil && len(r.data) == len(body) && r.Len() == len(body) && &r.data[0] == &body[0]
	if closeErr := reader.Close(); closeErr != nil || !same {
		return nil
	}
	p := planDistillImageWire(body, check.expected)
	if p == nil {
		return nil
	}
	upload := httputil.NewCompactUpload(body, p.replay)
	_ = req.Body.Close()
	req.Body, req.GetBody = upload, upload.GetBody
	return p
}
