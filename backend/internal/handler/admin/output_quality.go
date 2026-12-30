package admin

import (
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/gin-gonic/gin"
)

func (h *UsageHandler) OutputQuality(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if h.usageService != nil {
		report, err := h.usageService.OutputQuality(c.Request.Context(), time.Now())
		if err == nil {
			response.Success(c, report)
			return
		}
	}
	response.Error(c, http.StatusServiceUnavailable, "Output quality query unavailable")
}
