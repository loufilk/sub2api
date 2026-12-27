package admin

import (
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func (h *SettingHandler) GetImageFallbackSettings(c *gin.Context) {
	view, err := h.settingService.GetImageFallbackSettings(c.Request.Context())
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, view)
}

func (h *SettingHandler) UpdateImageFallbackSettings(c *gin.Context) {
	var req struct {
		GroupID     int64    `json:"group_id"`
		AccountID   int64    `json:"account_id"`
		Enabled     *bool    `json:"enabled"`
		StatusCodes []int    `json:"status_codes"`
		Models      []string `json:"models"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.Enabled == nil || req.StatusCodes == nil || req.Models == nil {
		response.BadRequest(c, "Expected enabled, status_codes and models")
		return
	}
	updated, err := h.settingService.SetImageFallbackSettings(c.Request.Context(), req.GroupID, req.AccountID, service.ImageFallbackSwitches{
		Enabled: *req.Enabled, StatusCodes: req.StatusCodes, Models: req.Models,
	})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, updated)
}
