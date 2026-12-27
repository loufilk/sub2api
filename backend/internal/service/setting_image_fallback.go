package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// ImageFallbackSwitches deliberately excludes routing destinations and secrets.
// Operators pin those in the gateway configuration. Admins choose which of the
// trusted pairs and which of the supported upstream responses should retry.
type ImageFallbackSwitches struct {
	Enabled     bool     `json:"enabled"`
	StatusCodes []int    `json:"status_codes"`
	Models      []string `json:"models"`
}

type ImageFallbackSettings struct {
	ImageFallbackSwitches
	Configured bool                    `json:"configured"`
	GroupID    int64                   `json:"group_id"`
	AccountID  int64                   `json:"account_id"`
	Host       string                  `json:"host"`
	Routes     []config.ImageHTTPRoute `json:"routes"`
}

type imageFallbackCache struct {
	mu      sync.Mutex
	expires time.Time
	value   ImageFallbackSwitches
}

func imageFallbackStatus(code int) bool {
	switch code {
	case http.StatusBadRequest, http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable:
		return true
	}
	return false
}

func imageFallbackDefaults(cfg *config.Config) ImageFallbackSettings {
	view := ImageFallbackSettings{Routes: []config.ImageHTTPRoute{}, ImageFallbackSwitches: ImageFallbackSwitches{StatusCodes: []int{}, Models: []string{}}}
	if cfg == nil {
		return view
	}
	rule := cfg.Gateway.ImageFallbackConfig()
	if rule == nil || rule.GroupID <= 0 || rule.AccountID <= 0 {
		return view
	}
	origin, err := url.Parse(rule.BaseURL)
	if err != nil || origin.Hostname() == "" || (origin.Scheme != "https" && origin.Scheme != "http") || origin.User != nil {
		return view
	}
	view.GroupID, view.AccountID, view.Host = rule.GroupID, rule.AccountID, origin.Host
	for _, route := range rule.Routes {
		if !IsGPTImageGenerationModel(route.From) || !IsGPTImageGenerationModel(route.To) || route.From == route.To || slices.Contains(view.Models, route.From) {
			continue
		}
		view.Routes = append(view.Routes, route)
		view.Models = append(view.Models, route.From)
	}
	codes := rule.StatusCodes
	if codes == nil {
		codes = []int{http.StatusBadRequest}
	}
	for _, code := range codes {
		if imageFallbackStatus(code) && !slices.Contains(view.StatusCodes, code) {
			view.StatusCodes = append(view.StatusCodes, code)
		}
	}
	view.Configured = len(view.Routes) > 0
	view.Enabled = view.Configured && len(view.StatusCodes) > 0
	return view
}

func (v ImageFallbackSettings) storageKey() string {
	return fmt.Sprintf("image_http_fallback_%d_%d", v.GroupID, v.AccountID)
}

func (v ImageFallbackSwitches) allows(model string, status int) bool {
	return v.Enabled && imageFallbackStatus(status) && slices.Contains(v.StatusCodes, status) && slices.Contains(v.Models, model)
}

func (v ImageFallbackSwitches) clone() ImageFallbackSwitches {
	return ImageFallbackSwitches{v.Enabled, slices.Clone(v.StatusCodes), slices.Clone(v.Models)}
}

func (s *SettingService) readImageFallback(ctx context.Context) (ImageFallbackSettings, error) {
	view := imageFallbackDefaults(s.cfg)
	if !view.Configured || s.settingRepo == nil {
		return view, nil
	}
	raw, err := s.settingRepo.GetValue(ctx, view.storageKey())
	if errors.Is(err, ErrSettingNotFound) {
		return view, nil
	}
	if err != nil {
		return view, fmt.Errorf("read image fallback: %w", err)
	}
	var stored ImageFallbackSwitches
	if err = json.Unmarshal([]byte(raw), &stored); err != nil {
		return view, fmt.Errorf("read image fallback switches: %w", err)
	}
	// Drop stale routes on config changes. Never implicitly enable a new pair.
	allowed := view.Models
	view.Models = []string{}
	view.StatusCodes = []int{}
	for _, model := range allowed {
		if slices.Contains(stored.Models, model) {
			view.Models = append(view.Models, model)
		}
	}
	for _, status := range stored.StatusCodes {
		if imageFallbackStatus(status) && !slices.Contains(view.StatusCodes, status) {
			view.StatusCodes = append(view.StatusCodes, status)
		}
	}
	view.Enabled = stored.Enabled && len(view.StatusCodes) > 0 && len(view.Models) > 0
	return view, nil
}

func (s *SettingService) GetImageFallbackSettings(ctx context.Context) (ImageFallbackSettings, error) {
	c := &s.imageFallbackCache
	c.mu.Lock()
	defer c.mu.Unlock()
	view, err := s.readImageFallback(ctx)
	if err == nil {
		c.value = view.ImageFallbackSwitches.clone()
		c.expires = time.Now().Add(10 * time.Second)
	}
	return view, err
}

func (s *SettingService) SetImageFallbackSettings(ctx context.Context, scopeGroup, scopeAccount int64, choice ImageFallbackSwitches) (ImageFallbackSettings, error) {
	view := imageFallbackDefaults(s.cfg)
	invalid := func(msg string) (ImageFallbackSettings, error) {
		return ImageFallbackSettings{}, infraerrors.BadRequest("INVALID_IMAGE_FALLBACK", msg)
	}
	if !view.Configured || scopeGroup != view.GroupID || scopeAccount != view.AccountID {
		return invalid("Image fallback configuration changed. Reload the page.")
	}
	if choice.Enabled && (len(choice.StatusCodes) == 0 || len(choice.Models) == 0) {
		return invalid("Select at least one HTTP status and one image model")
	}
	for i, n := range choice.StatusCodes {
		if !imageFallbackStatus(n) || slices.Contains(choice.StatusCodes[:i], n) {
			return invalid("Invalid or duplicate upstream status")
		}
	}
	for i, m := range choice.Models {
		if !slices.Contains(view.Models, m) || slices.Contains(choice.Models[:i], m) {
			return invalid("Unknown or duplicate image model")
		}
	}
	if s.settingRepo == nil {
		return ImageFallbackSettings{}, errors.New("settings storage unavailable")
	}
	view.ImageFallbackSwitches = choice.clone()
	data, err := json.Marshal(view.ImageFallbackSwitches)
	if err != nil {
		return ImageFallbackSettings{}, err
	}
	c := &s.imageFallbackCache
	c.mu.Lock()
	defer c.mu.Unlock()
	if err = s.settingRepo.Set(ctx, view.storageKey(), string(data)); err != nil {
		return ImageFallbackSettings{}, fmt.Errorf("save image fallback: %w", err)
	}
	c.value = choice.clone()
	c.expires = time.Now().Add(10 * time.Second)
	return view, nil
}

// Consult storage only on an eligible error. Saves publish synchronously on
// this node. On a refresh failure retain the last known policy, initially off.
func (s *OpenAIGatewayService) imageFallbackEnabled(ctx context.Context, model string, status int) bool {
	svc := s.settingService
	if svc == nil || svc.settingRepo == nil {
		return imageFallbackDefaults(s.cfg).allows(model, status)
	}
	c := &svc.imageFallbackCache
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().After(c.expires) {
		child, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		view, err := svc.readImageFallback(child)
		if err != nil {
			c.expires = time.Now().Add(2 * time.Second)
		} else {
			c.value = view.ImageFallbackSwitches
			c.expires = time.Now().Add(10 * time.Second)
		}
	}
	return c.value.allows(model, status)
}
