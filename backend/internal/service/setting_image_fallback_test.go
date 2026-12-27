package service

import (
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func imageFallbackTestConfig() *config.Config {
	cfg := &config.Config{}
	cfg.Gateway.ImageHTTPFallback = &config.ImageHTTPFallback{
		GroupID: 6, AccountID: 2, BaseURL: "https://backup.example/v1?ignored=true",
		StatusCodes: []int{400, 429, 502, 503},
		Routes:      []config.ImageHTTPRoute{{From: "gpt-image-2.6-flare", To: "gpt-image-2.6-flare-超分"}, {From: "gpt-image-2.6-sunburst", To: "gpt-image-2.6-sunburst-超分"}},
	}
	return cfg
}

func TestImageFallbackSettings(t *testing.T) {
	cfg := imageFallbackTestConfig()
	repo := &panelRateLimitSettingRepo{values: map[string]string{}}
	svc := NewSettingService(repo, cfg)
	g := &OpenAIGatewayService{settingService: svc, cfg: cfg}
	ctx := t.Context()
	v, err := svc.GetImageFallbackSettings(ctx)
	require.NoError(t, err)
	require.True(t, v.Configured)
	require.True(t, v.Enabled)
	require.Equal(t, "backup.example", v.Host)
	require.Equal(t, []int{400, 429, 502, 503}, v.StatusCodes)
	require.Len(t, v.Models, 2)
	flare, sun := v.Models[0], v.Models[1]
	for _, code := range v.StatusCodes {
		require.True(t, g.imageFallbackEnabled(ctx, flare, code))
	}
	require.False(t, g.imageFallbackEnabled(ctx, flare, 500))
	require.Equal(t, 1, repo.getValueCalls)
	choice := ImageFallbackSwitches{Enabled: true, StatusCodes: []int{503}, Models: []string{sun}}
	saved, err := svc.SetImageFallbackSettings(ctx, 6, 2, choice)
	require.NoError(t, err)
	saved.Models[0] = "altered"
	require.False(t, g.imageFallbackEnabled(ctx, sun, 400))
	require.True(t, g.imageFallbackEnabled(ctx, sun, 503))
	require.False(t, g.imageFallbackEnabled(ctx, flare, 503))
	other := NewSettingService(repo, cfg)
	reloaded, err := other.GetImageFallbackSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, choice, reloaded.ImageFallbackSwitches)
	choice.Enabled = false
	_, err = svc.SetImageFallbackSettings(ctx, 6, 2, choice)
	require.NoError(t, err)
	require.False(t, g.imageFallbackEnabled(ctx, sun, 503))
	other.imageFallbackCache.expires = time.Now().Add(-time.Second)
	require.False(t, (&OpenAIGatewayService{settingService: other, cfg: cfg}).imageFallbackEnabled(ctx, sun, 503))
	require.NotContains(t, repo.values[v.storageKey()], "backup.example")
}

func TestImageFallbackValidationAndLegacy(t *testing.T) {
	cfg := imageFallbackTestConfig()
	cfg.Gateway.LegacyImageHTTP400Fallback = cfg.Gateway.ImageHTTPFallback
	cfg.Gateway.ImageHTTPFallback = nil
	cfg.Gateway.LegacyImageHTTP400Fallback.StatusCodes = nil
	repo := &panelRateLimitSettingRepo{values: map[string]string{}}
	svc := NewSettingService(repo, cfg)
	view, err := svc.GetImageFallbackSettings(t.Context())
	require.NoError(t, err)
	require.Equal(t, []int{400}, view.StatusCodes)
	require.False(t, imageFallbackDefaults(nil).Configured)
	for _, bad := range []ImageFallbackSwitches{
		{true, []int{400, 400}, view.Models}, {true, []int{500}, view.Models}, {true, nil, view.Models},
		{true, []int{400}, nil}, {true, []int{400}, []string{"different"}}, {true, []int{400}, []string{view.Models[0], view.Models[0]}},
	} {
		_, err = svc.SetImageFallbackSettings(t.Context(), 6, 2, bad)
		require.Error(t, err)
	}
	for _, scope := range [][2]int64{{1, 2}, {6, 3}} {
		_, err = svc.SetImageFallbackSettings(t.Context(), scope[0], scope[1], view.ImageFallbackSwitches)
		require.Error(t, err)
	}
	require.Empty(t, repo.values)
	repo.getValueErr = errors.New("db offline")
	svc.imageFallbackCache.expires = time.Time{}
	g := &OpenAIGatewayService{settingService: svc, cfg: cfg}
	require.True(t, g.imageFallbackEnabled(t.Context(), view.Models[0], 400))
	fresh := &OpenAIGatewayService{settingService: NewSettingService(repo, cfg), cfg: cfg}
	require.False(t, fresh.imageFallbackEnabled(t.Context(), view.Models[0], 400))
}
