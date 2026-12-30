//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestBillingRepairContinuationAndCrossGroupReservation(t *testing.T) {
	c := newInflightTestGinContext()
	res := new(service.InflightReservation)
	base := service.WithInflightReservation(c.Request.Context(), res)
	c.Request = c.Request.WithContext(base)
	selected := service.WithGeminiResponsesContinuation(t.Context(), 17)
	key := &service.APIKey{}
	_, next, _, _, _, _, changed := new(GatewayHandler).syncSelectionEffectiveGroup(c, key, key, base, service.ChannelMappingResult{}, "model", "model", false, nil, &service.AccountSelectionResult{EffectiveGroup: &service.Group{ID: 8}, SelectionCtx: selected})
	require.True(t, changed)
	if service.InflightReservationFromContext(next) != res {
		t.Fatal("group selection lost the original inflight reservation")
	}
	require.Same(t, res, service.InflightReservationFromContext(c.Request.Context()))
	require.Equal(t, int64(17), service.GeminiResponsesContinuationAccount(next))
}

type videoQuotaInvalidationProbe struct {
	service.BillingCache
	deletes int
}

func (p *videoQuotaInvalidationProbe) DeleteUserPlatformQuotaCache(context.Context, int64, string) error {
	p.deletes++
	return nil
}

func TestBillingRepairVideoQuotaMissPreservesSentinel(t *testing.T) {
	probe := &videoQuotaInvalidationProbe{}
	cache := service.NewBillingCacheService(probe, nil, nil, nil, nil, nil, &config.Config{}, nil)
	defer cache.Stop()
	h := &OpenAIGatewayHandler{billingCacheService: cache}
	v := &service.VideoPrecharge{}
	v.Event.Command = service.UsageBillingCommand{UserID: 1, PlatformQuotaPlatform: "openai", PlatformQuotaCost: 2}
	for _, state := range []string{"reserved", "settled", "refunded"} {
		v.State = state
		require.True(t, h.invalidateVideoFunding(t.Context(), &videoPrechargeMemory{}, v))
	}
	if probe.deletes != 0 {
		t.Fatalf("quota miss deleted sentinel %d times", probe.deletes)
	}
	require.NoError(t, json.Unmarshal([]byte(`{"PlatformQuotaApplied":true}`), v))
	require.True(t, h.invalidateVideoFunding(t.Context(), &videoPrechargeMemory{}, v))
	require.Equal(t, 1, probe.deletes)
}
