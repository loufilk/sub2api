//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type windowSnapshotLoader struct {
	service.APIKeyRepository
	usage     float64
	afterRead func()
}

func (l *windowSnapshotLoader) GetRateLimitData(context.Context, int64) (*service.APIKeyRateLimitData, error) {
	now := time.Now()
	v := l.usage
	if f := l.afterRead; f != nil {
		l.afterRead = nil
		f()
	}
	return &service.APIKeyRateLimitData{Usage5h: v, Usage1d: v, Usage7d: v, Window5hStart: &now, Window1dStart: &now, Window7dStart: &now}, nil
}

func TestRateLimitLateSnapshotAfterInvalidation(t *testing.T) {
	for _, refill := range []bool{false, true} {
		cache, _ := newMiniRedisCache(t)
		writer := &billingCache{rdb: cache.rdb}
		ctx := t.Context()
		loader := &windowSnapshotLoader{usage: 8}
		svc := service.NewBillingCacheService(cache, nil, nil, loader, nil, nil, &config.Config{}, nil)
		t.Cleanup(svc.Stop)
		require.NoError(t, cache.SetUserBalance(ctx, 1, 100))
		key := &service.APIKey{ID: 7, RateLimit5h: 9}
		check := func() error { return svc.CheckBillingEligibility(ctx, &service.User{ID: 1}, key, nil, nil, "") }
		loader.afterRead = func() {
			loader.usage = 9
			require.NoError(t, writer.InvalidateAPIKeyRateLimit(ctx, key.ID))
			if refill {
				require.ErrorIs(t, check(), service.ErrAPIKeyRateLimit5hExceeded)
			}
		}
		require.NoError(t, check())
		if err := check(); err == nil {
			t.Errorf("late pre-commit snapshot allowed a request at the cap (refill=%t)", refill)
		} else {
			require.ErrorIs(t, err, service.ErrAPIKeyRateLimit5hExceeded)
		}
		data, err := cache.GetAPIKeyRateLimit(ctx, key.ID)
		require.NoError(t, err)
		require.Equal(t, []float64{9, 9, 9}, []float64{data.Usage5h, data.Usage1d, data.Usage7d})
	}
}
