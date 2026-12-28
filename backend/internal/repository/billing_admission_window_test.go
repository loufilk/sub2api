//go:build unit

package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type admissionWindowLoader struct {
	service.APIKeyRepository
	data  *service.APIKeyRateLimitData
	err   error
	reads int
}

func (l *admissionWindowLoader) GetRateLimitData(context.Context, int64) (*service.APIKeyRateLimitData, error) {
	l.reads++
	return l.data, l.err
}

func TestBillingAdmissionAfterLostWindowInvalidation(t *testing.T) {
	cache, _ := newMiniRedisCache(t)
	ctx := t.Context()
	require.NoError(t, cache.SetUserBalance(ctx, 1, 100))
	user := &service.User{ID: 1}
	key := &service.APIKey{ID: 7}
	now := time.Now()
	l := &admissionWindowLoader{data: &service.APIKeyRateLimitData{Usage5h: 9, Usage1d: 9, Usage7d: 9, Window5hStart: &now, Window1dStart: &now, Window7dStart: &now}}
	svc := service.NewBillingCacheService(cache, nil, nil, l, nil, nil, &config.Config{}, nil)
	defer svc.Stop()
	admit := func() error { return svc.CheckBillingEligibility(ctx, user, key, nil, nil, "") }
	require.NoError(t, admit())
	require.Zero(t, l.reads)
	require.NoError(t, cache.SetAPIKeyRateLimit(ctx, key.ID, &service.APIKeyRateLimitCacheData{Usage5h: 8, Usage1d: 8, Usage7d: 8, Window5h: now.Unix(), Window1d: now.Unix(), Window7d: now.Unix()}))
	for _, tc := range []struct {
		h, d, w float64
		want    error
	}{
		{9, 0, 0, service.ErrAPIKeyRateLimit5hExceeded},
		{0, 9, 0, service.ErrAPIKeyRateLimit1dExceeded},
		{0, 0, 9, service.ErrAPIKeyRateLimit7dExceeded},
	} {
		key.RateLimit5h, key.RateLimit1d, key.RateLimit7d = tc.h, tc.d, tc.w
		if err := admit(); !errors.Is(err, tc.want) {
			t.Errorf("stale window admitted a capped key: got %v, want %v", err, tc.want)
		}
	}
	l.data = nil
	for _, failure := range []error{nil, errors.New("database offline")} {
		l.err = failure
		if err := admit(); !errors.Is(err, service.ErrBillingServiceUnavailable) {
			t.Errorf("missing authoritative window allowed admission: %v", err)
		}
	}
	require.Equal(t, 5, l.reads)
}
