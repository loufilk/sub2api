//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type committedWindowCache struct {
	billingCacheWorkerStub
	usage         float64
	invalidations int
	fail          error
}

func (c *committedWindowCache) UpdateAPIKeyRateLimitUsage(_ context.Context, _ int64, delta float64) error {
	c.usage += delta
	return nil
}
func (c *committedWindowCache) InvalidateAPIKeyRateLimit(context.Context, int64) error {
	c.invalidations++
	return c.fail
}

func TestCommittedRateLimitNeverAddsToRefilledWindow(t *testing.T) {
	for _, team := range []bool{false, true} {
		for _, ack := range []bool{false, true} {
			cache := &committedWindowCache{usage: 9}
			key := &APIKey{ID: 7, RateLimit5h: 10}
			if team {
				id := int64(3)
				key.TeamID = &id
			}
			deps := &billingDeps{billingCacheService: &BillingCacheService{cache: cache}, deferredService: &DeferredService{}}
			p := &postUsageBillingParams{APIKey: key, Cost: &CostBreakdown{ActualCost: 1}, Account: &Account{ID: 1}, waitForCache: ack}
			// Another admission already reloaded the post-commit 8+1 from SQL.
			res := &UsageBillingApplyResult{Applied: true}
			require.NoError(t, finalizePostUsageBilling(t.Context(), p, deps, res))
			require.Equal(t, 9.0, cache.usage)
			require.Equal(t, 1, cache.invalidations)
			cache.fail = errors.New("redis unavailable")
			require.ErrorIs(t, finalizePostUsageBilling(t.Context(), p, deps, res), cache.fail)
		}
	}
}
