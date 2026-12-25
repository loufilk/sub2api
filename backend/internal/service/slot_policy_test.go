//go:build unit

package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

type testSlotPolicy struct {
	before, after AccountSlotPolicy
	err           error
}

func (r testSlotPolicy) ReadAccountSlotPolicy(_ context.Context, _ int64, confirm bool) (AccountSlotPolicy, error) {
	if confirm {
		return r.after, r.err
	}
	return r.before, nil
}

func TestSlotPolicyRollback(t *testing.T) {
	start := AccountSlotPolicy{Concurrency: 3, PoolID: 7, PoolLimit: 4}
	for _, tc := range []testSlotPolicy{
		{before: start, after: AccountSlotPolicy{Concurrency: 3}},
		{before: start, after: AccountSlotPolicy{Concurrency: 2, PoolID: 7, PoolLimit: 4}},
		{before: start, after: AccountSlotPolicy{Concurrency: 3, PoolID: 7, PoolLimit: 4, Paused: true}},
		{before: start, after: start, err: context.DeadlineExceeded},
		{before: AccountSlotPolicy{Concurrency: 3}, after: start},
	} {
		cache := &poolCacheTest{poolAcquire: true}
		cache.acquireResult = true
		svc := NewConcurrencyService(cache)
		svc.slotPolicies = tc
		res, err := svc.AcquireAccountSlot(t.Context(), 11, 2)
		if tc.err == nil {
			require.NoError(t, err)
			require.False(t, res.Acquired)
		} else {
			require.ErrorIs(t, err, tc.err)
		}
		require.Equal(t, []int64{11}, cache.releasedAccountIDs)
		if tc.before.PoolID != 0 {
			require.Equal(t, 1, cache.released)
		}
	}
}

type quotaLookupTestRepo struct {
	fakeQuotaRepo
	wait    chan struct{}
	failure error
}

func (r *quotaLookupTestRepo) GetByUserPlatform(context.Context, int64, string) (*UserPlatformQuotaRecord, error) {
	<-r.wait
	return r.rec, r.failure
}

func TestQuotaMissSharesWriteAndRejectsUnverifiedQuota(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &quotaLookupTestRepo{wait: make(chan struct{})}
		cache := &fakeFullCache{}
		svc := newServiceForPreflight(t, q, cache)
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				if err := svc.checkUserPlatformQuotaEligibility(t.Context(), 7, PlatformOpenAI); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		close(q.wait)
		wg.Wait()
		require.Equal(t, 1, cache.getSetCalls())
		down := &quotaLookupTestRepo{wait: q.wait, failure: errors.New("database offline")}
		svc = newServiceForPreflight(t, down, &fakeFullCache{})
		require.Error(t, svc.checkUserPlatformQuotaEligibility(t.Context(), 7, PlatformOpenAI))
	})
}
