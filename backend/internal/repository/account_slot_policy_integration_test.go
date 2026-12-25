//go:build integration

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type slotPolicyHook struct {
	service.ConcurrencyCache
	afterGrant func()
}

func (s slotPolicyHook) AcquireAccountSlot(ctx context.Context, id int64, limit int, rid string) (bool, error) {
	ok, err := s.ConcurrencyCache.AcquireAccountSlot(ctx, id, limit, rid)
	if ok && err == nil && s.afterGrant != nil {
		s.afterGrant()
	}
	return ok, err
}

func TestSlotPolicyConcurrentEditReleasesLease(t *testing.T) {
	ctx := t.Context()
	a, err := integrationEntClient.Account.Create().SetName("slot-policy").SetPlatform(service.PlatformGateway).SetType(service.AccountTypeGateway).SetCredentials(map[string]any{}).SetStatus(service.StatusActive).SetSchedulable(true).SetConcurrency(4).Save(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = integrationDB.Exec("DELETE FROM accounts WHERE id=$1", a.ID) })
	repo := newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil)
	cache := NewConcurrencyCache(testRedis(t), 90, 60)
	change := func() {
		write, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		defer cancel()
		_, err := integrationDB.ExecContext(write, "UPDATE accounts SET concurrency=1 WHERE id=$1", a.ID)
		require.NoError(t, err, "the Redis call must not hold an accounts lock")
	}
	slots := service.ProvideConcurrencyService(slotPolicyHook{cache, change}, repo, nil, nil)
	r, err := slots.AcquireAccountSlot(ctx, a.ID, 4)
	require.NoError(t, err)
	require.False(t, r.Acquired)
	count, err := cache.GetAccountConcurrency(ctx, a.ID)
	require.NoError(t, err)
	require.Zero(t, count)

	tx, err := integrationDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "UPDATE accounts SET last_used_at=NOW() WHERE id=$1", a.ID)
	require.NoError(t, err)
	slots = service.ProvideConcurrencyService(cache, repo, nil, nil)
	held, err := slots.AcquireAccountSlot(ctx, a.ID, 4)
	require.NoError(t, err, "an ordinary last_used_at write must not block confirmation")
	require.True(t, held.Acquired)
	defer held.ReleaseFunc()
	denied, err := slots.AcquireAccountSlot(ctx, a.ID, 4)
	require.NoError(t, err)
	require.False(t, denied.Acquired)
}
