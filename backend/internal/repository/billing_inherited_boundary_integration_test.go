//go:build integration

package repository

import (
	"strconv"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestBillingRepairInheritedAttempts(t *testing.T) {
	for _, path := range []string{"scan", "direct", "stale_scan", "concurrent", "mixed"} {
		t.Run(path, func(t *testing.T) {
			r, c, u, _ := durableBillingFixture(t)
			ctx := t.Context()
			stage := func(id string, attempts int) service.UsageBillingEventKey {
				c.RequestID = id
				c.RequestFingerprint = ""
				u.RequestID = id
				require.NoError(t, r.StageUsageBilling(ctx, &c, &u))
				_, err := r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=$1,next_attempt_at=now() WHERE request_id=$2", attempts, id)
				require.NoError(t, err)
				return service.UsageBillingEventKey{RequestID: id, APIKeyID: c.APIKeyID}
			}
			key := stage("exhausted", 61)
			var payload string
			require.NoError(t, r.db.QueryRowContext(ctx, "SELECT payload::text FROM usage_billing_events WHERE request_id=$1", key.RequestID).Scan(&payload))
			charges := 0
			switch path {
			case "scan":
				due, err := r.PendingUsageBilling(ctx, 1)
				require.NoError(t, err)
				require.Empty(t, due)
			case "direct":
				rec, err := r.ApplyStagedUsageBilling(ctx, key)
				require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
				require.Nil(t, rec)
			case "stale_scan":
				// Selection is not a lease. Another process can use the last attempt
				// before this worker reaches the monetary claim.
				_, err := r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=59")
				require.NoError(t, err)
				due, err := r.PendingUsageBilling(ctx, 1)
				require.NoError(t, err)
				require.Equal(t, []service.UsageBillingEventKey{key}, due)
				_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=61")
				require.NoError(t, err)
				rec, err := r.RecoverStagedUsageBilling(ctx, due[0])
				require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
				require.Nil(t, rec)
			case "concurrent":
				// Different processes do not share the in-memory owner lane.
				errs := make(chan error, 2)
				for range 2 {
					go func() {
						other := &usageBillingRepository{db: r.db}
						_, err := other.RecoverStagedUsageBilling(ctx, key)
						errs <- err
					}()
				}
				first, second := <-errs, <-errs
				require.ErrorIs(t, first, service.ErrUsageBillingRequestConflict)
				require.ErrorIs(t, second, service.ErrUsageBillingRequestConflict)
			case "mixed":
				last := stage("last", 59)
				boundary := stage("boundary", 60)
				out, err := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(c.UserID, 10), []service.UsageBillingEventKey{key, last, boundary})
				require.NoError(t, err)
				require.Len(t, out, 3)
				require.Nil(t, out[0])
				require.NotNil(t, out[1])
				require.True(t, out[1].Result.Applied)
				require.Nil(t, out[2])
				charges = 1
				_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=61 WHERE state='applied'")
				require.NoError(t, err)
				due, err := r.PendingUsageBilling(ctx, 32)
				require.NoError(t, err)
				require.Equal(t, []service.UsageBillingEventKey{last}, due)
				replay, err := r.RecoverStagedUsageBilling(ctx, last)
				require.NoError(t, err)
				require.True(t, replay.NeedsCache)
				require.False(t, replay.Result.Applied)
			}
			var intact bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT state='blocked' AND attempts=61 AND failure_code='retry_exhausted' AND result IS NULL AND payload::text=$2 FROM usage_billing_events WHERE request_id=$1`, key.RequestID, payload).Scan(&intact))
			require.True(t, intact)
			var balance, quota float64
			var logs, claims int
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT u.balance,k.quota_used,(SELECT count(*) FROM usage_logs),(SELECT count(*) FROM usage_billing_dedup) FROM users u JOIN api_keys k ON k.user_id=u.id WHERE k.id=$1`, c.APIKeyID).Scan(&balance, &quota, &logs, &claims))
			require.Equal(t, float64(100-charges), balance)
			require.Equal(t, float64(charges), quota)
			require.Equal(t, charges, logs)
			require.Equal(t, charges, claims)
		})
	}
}
