//go:build integration

package repository

import (
	"context"
	"errors"
	"strconv"

	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestBillingRepairBackoffAgainstOrderedClaim(t *testing.T) {
	r, c, u, _ := durableBillingFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var keys []service.UsageBillingEventKey
	for _, id := range []string{"b", "a"} {
		c.RequestID, u.RequestID, c.RequestFingerprint = id, id, ""
		require.NoError(t, r.StageUsageBilling(ctx, &c, &u))
		keys = append(keys, service.UsageBillingEventKey{RequestID: id, APIKeyID: c.APIKeyID})
	}
	// Force the real batch to fail before acquiring any event locks.
	_, err := r.db.ExecContext(ctx, `UPDATE usage_billing_events SET attempts=59;
 ALTER TABLE account_usage_financial_pending RENAME TO unavailable_pending`)
	require.NoError(t, err)
	r.seedRollupBuckets = true
	tx, err := r.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	// Pause a claimant after locking a. Its next ordered lock is b.
	_, err = tx.ExecContext(ctx, "SELECT request_id FROM usage_billing_events WHERE request_id='a' FOR UPDATE")
	require.NoError(t, err)
	owner := strconv.FormatInt(c.UserID, 10)
	done := make(chan error, 1)
	go func() { _, e := r.applyStagedUsageBillingBatch(ctx, owner, keys); done <- e }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting)
		return err == nil && waiting
	}, 1500*time.Millisecond, 5*time.Millisecond)
	_, claimErr := readStagedBillingRows(ctx, tx, owner, keys, nil)
	require.NoError(t, tx.Rollback())
	backoffErr := <-done
	var pg *pq.Error
	if errors.As(claimErr, &pg) {
		t.Errorf("claim SQLSTATE %s: %v", pg.Code, claimErr)
	}
	require.NoError(t, claimErr)
	require.ErrorContains(t, backoffErr, "account_usage_financial_pending")
	var count int
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*) FROM usage_billing_events WHERE attempts=60 AND state='blocked' AND failure_code='retry_exhausted' AND payload IS NOT NULL AND result IS NULL`).Scan(&count))
	require.Equal(t, 2, count)
	var intact bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100 AND NOT EXISTS (SELECT 1 FROM usage_billing_dedup) AND NOT EXISTS (SELECT 1 FROM usage_logs) FROM users WHERE id=$1`, c.UserID).Scan(&intact))
	require.True(t, intact)
}

// A locked first row prevents the entire reservation, even for an unlocked
// peer. A canceled statement is not evidence that the counter advanced.
func TestBillingRepairBackoffLockTimeout(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "batch"}[batch], func(t *testing.T) {
			r, c, u, _ := durableBillingFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var keys []service.UsageBillingEventKey
			for _, id := range []string{"a", "b"} {
				c.RequestID, u.RequestID, c.RequestFingerprint = id, id, ""
				require.NoError(t, r.StageUsageBilling(ctx, &c, &u))
				keys = append(keys, service.UsageBillingEventKey{RequestID: id, APIKeyID: c.APIKeyID})
				if !batch {
					break
				}
			}
			_, err := r.db.ExecContext(ctx, `UPDATE usage_billing_events SET attempts=59,next_attempt_at=NOW();
 ALTER TABLE account_usage_financial_pending RENAME TO unavailable_pending`)
			require.NoError(t, err)
			r.seedRollupBuckets = true
			tx, err := r.db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "SELECT request_id FROM usage_billing_events WHERE request_id='a' FOR UPDATE")
			require.NoError(t, err)
			apply := func() error {
				short, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
				defer cancel()
				if batch {
					_, e := r.applyStagedUsageBillingBatch(short, strconv.FormatInt(c.UserID, 10), keys)
					return e
				}
				_, e := r.RecoverStagedUsageBilling(short, keys[0])
				return e
			}
			for range 2 {
				require.Error(t, apply())
				var pending int
				require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*) FROM usage_billing_events WHERE attempts=59 AND state='pending' AND next_attempt_at<=NOW() AND payload IS NOT NULL AND result IS NULL`).Scan(&pending))
				require.Equal(t, len(keys), pending)
			}
			require.NoError(t, tx.Rollback())
			due, err := r.PendingUsageBilling(ctx, 32)
			require.NoError(t, err)
			require.Len(t, due, len(keys))
			// Only the next independently failed claim can advance the counter.
			require.ErrorContains(t, apply(), "account_usage_financial_pending")
			var blocked int
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*) FROM usage_billing_events WHERE attempts=60 AND state='blocked' AND failure_code='retry_exhausted' AND payload IS NOT NULL AND result IS NULL`).Scan(&blocked))
			require.Equal(t, len(keys), blocked)
			var intact bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100 AND NOT EXISTS (SELECT 1 FROM usage_billing_dedup) AND NOT EXISTS (SELECT 1 FROM usage_logs) AND NOT EXISTS (SELECT 1 FROM usage_billing_quotes) FROM users WHERE id=$1`, c.UserID).Scan(&intact))
			require.True(t, intact)
		})
	}
}
