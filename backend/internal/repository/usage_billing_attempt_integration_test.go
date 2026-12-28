//go:build integration

package repository

import (
	"errors"
	"strconv"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Sequence values survive rollback. Count only statements that have already
// debited the wallet, not calls that failed during admission or row locking.
func TestBillingRepairDurableAttempt(t *testing.T) {
	for _, n := range []int{1, 2} {
		for _, start := range []int{0, 59, -1} {
			t.Run(strconv.Itoa(n)+"-"+strconv.Itoa(start), func(t *testing.T) {
				sustained := start < 0
				if sustained {
					start = 0
				}
				r, c, u, _ := durableBillingFixture(t)
				ctx := t.Context()
				var keys []service.UsageBillingEventKey
				for i := range n {
					c.RequestID = "attempt-" + strconv.Itoa(i)
					c.RequestFingerprint = ""
					u.RequestID = c.RequestID
					require.NoError(t, r.StageUsageBilling(ctx, &c, &u))
					keys = append(keys, service.UsageBillingEventKey{RequestID: c.RequestID, APIKeyID: c.APIKeyID})
				}
				_, err := r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=$1", start)
				require.NoError(t, err)
				_, err = r.db.ExecContext(ctx, `CREATE SEQUENCE actual_work;
 CREATE FUNCTION stop_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.state='applied' THEN
 IF (SELECT balance FROM users WHERE id=(NEW.payload #>> '{command,UserID}')::bigint) < 100 THEN
 PERFORM nextval('actual_work');
 END IF;
 RAISE EXCEPTION 'rollback after debit';
 ELSIF NEW.failure_code IN ('apply_failed','retry_exhausted') THEN
 IF TG_ARGV[0]::boolean THEN
 IF NOT pg_try_advisory_xact_lock(829341) THEN RAISE EXCEPTION 'refused accounting'; END IF;
 ELSE PERFORM pg_advisory_xact_lock(829341); END IF;
 END IF;
 RETURN NEW; END; $$;
 CREATE TRIGGER stop_delivery BEFORE UPDATE ON usage_billing_events FOR EACH ROW EXECUTE FUNCTION stop_delivery('`+strconv.FormatBool(sustained)+`')`)
				require.NoError(t, err)
				blocker, err := r.db.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer blocker.Rollback()
				if start == 59 || sustained {
					_, err = blocker.ExecContext(ctx, "SELECT pg_advisory_xact_lock(829341)")
					require.NoError(t, err)
				}
				apply := func() error {
					other := &usageBillingRepository{db: r.db, seedRollupBuckets: true}
					if n == 1 {
						if sustained {
							_, e := other.RecoverStagedUsageBilling(ctx, keys[0])
							return e
						}
						_, e := other.ApplyStagedUsageBilling(ctx, keys[0])
						return e
					}
					_, e := other.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(c.UserID, 10), keys)
					return e
				}
				if sustained {
					// Drive scans manually and advance only the fixture clock between attempts.
					for i := 0; i < 61; i++ {
						if i == 60 {
							require.NoError(t, blocker.Rollback())
						}
						_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET next_attempt_at=now() WHERE state='pending'")
						require.NoError(t, err)
						due, e := r.PendingUsageBilling(ctx, 32)
						require.NoError(t, e)
						if i < 60 {
							require.Len(t, due, n)
							e = apply()
							require.ErrorContains(t, e, "rollback after debit")
							require.ErrorContains(t, e, "refused accounting")
							due, e = r.PendingUsageBilling(ctx, 32)
							require.NoError(t, e)
							require.Empty(t, due)
						} else {
							require.Empty(t, due)
						}

					}
					var actual, blocked int
					require.NoError(t, r.db.QueryRowContext(ctx, "SELECT (SELECT last_value FROM actual_work),count(*) FROM usage_billing_events WHERE state='blocked' AND attempts=60 AND failure_code='retry_exhausted' AND payload IS NOT NULL AND result IS NULL").Scan(&actual, &blocked))
					if actual != 60 || blocked != n {
						t.Errorf("actual=%d blocked=%d", actual, blocked)
					}
					var clean bool
					require.NoError(t, r.db.QueryRowContext(ctx, "SELECT balance=100 AND NOT EXISTS(SELECT 1 FROM usage_billing_dedup) AND NOT EXISTS(SELECT 1 FROM usage_logs) AND NOT EXISTS(SELECT 1 FROM usage_billing_quotes) FROM users WHERE id=$1", c.UserID).Scan(&clean))
					require.True(t, clean)
					return
				}
				require.ErrorContains(t, apply(), "rollback after debit")
				_ = apply()
				require.NoError(t, blocker.Rollback())
				var work, count int
				var intact bool
				require.NoError(t, r.db.QueryRowContext(ctx, `SELECT (SELECT last_value FROM actual_work),
 (SELECT count(*) FROM usage_billing_events WHERE attempts=$1 AND payload IS NOT NULL AND result IS NULL AND next_attempt_at>clock_timestamp()),
 balance=100 AND NOT EXISTS(SELECT 1 FROM usage_billing_dedup) AND NOT EXISTS(SELECT 1 FROM usage_logs) AND NOT EXISTS(SELECT 1 FROM usage_billing_quotes) AND NOT EXISTS(SELECT 1 FROM api_keys WHERE quota_used<>0) FROM users WHERE id=$2`, start+1, c.UserID).Scan(&work, &count, &intact))
				require.True(t, intact)
				if work != 1 || count != n {
					t.Errorf("debit executions=%d protected events=%d want 1 and %d", work, count, n)
				}
				due, err := r.PendingUsageBilling(ctx, 32)
				require.NoError(t, err)
				require.Empty(t, due)
			})
		}
	}
}

func TestBillingRepairExpiredAttemptFencing(t *testing.T) {
	r, c, u, _ := durableBillingFixture(t)
	ctx := t.Context()
	keys := stageBillingBatchFixture(t, r, c, u, 2)
	owner := strconv.FormatInt(c.UserID, 10)
	first, err := r.reserveStagedAttempts(ctx, keys[:1])
	require.NoError(t, err)
	require.Equal(t, 1, first[keys[0]])
	other := &usageBillingRepository{db: r.db}
	busy, err := other.reserveStagedAttempts(ctx, keys[:1])
	require.NoError(t, err)
	require.Empty(t, busy)
	checkStale := func() {
		tx, e := r.db.BeginTx(ctx, nil)
		require.NoError(t, e)
		defer tx.Rollback()
		rows, e := readStagedBillingRows(ctx, tx, owner, keys[:1], first)
		require.NoError(t, e)
		require.Equal(t, "deferred", rows[keys[0]].state)
	}
	_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET next_attempt_at=now()")
	require.NoError(t, err)
	checkStale()
	// A busy local lane must not extend an expired lease and revive its owner.
	r.stagedLanes.owners = map[string][]*stagedBillingRequest{owner: nil}
	_, err = r.RecoverStagedUsageBilling(ctx, keys[0])
	require.NoError(t, err)
	delete(r.stagedLanes.owners, owner)
	checkStale()
	second, err := other.reserveStagedAttempts(ctx, keys[:1])
	require.NoError(t, err)
	require.Equal(t, 2, second[keys[0]])
	checkStale()
	late := errors.New("late failure")
	require.ErrorIs(t, r.finishStagedFailure(ctx, first, late, false), late)
	var current bool
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT attempts=2 AND failure_code='attempt_reserved' FROM usage_billing_events WHERE request_id=$1", keys[0].RequestID).Scan(&current))
	require.True(t, current)
	out, err := other.applyStagedUsageBillingBatch(ctx, owner, keys)
	require.NoError(t, err)
	require.Same(t, deferredStagedResult, out[0])
	require.True(t, out[1].Result.Applied)
	_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=59,next_attempt_at=now() WHERE state='pending'")
	require.NoError(t, err)
	rec, err := other.RecoverStagedUsageBilling(ctx, keys[0])
	require.NoError(t, err)
	require.True(t, rec.Result.Applied)
	replay, err := r.ApplyStagedUsageBilling(ctx, keys[0])
	require.NoError(t, err)
	require.True(t, replay.NeedsCache)
	require.False(t, replay.Result.Applied)
	var exact bool
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM usage_logs)=2 AND (SELECT count(*) FROM usage_billing_dedup)=2 AND balance=99.8 FROM users WHERE id=$1", c.UserID).Scan(&exact))
	require.True(t, exact)
}
