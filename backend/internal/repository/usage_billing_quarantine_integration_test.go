//go:build integration

package repository

import (
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUsageBillingQuarantineRefusalIsolatesOnlyExhausted(t *testing.T) {
	r, c, u, _ := durableBillingFixture(t)
	ctx := t.Context()
	keys := stageBillingBatchFixture(t, r, c, u, 67)
	healthy, receipt := keys[65], keys[66]
	exec := func(q string, args ...any) { _, err := r.db.ExecContext(ctx, q, args...); require.NoError(t, err) }
	applied, err := r.ApplyStagedUsageBilling(ctx, receipt)
	require.NoError(t, err)
	require.True(t, applied.Result.Applied)
	exec(`UPDATE usage_billing_events SET attempts=CASE WHEN request_id=$1 THEN 59 ELSE 60 END,
 next_attempt_at=clock_timestamp()-interval '1 minute'`, healthy.RequestID)
	exec(`CREATE SEQUENCE rejected_writes;
 CREATE FUNCTION refuse_quarantine() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.failure_code='retry_exhausted' THEN
 PERFORM nextval('rejected_writes');
 RAISE EXCEPTION 'quarantine denied';
 END IF;
 RETURN NEW;
 END; $$;
 CREATE TRIGGER refuse_quarantine BEFORE UPDATE ON usage_billing_events FOR EACH ROW EXECUTE FUNCTION refuse_quarantine()`)
	// A whole page and the start of the next one are exhausted. Neither may
	// consume a live slot. A cache-only receipt remains eligible at 60.
	due, err := r.PendingUsageBilling(ctx, 64)
	require.ErrorIs(t, err, service.ErrUsageBillingQuarantine)
	require.ErrorContains(t, err, "quarantine denied")
	require.Equal(t, []service.UsageBillingEventKey{healthy, receipt}, due)
	require.Equal(t, time.Second, r.recoveryScan.delay)
	var firstWrites int
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT last_value FROM rejected_writes").Scan(&firstWrites))
	require.Equal(t, quarantineWriteBudget, firstWrites)
	for range 2 {
		due, err = r.PendingUsageBilling(ctx, 64)
		require.NoError(t, err)
		require.Equal(t, []service.UsageBillingEventKey{healthy, receipt}, due)
	}
	var writes int
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT last_value FROM rejected_writes").Scan(&writes))
	require.Equal(t, firstWrites, writes, "no writes during backoff")
	// Advance only the local retry clock. Rejection cannot pin the cursor.
	first := r.recoveryScan.exhaustedAfter.key
	r.recoveryScan.retryAt = time.Time{}
	due, err = r.PendingUsageBilling(ctx, 1)
	require.ErrorIs(t, err, service.ErrUsageBillingQuarantine)
	require.NotEqual(t, first, r.recoveryScan.exhaustedAfter.key)
	require.Equal(t, []service.UsageBillingEventKey{healthy}, due)
	require.Equal(t, 2*time.Second, r.recoveryScan.delay)
	due, err = r.PendingUsageBilling(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, []service.UsageBillingEventKey{receipt}, due)

	// Concurrent scanners can return the same keys. Claims are still fenced.
	finished := make(chan error, 4)
	for range 4 {
		go func() {
			other := &usageBillingRepository{db: r.db}
			page, e := other.PendingUsageBilling(ctx, 64)
			// SKIP LOCKED may leave this scanner no quarantine rows to update.
			if e != nil && !errors.Is(e, service.ErrUsageBillingQuarantine) {
				finished <- e
				return
			}
			for _, k := range page {
				if k != healthy && k != receipt {
					finished <- errors.New("exhausted key escaped")
					return
				}
				rec, e := other.RecoverStagedUsageBilling(ctx, k)
				if errors.Is(e, errStagedDeferred) {
					continue
				}
				if e != nil {
					finished <- e
					return
				}
				if rec.NeedsCache {
					if e = other.AcknowledgeUsageBillingCache(ctx, k); e != nil {
						finished <- e
						return
					}
				}
			}
			finished <- nil
		}()
	}
	for range 4 {
		assert.NoError(t, <-finished)
	}
	exec("DROP TRIGGER refuse_quarantine ON usage_billing_events")
	for range 3 {
		r.recoveryScan.retryAt = time.Time{}
		due, err = r.PendingUsageBilling(ctx, 64)
		require.NoError(t, err)
		require.Empty(t, due)
	}
	require.Zero(t, r.recoveryScan.delay)
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM usage_billing_events WHERE attempts=60 AND state='blocked' AND failure_code='retry_exhausted' AND result IS NULL AND payload IS NOT NULL)=65
 AND (SELECT count(*) FROM usage_billing_events WHERE state='complete')=2
 AND (SELECT count(*) FROM usage_billing_dedup)=2 AND (SELECT count(*) FROM usage_logs)=2
 AND (SELECT count(*) FROM usage_billing_quotes)=2
 AND (SELECT balance FROM users WHERE id=$1)=99.8 AND (SELECT quota_used FROM api_keys WHERE id=$2)=0.2`, c.UserID, c.APIKeyID).Scan(&ok))
	require.True(t, ok)
}

func TestUsageBillingQuarantineDatabaseFailureAndBackoff(t *testing.T) {
	r, c, u, _ := durableBillingFixture(t)
	ctx := t.Context()
	keys := stageBillingBatchFixture(t, r, c, u, 2)
	_, err := r.db.ExecContext(ctx, "UPDATE usage_billing_events SET attempts=60 WHERE request_id=$1", keys[0].RequestID)
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, `CREATE TABLE injected_state(code text);
 INSERT INTO injected_state VALUES('08006');
 CREATE FUNCTION billing_reject() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 RAISE EXCEPTION USING ERRCODE=(SELECT code FROM injected_state),MESSAGE='injected quarantine error';
 END; $$;
 CREATE TRIGGER billing_reject BEFORE UPDATE ON usage_billing_events FOR EACH ROW EXECUTE FUNCTION billing_reject()`)
	require.NoError(t, err)
	for _, code := range []string{"08006", "25006", "57P01"} {
		_, err = r.db.ExecContext(ctx, "UPDATE injected_state SET code=$1", code)
		require.NoError(t, err)
		due, e := r.PendingUsageBilling(ctx, 64)
		require.Empty(t, due)
		var pg *pq.Error
		require.ErrorAs(t, e, &pg)
		require.Equal(t, code, string(pg.Code))
		require.NotErrorIs(t, e, service.ErrUsageBillingQuarantine)
	}
	_, err = r.db.ExecContext(ctx, "UPDATE injected_state SET code='42501'")
	require.NoError(t, err)
	for _, seconds := range []time.Duration{1, 2, 4, 8, 16, 30, 30} {
		r.recoveryScan.retryAt = time.Time{}
		due, e := r.PendingUsageBilling(ctx, 64)
		require.ErrorIs(t, e, service.ErrUsageBillingQuarantine)
		require.Equal(t, keys[1:], due)
		require.Equal(t, seconds*time.Second, r.recoveryScan.delay)
	}
}

func TestUsageBillingQuarantineBadRowDoesNotPinSiblings(t *testing.T) {
	for _, code := range []string{"22003", "22P02", "P0001"} {
		t.Run(code, func(t *testing.T) {
			r, c, u, _ := durableBillingFixture(t)
			ctx := t.Context()
			exec := func(q string, args ...any) { _, err := r.db.ExecContext(ctx, q, args...); require.NoError(t, err) }
			bad := stageBillingBatchFixture(t, r, c, u, 129)
			exec("UPDATE usage_billing_events SET attempts=60,next_attempt_at=now()-interval '1 minute'")
			exec("UPDATE usage_billing_events SET next_attempt_at=now()-interval '2 minutes' WHERE request_id=$1", bad[0].RequestID)
			good := stageBillingBatchFixture(t, r, c, u, 2)
			rec, err := r.ApplyStagedUsageBilling(ctx, good[1])
			require.NoError(t, err)
			require.True(t, rec.Result.Applied)
			exec("UPDATE usage_billing_events SET attempts=61 WHERE state='applied'")
			exec("CREATE TABLE rejected(id text, code text)")
			exec("INSERT INTO rejected VALUES($1,$2)", bad[0].RequestID, code)
			exec(`CREATE FUNCTION reject_one() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.request_id=(SELECT id FROM rejected) THEN
 RAISE EXCEPTION USING ERRCODE=(SELECT code FROM rejected),MESSAGE='invalid event';
 END IF;
 RETURN NEW; END; $$;
 CREATE TRIGGER reject_one BEFORE UPDATE ON usage_billing_events FOR EACH ROW EXECUTE FUNCTION reject_one()`)
			for i, want := range []int{63, 127, 128, 128} {
				r.recoveryScan.retryAt = time.Time{}
				page, e := r.PendingUsageBilling(ctx, 64)
				require.Equal(t, good, page)
				if i == 0 || i == 3 {
					require.ErrorIs(t, e, service.ErrUsageBillingQuarantine)
					var pg *pq.Error
					require.ErrorAs(t, e, &pg)
					require.Equal(t, code, string(pg.Code))
				} else {
					require.NoError(t, e)
				}
				var count int
				require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*) FROM usage_billing_events WHERE state='blocked' AND attempts=60 AND failure_code='retry_exhausted' AND result IS NULL AND payload IS NOT NULL").Scan(&count))
				require.Equal(t, want, count)
			}
			exec("DROP TRIGGER reject_one ON usage_billing_events")
			r.recoveryScan.retryAt = time.Time{}
			page, e := r.PendingUsageBilling(ctx, 64)
			require.NoError(t, e)
			require.Equal(t, good, page)
			var intact bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM usage_billing_events WHERE state='blocked' AND attempts=60 AND payload IS NOT NULL AND result IS NULL)=129
 AND (SELECT count(*) FROM usage_logs)=1 AND (SELECT count(*) FROM usage_billing_dedup)=1 AND (SELECT count(*) FROM usage_billing_quotes)=1
 AND (SELECT balance FROM users WHERE id=$1)=99.9 AND (SELECT quota_used FROM api_keys WHERE id=$2)=0.1`, c.UserID, c.APIKeyID).Scan(&intact))
			require.True(t, intact)
		})
	}
}

// A hard per-cycle write cap alone would revisit the first bad keys forever.
// Leave a writable tail behind a dense prefix of permanently rejected rows.
func TestUsageBillingQuarantineBudgetResumesUnvisitedSuffix(t *testing.T) {
	r, c, u, _ := durableBillingFixture(t)
	ctx := t.Context()
	keys := stageBillingBatchFixture(t, r, c, u, 65)
	_, err := r.db.ExecContext(ctx, `UPDATE usage_billing_events SET attempts=CASE WHEN request_id=$1 THEN 60 ELSE 61 END,
 next_attempt_at=now()-CASE WHEN request_id=$1 THEN interval '1 minute' ELSE interval '2 minutes' END`, keys[64].RequestID)
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, `CREATE SEQUENCE write_count;
 CREATE FUNCTION count_writes() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN PERFORM nextval('write_count'); RETURN NULL; END; $$;
 CREATE TRIGGER count_writes BEFORE UPDATE ON usage_billing_events FOR EACH STATEMENT EXECUTE FUNCTION count_writes();
 CREATE FUNCTION check_prefix() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF OLD.attempts=61 THEN RAISE EXCEPTION 'prefix refusal'; END IF;
 RETURN NEW; END; $$;
 CREATE TRIGGER check_prefix BEFORE UPDATE ON usage_billing_events FOR EACH ROW EXECUTE FUNCTION check_prefix()`)
	require.NoError(t, err)
	var previous int
	for range 20 {
		r.recoveryScan.retryAt = time.Time{}
		page, e := r.PendingUsageBilling(ctx, 64)
		require.Empty(t, page)
		if e != nil {
			require.ErrorIs(t, e, service.ErrUsageBillingQuarantine)
		}
		var writes int
		var blocked bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT (SELECT last_value FROM write_count),state='blocked' AND attempts=60 AND payload IS NOT NULL AND result IS NULL FROM usage_billing_events WHERE request_id=$1`, keys[64].RequestID).Scan(&writes, &blocked))
		require.LessOrEqual(t, writes-previous, quarantineWriteBudget)
		previous = writes
		if blocked {
			return
		}
	}
	t.Fatal("writable suffix starved by rejected prefix")
}
