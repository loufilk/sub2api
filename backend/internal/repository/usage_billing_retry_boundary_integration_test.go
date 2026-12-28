//go:build integration

package repository

import (
	"strconv"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestBillingRepairStagedRetryBoundary(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "batch"}[batch], func(t *testing.T) {
			r, c, u, _ := durableBillingFixture(t)
			ctx := t.Context()
			var keys []service.UsageBillingEventKey
			for i := range map[bool]int{false: 1, true: 2}[batch] {
				c.RequestID = "staged-retry-" + strconv.Itoa(i)
				u.RequestID = c.RequestID
				c.RequestFingerprint = ""
				require.NoError(t, r.StageUsageBilling(ctx, &c, &u))
				keys = append(keys, service.UsageBillingEventKey{RequestID: c.RequestID, APIKeyID: c.APIKeyID})
			}
			_, err := r.db.ExecContext(ctx, `UPDATE usage_billing_events SET attempts=58;
            CREATE FUNCTION fail_retry() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected usage failure'; END; $$;
            CREATE TRIGGER fail_retry BEFORE INSERT ON usage_logs FOR EACH ROW EXECUTE FUNCTION fail_retry()`)
			require.NoError(t, err)
			apply := func() error {
				if batch {
					_, e := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(c.UserID, 10), keys)
					return e
				}
				_, e := r.RecoverStagedUsageBilling(ctx, keys[0])
				return e
			}
			for n := 59; n <= 61; n++ {
				if n == 60 {
					_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET next_attempt_at=now()")
					require.NoError(t, err)
				}
				err := apply()
				if n <= 60 {
					require.ErrorContains(t, err, "injected usage failure")
				}
				for _, k := range keys {
					var state, code string
					var attempts int
					var intact bool
					require.NoError(t, r.db.QueryRowContext(ctx, `SELECT state, failure_code, attempts, payload IS NOT NULL AND result IS NULL FROM usage_billing_events WHERE request_id=$1 AND api_key_id=$2`, k.RequestID, k.APIKeyID).Scan(&state, &code, &attempts, &intact))
					require.True(t, intact)
					require.Equal(t, min(n, 60), attempts)
					if n == 59 {
						require.Equal(t, "pending", state)
						require.Equal(t, "apply_failed", code)
					} else {
						if state != "blocked" || code != "retry_exhausted" {
							t.Errorf("attempt %d retained state=%s code=%s", n, state, code)
						}
					}
				}
			}
			_, err = r.db.ExecContext(ctx, "UPDATE usage_billing_events SET next_attempt_at=NOW()")
			require.NoError(t, err)
			due, err := r.PendingUsageBilling(ctx, 32)
			require.NoError(t, err)
			require.Empty(t, due)
			var unchanged bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100 AND NOT EXISTS(SELECT 1 FROM usage_billing_dedup) AND NOT EXISTS(SELECT 1 FROM usage_logs) AND NOT EXISTS(SELECT 1 FROM usage_billing_quotes) FROM users WHERE id=$1`, c.UserID).Scan(&unchanged))
			require.True(t, unchanged)
		})
	}
}
