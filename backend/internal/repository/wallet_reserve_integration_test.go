//go:build integration

package repository

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Replay the size of the incident with synthetic monetary data. Both regular
// intake paths fail and every direct settlement is canceled before execution.
func TestWalletReserveBurstRestartSettlesOnce(t *testing.T) {
	ctx := t.Context()
	r, cmd, u, _ := durableBillingFixture(t)
	cfg := walletFixtureConfig(t, r)
	repo, stop := startWalletFixture(t, r, cfg)
	files, err := filepath.Glob(filepath.Join(cfg.Billing.UsageOutboxDirectory, "*.sqlite"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	local, err := sql.Open("sqlite", files[0])
	require.NoError(t, err)
	defer local.Close()
	_, err = local.ExecContext(ctx, `CREATE TRIGGER reject_synthetic_fallback BEFORE INSERT ON usage_outbox
  BEGIN SELECT RAISE(ABORT,'synthetic fallback outage'); END`)
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, `CREATE FUNCTION deny_primary() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN RAISE EXCEPTION 'synthetic primary outage'; END; $$;
  CREATE TRIGGER deny_primary BEFORE INSERT ON billing_wallet_journal FOR EACH ROW EXECUTE FUNCTION deny_primary()`)
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	const requests = 157
	cost := 0.01
	cmd.QuotedActualCost = &cost
	cmd.BalanceCost = cost
	cmd.APIKeyQuotaCost = cost
	u.ActualCost = cost
	u.TotalCost = cost
	var group sync.WaitGroup
	failures := make(chan error, requests)
	for i := range requests {
		group.Go(func() {
			c, usage := cmd, u
			c.RequestID = fmt.Sprintf("wallet-reserve-%d", i)
			usage.RequestID = c.RequestID
			_, err := repo.ApplyUsage(canceled, &c, &usage)
			failures <- err
		})
	}
	group.Wait()
	close(failures)
	for err := range failures {
		require.ErrorIs(t, err, context.Canceled)
	}
	stats := service.UsageBillingFailureStats()
	require.EqualValues(t, requests, stats.WalletIntake.Reserve.Staged)
	require.Zero(t, stats.WalletIntake.Reserve.Blocked)
	require.Zero(t, stats.WalletIntake.Unowned)
	stop()
	_, err = r.db.ExecContext(ctx, "DROP TRIGGER deny_primary ON billing_wallet_journal")
	require.NoError(t, err)
	_, err = local.ExecContext(ctx, "DROP TRIGGER reject_synthetic_fallback")
	require.NoError(t, err)
	repo, _ = startWalletFixture(t, &usageBillingRepository{db: r.db}, cfg)
	require.Eventually(t, func() bool {
		stats := service.UsageBillingFailureStats().WalletIntake.Reserve
		return stats.Pending == 0 && stats.Blocked == 0
	}, 45*time.Second, 100*time.Millisecond)
	cmd.RequestID = "wallet-reserve-0"
	u.RequestID = cmd.RequestID
	receipt, err := repo.ApplyUsage(ctx, &cmd, &u)
	require.NoError(t, err)
	require.True(t, receipt.Settled)
	require.False(t, receipt.Result.Applied)
	require.Eventually(t, func() bool {
		var ok bool
		err := r.db.QueryRowContext(ctx, `SELECT balance=98.43 AND
    (SELECT quota_used FROM api_keys WHERE id=$2)=1.57 AND
    (SELECT count(*) FROM usage_logs u
       JOIN usage_billing_dedup d USING(request_id,api_key_id)
       JOIN usage_billing_quotes q USING(request_id,api_key_id)
       WHERE u.user_id=$1 AND u.api_key_id=$2 AND q.debited_user_id=u.user_id
       AND q.wallet_debit=u.actual_cost AND d.request_fingerprint=q.request_fingerprint)=157 AND
    NOT EXISTS(SELECT FROM billing_balance_settlements WHERE user_id=$1)
    FROM users WHERE id=$1`, cmd.UserID, cmd.APIKeyID).Scan(&ok)
		return err == nil && ok
	}, 8*time.Second, 100*time.Millisecond)
}
