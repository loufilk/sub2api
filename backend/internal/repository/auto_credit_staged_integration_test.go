//go:build vipcreditintegration

package repository

import (
	"context"
	"fmt"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestVipCreditStagedUsageRollbackAndRecovery(t *testing.T) {
	ctx := context.Background()
	db := creditDB(t)
	uid := creditUser(t, db, "0")
	configureCredit(t, db, uid, "10", "2", "4")
	_, err := NewAutoCreditRepository(db).Save(ctx, uid, uid, service.AutoCreditPatch{Version: 1, NotifyEmail: boolPtr(true)})
	require.NoError(t, err)
	var key, account int64
	require.NoError(t, db.QueryRow(`INSERT INTO api_keys(user_id,key,name) VALUES($1,$2,'staged') RETURNING id`, uid, fmt.Sprintf("sk-vip-staged-%d", uid)).Scan(&key))
	require.NoError(t, db.QueryRow(`INSERT INTO accounts(name,platform,type,credentials) VALUES($1,'openai','apikey','{}') RETURNING id`, fmt.Sprintf("credit-account-%d", uid)).Scan(&account))
	cmd := service.UsageBillingCommand{RequestID: fmt.Sprintf("vip-staged-%d", uid), UserID: uid, APIKeyID: key, AccountID: account, BalanceCost: 0.25, APIKeyQuotaCost: 0.25}
	usage := service.UsageLog{RequestID: cmd.RequestID, UserID: uid, APIKeyID: key, AccountID: account, Model: "fixture-model", ActualCost: 0.25, TotalCost: 0.25, CreatedAt: time.Now().UTC()}
	repo := &usageBillingRepository{db: db}
	require.NoError(t, repo.StageUsageBilling(ctx, &cmd, &usage))
	name := fmt.Sprintf("vip_credit_failure_%d", uid)
	_, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.request_id=%s THEN RAISE EXCEPTION 'injected usage failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER %s BEFORE INSERT ON usage_logs FOR EACH ROW EXECUTE FUNCTION %s()`, name, pq.QuoteLiteral(cmd.RequestID), name, name))
	require.NoError(t, err)
	cleanup := func() {
		_, e := db.ExecContext(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON usage_logs; DROP FUNCTION IF EXISTS %s()`, name, name))
		require.NoError(t, e)
	}
	t.Cleanup(cleanup)
	event := service.UsageBillingEventKey{RequestID: cmd.RequestID, APIKeyID: key}
	var earliest, deadline time.Time
	require.NoError(t, db.QueryRowContext(ctx, "SELECT clock_timestamp() + interval '30 seconds'").Scan(&earliest))
	_, err = repo.ApplyStagedUsageBilling(ctx, event)
	require.ErrorContains(t, err, "injected usage failure")
	// Bound the deadline with the database clock, independent of client skew.
	require.NoError(t, db.QueryRowContext(ctx, `SELECT next_attempt_at FROM usage_billing_events
		WHERE request_id=$1 AND api_key_id=$2 AND attempts=1 AND state='pending' AND failure_code='apply_failed'
		  AND next_attempt_at BETWEEN $3 AND clock_timestamp()+interval '30 seconds'`,
		cmd.RequestID, key, earliest).Scan(&deadline))
	var balance string
	var count int
	require.NoError(t, db.QueryRow(`SELECT balance::text FROM users WHERE id=$1`, uid).Scan(&balance))
	require.Equal(t, "0.00000000", balance)
	for _, table := range []string{"auto_credit_ledger", "auto_credit_cache_outbox"} {
		require.NoError(t, db.QueryRow(`SELECT count(*) FROM `+table+` WHERE user_id=$1`, uid).Scan(&count))
		require.Zero(t, count, "money/cache receipt must rollback together")
	}
	cleanup()
	require.Zero(t, emailReceiptCount(t, db, uid), "late usage failure must roll back mail with the ledger")
	// Removing the fault must not bypass the persisted retry deadline.
	result, err := repo.ApplyStagedUsageBilling(ctx, event)
	require.ErrorIs(t, err, errStagedDeferred)
	require.True(t, service.BillingRemainsRecoverable(err))
	require.Nil(t, result)
	// Advance only this event, and only if early admission left it intact.
	var attempts int
	require.NoError(t, db.QueryRowContext(ctx, `UPDATE usage_billing_events
		SET next_attempt_at=clock_timestamp()
		WHERE request_id=$1 AND api_key_id=$2 AND state='pending' AND failure_code='apply_failed'
		  AND next_attempt_at=$3 AND next_attempt_at>clock_timestamp() AND payload IS NOT NULL AND result IS NULL
		  AND NOT EXISTS (SELECT 1 FROM usage_logs WHERE request_id=$1 AND api_key_id=$2)
		  AND (SELECT quota_used FROM api_keys WHERE id=$2)=0
		RETURNING attempts`, cmd.RequestID, key, deadline).Scan(&attempts))
	require.Equal(t, 1, attempts)
	result, err = repo.ApplyStagedUsageBilling(ctx, event)
	require.NoError(t, err)
	require.True(t, result.Result.Applied)
	require.True(t, result.Result.AutoCreditIssued)
	require.Equal(t, 1, emailReceiptCount(t, db, uid))
	result, err = repo.ApplyStagedUsageBilling(ctx, event)
	require.NoError(t, err)
	require.False(t, result.Result.Applied)
	require.NoError(t, db.QueryRowContext(ctx, `SELECT attempts FROM usage_billing_events
		WHERE request_id=$1 AND api_key_id=$2 AND state='applied' AND result IS NOT NULL
		  AND (SELECT quota_used FROM api_keys WHERE id=$2)=0.25`, cmd.RequestID, key).Scan(&attempts))
	require.Equal(t, 1, attempts, "the successful attempt and replay must not add failures")
	require.Equal(t, 1, emailReceiptCount(t, db, uid))
	require.NoError(t, db.QueryRow(`SELECT balance::text FROM users WHERE id=$1`, uid).Scan(&balance))
	require.Equal(t, "1.75000000", balance)
	require.NoError(t, db.QueryRow(`SELECT count(*) FROM usage_logs WHERE user_id=$1`, uid).Scan(&count))
	require.Equal(t, 1, count)
	state, err := NewAutoCreditRepository(db).Get(ctx, uid, "all")
	require.NoError(t, err)
	require.Len(t, state.Entries, 1)
	require.EqualValues(t, 1, state.Entries[0].Epoch)
}
