//go:build integration

package repository

import (
	"database/sql"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	redisclient "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestBillingRepairDrainReceipt(t *testing.T) {
	for _, path := range []string{"direct", "unknown", "worker-first", "restart"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			r, c, u, _ := durableBillingFixture(t)
			_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=12,balance_notify_enabled=true WHERE id=$1", c.UserID)
			require.NoError(t, err)
			_, err = r.db.ExecContext(ctx, "INSERT INTO auto_credit_config(user_id,enabled,threshold,amount,cap) VALUES($1,true,5,2,10)", c.UserID)
			require.NoError(t, err)
			w := repairWallet{c, u}
			early, late := w.call(ctx, "early", "openai", 3), w.call(ctx, "late", "openai", 1)
			r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			queued, err := r.ApplyUsage(ctx, early.cmd, early.usage)
			require.NoError(t, err)
			require.True(t, queued.Result.BalanceQueued)
			r.EnableBalanceMerge(service.BalanceMergeScope{})
			// A simultaneous worker neither sees the uncommitted result nor re-debits
			// the locked queue. Rolling back restores the queue without a receipt.
			tx := repairBegin(t, ctx, r.db)
			require.NoError(t, drainCreditWallet(ctx, tx, c.UserID))
			pending, err := r.FlushBalanceSettlements(ctx)
			require.NoError(t, err)
			require.Empty(t, pending.Results)
			require.NoError(t, tx.Rollback())
			var count int
			require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*) FROM billing_balance_drain_receipts").Scan(&count))
			require.Zero(t, count)
			if path == "worker-first" {
				batch, err := r.FlushBalanceSettlements(ctx)
				require.NoError(t, err)
				require.Len(t, batch.Results, 1)
				require.Zero(t, batch.Results[0].DrainID)
				require.Equal(t, 9., batch.Results[0].NewBalance)
			}
			writer := r
			if path == "unknown" {
				cfg := walletFixtureConfig(t, r)
				connector, e := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
				require.NoError(t, e)
				db := sql.OpenDB(&repairLostReply{Connector: connector})
				defer db.Close()
				writer = &usageBillingRepository{db: db, seedRollupBuckets: true}
			}
			rec, err := writer.ApplyUsage(ctx, late.cmd, late.usage)
			if path == "unknown" {
				require.ErrorIs(t, err, service.ErrUsageBillingOutcomeUnknown)
			} else {
				require.NoError(t, err)
				require.Equal(t, 8., *rec.Result.NewBalance)
			}
			replay, err := r.ApplyUsage(ctx, late.cmd, late.usage)
			require.NoError(t, err)
			require.False(t, replay.Result.Applied)
			repairDrained(t, ctx, r.db)
			before := repairSnapshot(t, ctx, r.db)
			if path == "restart" {
				redis := NewBillingCache(testRedis(t))
				require.NoError(t, redis.SetUserBalance(ctx, c.UserID, 12))
				cache := service.NewBillingCacheService(redis, nil, nil, nil, nil, nil, &config.Config{}, nil)
				defer cache.Stop()
				worker := service.ProvideUsageRecordWorkerPool(&config.Config{}, &usageBillingRepository{db: r.db}, cache, nil, nil)
				defer worker.Stop()
				require.Eventually(t, func() bool {
					return r.db.QueryRowContext(ctx, "SELECT count(*) FROM billing_balance_drain_receipts").Scan(&count) == nil && count == 0
				}, 6*time.Second, 25*time.Millisecond)
				_, err = redis.GetUserBalance(ctx, c.UserID)
				require.ErrorIs(t, err, redisclient.Nil)
			} else {
				batch, err := r.FlushBalanceSettlements(ctx)
				require.NoError(t, err)
				if path == "worker-first" {
					require.Empty(t, batch.Results)
				} else {
					require.Len(t, batch.Results, 1)
					item := batch.Results[0]
					require.Positive(t, item.DrainID)
					require.True(t, item.Notify)
					require.Equal(t, 12., *item.BalanceBefore)
					require.Equal(t, 9., item.NewBalance)
					require.Equal(t, service.UsageBillingEventKey{RequestID: "early", APIKeyID: c.APIKeyID}, item.LastKey)
					batch, err = r.FlushBalanceSettlements(ctx)
					require.NoError(t, err)
					require.Empty(t, batch.Results)
					_, err = r.db.ExecContext(ctx, "UPDATE billing_balance_drain_receipts SET available_at=now()")
					require.NoError(t, err)
					batch, err = r.FlushBalanceSettlements(ctx)
					require.NoError(t, err)
					require.Equal(t, []service.BalanceSettlementResult{item}, batch.Results)
					require.NoError(t, r.AcknowledgeBalanceDrains(ctx, []int64{item.DrainID}))
					require.NoError(t, r.AcknowledgeBalanceDrains(ctx, []int64{item.DrainID}))
				}
			}
			batch, err := r.FlushBalanceSettlements(ctx)
			require.NoError(t, err)
			require.Empty(t, batch.Results)
			require.Equal(t, before, repairSnapshot(t, ctx, r.db))
			var ok bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=8 AND (SELECT count(*) FROM usage_billing_dedup)=2
 AND (SELECT count(*) FROM usage_logs)=2 AND (SELECT sum(wallet_debit) FROM usage_billing_quotes)=4
 AND NOT EXISTS (SELECT 1 FROM auto_credit_ledger) FROM users WHERE id=$1`, c.UserID).Scan(&ok))
			require.True(t, ok)
		})
	}
}
