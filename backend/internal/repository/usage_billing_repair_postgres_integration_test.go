//go:build integration

package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// durableBillingFixture provisions a private migrated database. Every writer,
// observer and journal below uses that same pool, including on replay.
type repairWallet struct {
	cmd service.UsageBillingCommand
	log service.UsageLog
}

func (w repairWallet) call(ctx context.Context, id, platform string, price float64) *walletSettlementCall {
	c, u := w.cmd, w.log
	c.RequestID, u.RequestID = id, id
	c.AccountType = service.AccountTypeAPIKey
	c.BalanceCost, c.APIKeyQuotaCost, c.AccountQuotaCost, c.QuotedActualCost = price, price, price*2, &price
	c.PlatformQuotaPlatform, c.PlatformQuotaCost, c.PlatformUsageAt = platform, price, u.CreatedAt
	c.InputTokens, c.OutputTokens = int(price*1000), len(id)
	u.InputTokens, u.OutputTokens = c.InputTokens, c.OutputTokens
	c.Model = u.Model
	u.User, u.APIKey = nil, nil
	u.ActualCost, u.TotalCost = price, price
	c.Normalize()
	return &walletSettlementCall{ctx: ctx, cmd: &c, usage: &u}
}

func repairContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func repairBegin(t *testing.T, ctx context.Context, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

// Use the lock owner's own connection for observation. Clear its cached stats
// snapshot on each poll so the barrier also works with just two connections.
func repairWaitBlocked(t *testing.T, ctx context.Context, owner *sql.Tx, fragment string) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		_, err := owner.ExecContext(wait, "SELECT pg_stat_clear_snapshot()")
		require.NoError(t, err, "waiting for blocked %s", fragment)
		var waiting bool
		err = owner.QueryRowContext(wait, `SELECT EXISTS(
   SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
    AND pid<>pg_backend_pid() AND state='active' AND wait_event_type='Lock'
    AND position(lower($1) in lower(query))>0 AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`, fragment).Scan(&waiting)
		require.NoError(t, err, "waiting for blocked %s", fragment)
		if waiting {
			return
		}
	}
}

func repairFlush(t *testing.T, ctx context.Context, r *usageBillingRepository, n int) {
	t.Helper()
	batch, err := r.FlushBalanceSettlements(ctx)
	require.NoError(t, err)
	require.Equal(t, n, batch.Selected)
	require.Zero(t, batch.Deferred)
	repairDrained(t, ctx, r.db)
}

func repairDrained(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var queued, pending int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT
  (SELECT count(*) FROM billing_balance_settlements),
  (SELECT count(*) FROM billing_balance_pending WHERE event_count<>0 OR amount_usd<>0)`).Scan(&queued, &pending))
	require.Zero(t, queued)
	require.Zero(t, pending, "even a single residual stripe is a failure")
}

// Capture every affected row in a stable order, including unmatched claims,
// quotes and logs that an inner join would hide. Exclude unrelated metadata.
func repairSnapshot(t *testing.T, ctx context.Context, db *sql.DB) string {
	t.Helper()
	var snapshot string
	require.NoError(t, db.QueryRowContext(ctx, `SELECT jsonb_build_array(
  (SELECT jsonb_agg(jsonb_build_array(id,balance) ORDER BY id) FROM users),
  (SELECT jsonb_agg(jsonb_build_array(id,quota_used,status) ORDER BY id) FROM api_keys),
  (SELECT jsonb_agg(jsonb_build_array(id,extra->'quota_used',extra->'quota_daily_used',extra->'quota_weekly_used') ORDER BY id) FROM accounts),
  (SELECT jsonb_agg(to_jsonb(p) ORDER BY quota_id) FROM usage_platform_quota_totals p),
  (SELECT jsonb_agg(to_jsonb(a) ORDER BY id) FROM agent_usage_settlements a),
  (SELECT jsonb_agg(to_jsonb(q) ORDER BY api_key_id,request_id) FROM usage_billing_quotes q),
  (SELECT jsonb_agg(to_jsonb(d) ORDER BY api_key_id,request_id) FROM usage_billing_dedup d),
  (SELECT jsonb_agg(jsonb_build_array(id,user_id,api_key_id,account_id,request_id,model,input_tokens,output_tokens,actual_cost,total_cost) ORDER BY id) FROM usage_logs),
  (SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM billing_balance_settlements s),
  (SELECT jsonb_agg(to_jsonb(b) ORDER BY user_id,stripe) FROM billing_balance_pending b)
 )::text`).Scan(&snapshot))
	return snapshot
}

func repairReceipt(t *testing.T, c *walletSettlementCall, queued, hit bool) {
	t.Helper()
	require.NoError(t, c.err)
	require.NotNil(t, c.receipt)
	require.True(t, c.receipt.Settled)
	result := c.receipt.Result
	require.True(t, result.Applied)
	require.Equal(t, queued, result.BalanceQueued)
	if queued {
		require.Nil(t, result.NewBalance)
		require.False(t, result.BalanceOverdrafted)
	} else {
		require.NotNil(t, result.NewBalance)
		require.Equal(t, *result.NewBalance < 0, result.BalanceOverdrafted, c.cmd.RequestID)
	}
	assert.Equal(t, hit, result.PlatformQuotaApplied, c.cmd.RequestID)
	evaluated := reflect.ValueOf(result).FieldByName("PlatformQuotaEvaluated")
	assert.True(t, evaluated.IsValid() && evaluated.Kind() == reflect.Bool && evaluated.Bool(), "missing SQL evaluation receipt for %s", c.cmd.RequestID)
}

const repairQuotaInsert = `INSERT INTO user_platform_quotas(user_id,platform,daily_limit_usd)
 VALUES($1,$2,100) RETURNING id`

func TestBillingRepairPostgresTwoConnQuotaSoftDeleteReplacementAndMidBatchCreate(t *testing.T) {
	for _, midBatch := range []bool{false, true} {
		name := "replacement"
		if midBatch {
			name = "first_miss_then_create"
		}
		t.Run(name, func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			r.db.SetMaxOpenConns(2)
			r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			w := repairWallet{cmd, log}
			var oldID, newID int64
			require.NoError(t, r.db.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, "openai").Scan(&oldID))
			calls := []*walletSettlementCall{w.call(ctx, "hit", "openai", .25), w.call(ctx, "absent", "anthropic", .5)}
			lock := repairBegin(t, ctx, r.db)
			defer lock.Rollback()
			barrier := "user_platform_quotas"
			if midBatch {
				// Block the first totals write, after the batch has already observed
				// an absent Gemini quota. A later command must see the new row.
				_, err := r.db.ExecContext(ctx, `CREATE FUNCTION pause_first_total() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN PERFORM pg_advisory_xact_lock(81234); RETURN NEW; END $$;
    CREATE TRIGGER pause_total BEFORE INSERT ON usage_platform_quota_totals
    FOR EACH ROW EXECUTE FUNCTION pause_first_total()`)
				require.NoError(t, err)
				_, err = lock.ExecContext(ctx, "SELECT pg_advisory_xact_lock(81234)")
				require.NoError(t, err)
				barrier = "usage_platform_quota_totals"
				calls = append([]*walletSettlementCall{w.call(ctx, "before", "gemini", .125)}, calls...)
				calls = append(calls, w.call(ctx, "after", "gemini", .375))
			} else {
				var locked int64
				require.NoError(t, lock.QueryRowContext(ctx, "SELECT id FROM user_platform_quotas WHERE id=$1 FOR UPDATE", oldID).Scan(&locked))
				require.Equal(t, oldID, locked)
			}
			done := make(chan error, 1)
			go func() { done <- r.commitWalletBatch(calls) }()
			repairWaitBlocked(t, ctx, lock, barrier)
			platform := "gemini"
			if !midBatch {
				platform = "openai"
				_, err := lock.ExecContext(ctx, "UPDATE user_platform_quotas SET deleted_at=NOW() WHERE id=$1", oldID)
				require.NoError(t, err)
			}
			require.NoError(t, lock.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, platform).Scan(&newID))
			require.NotEqual(t, oldID, newID)
			require.NoError(t, lock.Commit())
			require.NoError(t, <-done)
			for _, c := range calls {
				repairReceipt(t, c, true, c.cmd.RequestID == "hit" || c.cmd.RequestID == "after")
			}
			repairFlush(t, ctx, r, len(calls))
			want := map[int64]float64{newID: .25}
			total := .75
			if midBatch {
				want = map[int64]float64{oldID: .25, newID: .375}
				total = 1.25
			}
			repairCheckRows(t, ctx, r.db, calls, 100, total, want, 0)
			before := repairSnapshot(t, ctx, r.db)
			for _, c := range calls {
				replay, err := r.ApplyUsage(ctx, c.cmd, c.usage)
				require.NoError(t, err)
				require.NotNil(t, replay)
				require.True(t, replay.Settled)
				require.False(t, replay.Result.Applied)
			}
			require.Equal(t, before, repairSnapshot(t, ctx, r.db))
		})
	}
}

// Check each path against the same exact NUMERIC oracle and each command's
// own key, fingerprint and token buckets. Row counts also catch extra writes.
func repairCheckRows(t *testing.T, ctx context.Context, db *sql.DB, calls []*walletSettlementCall, opening, total float64, quotas map[int64]float64, otherLogs int) {
	t.Helper()
	c := calls[0].cmd
	var ok bool
	require.NoError(t, db.QueryRowContext(ctx, `SELECT
  (SELECT balance=$7::numeric-$4::numeric FROM users WHERE id=$1) AND
  (SELECT quota_used=$4::numeric FROM api_keys WHERE id=$2) AND
  (SELECT (extra->>'quota_used')::numeric=2*$4::numeric FROM accounts WHERE id=$3) AND
  (SELECT count(*)=$5 FROM usage_billing_quotes) AND
  (SELECT count(*)=$5 FROM usage_billing_dedup) AND
  (SELECT count(*)=$8 FROM usage_logs) AND
  NOT EXISTS(SELECT 1 FROM agent_usage_settlements) AND
  (SELECT count(*)=$6 FROM usage_platform_quota_totals) AND
  NOT EXISTS(SELECT 1 FROM usage_platform_quota_totals p JOIN user_platform_quotas q
    ON p.quota_id=q.id WHERE q.platform='anthropic' OR q.deleted_at IS NOT NULL)`,
		c.UserID, c.APIKeyID, c.AccountID, total, len(calls), len(quotas), opening, len(calls)+otherLogs).Scan(&ok))
	require.True(t, ok, "wallet, key, account, quota ownership or row cardinality differs")
	for id, cost := range quotas {
		require.NoError(t, db.QueryRowContext(ctx, `SELECT daily_usage_usd=$2 AND weekly_usage_usd=$2 AND monthly_usage_usd=$2
   FROM usage_platform_quota_totals WHERE quota_id=$1`, id, cost).Scan(&ok))
		require.True(t, ok, "quota %d", id)
	}
	running := opening
	for _, call := range calls {
		c := call.cmd
		running -= c.BalanceCost
		if call.receipt.Result.Applied && !call.receipt.Result.BalanceQueued {
			require.Equal(t, running, *call.receipt.Result.NewBalance, c.RequestID)
			require.Equal(t, running < 0, call.receipt.Result.BalanceOverdrafted, c.RequestID)
		}
		require.NoError(t, db.QueryRowContext(ctx, `SELECT d.request_fingerprint=$3 AND q.request_fingerprint=$3
   AND q.quoted_actual_cost=$4 AND q.canonical_actual_cost=$4 AND q.wallet_debit=$4 AND q.debited_user_id=$5
   AND u.user_id=$5 AND u.account_id=$6 AND u.input_tokens=$7 AND u.output_tokens=$8
   AND u.actual_cost=$4 AND u.total_cost=$4 AND u.model=$9
   FROM usage_billing_dedup d JOIN usage_billing_quotes q USING(request_id,api_key_id)
   JOIN usage_logs u USING(request_id,api_key_id) WHERE d.request_id=$1 AND d.api_key_id=$2`,
			c.RequestID, c.APIKeyID, c.RequestFingerprint, c.BalanceCost, c.UserID, c.AccountID, c.InputTokens, c.OutputTokens, c.Model).Scan(&ok))
		require.True(t, ok, "receipt mismatch for %s", c.RequestID)
	}
}

func repairStage(t *testing.T, ctx context.Context, r *usageBillingRepository, calls ...*walletSettlementCall) []service.UsageBillingEventKey {
	t.Helper()
	keys := make([]service.UsageBillingEventKey, len(calls))
	for i, c := range calls {
		require.NoError(t, r.StageUsageBilling(ctx, c.cmd, c.usage))
		keys[i] = service.UsageBillingEventKey{RequestID: c.cmd.RequestID, APIKeyID: c.cmd.APIKeyID}
	}
	return keys
}

func TestBillingRepairPostgresThreePathsParityAndUsageConflictRollback(t *testing.T) {
	for _, path := range []string{"direct", "merged", "wallet", "staged", "staged_single"} {
		t.Run(path, func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			w := repairWallet{cmd, log}
			var quota int64
			require.NoError(t, r.db.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, "openai").Scan(&quota))
			calls := []*walletSettlementCall{w.call(ctx, "first", "openai", .125), w.call(ctx, "second", "anthropic", .25), w.call(ctx, "third", "openai", .5)}
			queued := path == "merged" || path == "wallet"
			opening := 100.0
			if queued {
				r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			} else {
				// All synchronous paths must return .25, 0, then -.5 (overdraft).
				opening = .375
				_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=$1 WHERE id=$2", opening, cmd.UserID)
				require.NoError(t, err)
			}
			switch path {
			case "wallet":
				// A blocked leader forces both followers into the same collecting
				// batch. Count statements to detect a silent split into singles.
				_, err := r.db.ExecContext(ctx, `CREATE TABLE receipt_inserts(n int);
    CREATE FUNCTION note_receipts() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN INSERT INTO receipt_inserts SELECT count(*) FROM inserted; RETURN NULL; END $$;
    CREATE TRIGGER receipts AFTER INSERT ON usage_billing_quotes REFERENCING NEW TABLE AS inserted
    FOR EACH STATEMENT EXECUTE FUNCTION note_receipts()`)
				require.NoError(t, err)
				j := &postgresWalletJournal{db: r.db, settlement: r}
				leader, lock := repairBlockLeader(t, ctx, j, calls[0])
				rest := repairBurst(j, calls[1:])
				repairWaitTail(t, j, cmd.UserID, len(calls)-1)
				require.NoError(t, lock.Commit())
				<-leader
				<-rest
				var n int
				require.NoError(t, r.db.QueryRowContext(ctx, "SELECT max(n) FROM receipt_inserts").Scan(&n))
				require.Equal(t, 2, n)
			case "staged_single":
				keys := repairStage(t, ctx, r, calls...)
				for i, key := range keys {
					out, err := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), []service.UsageBillingEventKey{key})
					require.NoError(t, err)
					require.Len(t, out, 1)
					calls[i].receipt = out[0]
				}
			case "staged":
				keys := repairStage(t, ctx, r, calls...)
				calls[0].receipt, calls[0].err = r.ApplyStagedUsageBilling(ctx, keys[0])
				tail, err := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys[1:])
				require.NoError(t, err)
				require.Len(t, tail, 2)
				calls[1].receipt, calls[2].receipt = tail[0], tail[1]
			default:
				for _, c := range calls {
					c.receipt, c.err = r.ApplyUsage(ctx, c.cmd, c.usage)
				}
			}
			for _, c := range calls {
				repairReceipt(t, c, queued, c.cmd.PlatformQuotaPlatform == "openai")
			}
			if queued {
				repairFlush(t, ctx, r, len(calls))
			} else {
				repairDrained(t, ctx, r.db)
			}
			repairCheckRows(t, ctx, r.db, calls, opening, .875, map[int64]float64{quota: .625}, 0)
			conflict := w.call(ctx, "conflict", "openai", .25)
			_, err := r.db.ExecContext(ctx, `INSERT INTO usage_logs(request_id,user_id,api_key_id,account_id,model)
    VALUES($1,$2,$3,$4,'synthetic-existing')`, conflict.cmd.RequestID, cmd.UserID, cmd.APIKeyID, cmd.AccountID)
			require.NoError(t, err)
			var claimed bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM usage_billing_dedup
   WHERE request_id=$1 AND api_key_id=$2)`, conflict.cmd.RequestID, cmd.APIKeyID).Scan(&claimed))
			require.False(t, claimed)
			before := repairSnapshot(t, ctx, r.db)
			switch path {
			case "wallet":
				left, right := w.call(ctx, "left", "openai", .125), w.call(ctx, "right", "openai", .25)
				mixed := []*walletSettlementCall{left, conflict, right}
				require.ErrorIs(t, r.commitWalletBatch(mixed), errWalletSingles)
				require.Equal(t, before, repairSnapshot(t, ctx, r.db))
				r.settleWalletCalls(mixed)
				require.ErrorIs(t, conflict.err, service.ErrUsageBillingRequestConflict)
				require.Nil(t, conflict.receipt)
				repairReceipt(t, left, true, true)
				repairReceipt(t, right, true, true)
				repairFlush(t, ctx, r, 2)
				repairCheckRows(t, ctx, r.db, append(calls, left, right), opening, 1.25, map[int64]float64{quota: 1}, 1)
				var untouched bool
				require.NoError(t, r.db.QueryRowContext(ctx, `SELECT model='synthetic-existing'
					AND NOT EXISTS(SELECT 1 FROM usage_billing_quotes WHERE request_id=$1)
					AND NOT EXISTS(SELECT 1 FROM usage_billing_dedup WHERE request_id=$1)
					FROM usage_logs WHERE request_id=$1`, conflict.cmd.RequestID).Scan(&untouched))
				require.True(t, untouched)
				return
			case "staged_single":
				key := repairStage(t, ctx, r, conflict)[0]
				_, err = r.ApplyStagedUsageBilling(ctx, key)
			case "staged":
				sibling := w.call(ctx, "must-rollback", "openai", .5)
				keys := repairStage(t, ctx, r, sibling, conflict)
				_, err = r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
			default:
				_, err = r.ApplyUsage(ctx, conflict.cmd, conflict.usage)
			}
			assert.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
			require.Equal(t, before, repairSnapshot(t, ctx, r.db), "conflicting log must roll back the entire transaction")
		})
	}
}

func repairBurst(j *postgresWalletJournal, calls []*walletSettlementCall) <-chan struct{} {
	done := make(chan struct{})
	var wg sync.WaitGroup
	for _, c := range calls {
		wg.Go(func() { c.receipt, c.err = j.ApplyUsage(c.ctx, c.cmd, c.usage) })
	}
	go func() { wg.Wait(); close(done) }()
	return done
}

func repairBlockLeader(t *testing.T, ctx context.Context, j *postgresWalletJournal, c *walletSettlementCall) (<-chan struct{}, *sql.Tx) {
	t.Helper()
	lock := repairBegin(t, ctx, j.db)
	// Stop the leader on the key *after* enqueue has taken KEY SHARE on
	// the wallet. A lock on users here would stop it before that point.
	var key int64
	require.NoError(t, lock.QueryRowContext(ctx, "SELECT id FROM api_keys WHERE id=$1 FOR UPDATE", c.cmd.APIKeyID).Scan(&key))
	require.Equal(t, c.cmd.APIKeyID, key)
	leader := repairBurst(j, []*walletSettlementCall{c})
	repairWaitBlocked(t, ctx, lock, "")
	var uid int64
	err := lock.QueryRowContext(ctx, "SELECT id FROM users WHERE id=$1 FOR UPDATE SKIP LOCKED", c.cmd.UserID).Scan(&uid)
	require.ErrorIs(t, err, sql.ErrNoRows, "the active batch must already hold the user row")
	return leader, lock
}

func repairWaitTail(t *testing.T, j *postgresWalletJournal, user int64, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		j.batches.mu.Lock()
		defer j.batches.mu.Unlock()
		tail := j.batches.open[user]
		return tail != nil && !tail.sealed && len(tail.calls) == n
	}, 3*time.Second, time.Millisecond, "collecting batch failed to fill")
}

// Done is evaluated in submit's select only once the collecting batch is
// full. This distinguishes an actual waiting caller from a pre-cancelled one.
type repairWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *repairWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestBillingRepairPostgresColdRollupBucketDoesNotBlockAnotherWallet(t *testing.T) {
	for _, path := range []string{"direct", "wallet", "singleton", "staged"} {
		t.Run(path, func(t *testing.T) {
			r, cmd, log, client := durableBillingFixture(t)
			ctx := repairContext(t)
			r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			a := repairWallet{cmd, log}
			b := a
			user := mustCreateUser(t, client, &service.User{Balance: 100})
			key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, Name: "independent", Quota: 100})
			account := mustCreateAccount(t, client, &service.Account{Name: "independent", Type: service.AccountTypeAPIKey})
			b.cmd.UserID, b.log.UserID = user.ID, user.ID
			b.cmd.APIKeyID, b.log.APIKeyID = key.ID, key.ID
			b.cmd.AccountID, b.log.AccountID = account.ID, account.ID
			var quota int64
			require.NoError(t, r.db.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, "openai").Scan(&quota))
			calls := []*walletSettlementCall{a.call(ctx, "slow", "openai", .25)}
			if path == "wallet" || path == "staged" {
				calls = append(calls, a.call(ctx, "slow-2", "openai", .25))
			}
			var keys []service.UsageBillingEventKey
			if path == "singleton" || path == "staged" {
				keys = repairStage(t, ctx, r, calls...)
			}
			// No pending marker exists until the slow wallet seeds it. Hold A
			// beyond its INSERT, while B commits and flushes the same bucket.
			_, err := r.db.ExecContext(ctx, "DELETE FROM account_usage_financial_pending")
			require.NoError(t, err)
			lock := repairBegin(t, ctx, r.db)
			_, err = lock.ExecContext(ctx, "SELECT id FROM user_platform_quotas WHERE id=$1 FOR UPDATE", quota)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				var err error
				switch path {
				case "wallet":
					err = r.commitWalletBatch(calls)
				case "singleton":
					calls[0].receipt, err = r.ApplyStagedUsageBilling(ctx, keys[0])
				case "staged":
					var out []*service.UsageBillingRecovery
					out, err = r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
					for i, receipt := range out {
						calls[i].receipt = receipt
					}
				default:
					calls[0].receipt, err = r.ApplyUsage(ctx, calls[0].cmd, calls[0].usage)
				}
				done <- err
			}()
			repairWaitBlocked(t, ctx, lock, "user_platform_quotas")
			var seeded bool
			require.NoError(t, lock.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM account_usage_financial_pending WHERE bucket=account_usage_bucket($1))", log.CreatedAt).Scan(&seeded))
			require.True(t, seeded)
			fast, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			other := b.call(fast, "fast", "openai", .25)
			other.receipt, other.err = r.ApplyUsage(fast, other.cmd, other.usage)
			repairReceipt(t, other, true, false)
			repairFlush(t, fast, r, 1)
			var exact bool
			require.NoError(t, r.db.QueryRowContext(fast, "SELECT balance=99.75 FROM users WHERE id=$1", user.ID).Scan(&exact))
			require.True(t, exact)
			require.NoError(t, lock.Commit())
			require.NoError(t, <-done)
			queued := path == "wallet" || path == "direct"
			for _, c := range calls {
				repairReceipt(t, c, queued, true)
			}
			if queued {
				repairFlush(t, ctx, r, len(calls))
			}
		})
	}
}

func TestBillingRepairPostgresHotWalletIsolationAndWaitCancel(t *testing.T) {
	r, cmd, log, client := durableBillingFixture(t)
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	j := &postgresWalletJournal{db: r.db, settlement: r}
	ctx := repairContext(t)
	a := repairWallet{cmd, log}
	b := a
	user := mustCreateUser(t, client, &service.User{Balance: 100})
	key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, Name: "wallet-b", Quota: 100})
	account := mustCreateAccount(t, client, &service.Account{Name: "wallet-b", Type: service.AccountTypeAPIKey})
	b.cmd.UserID, b.log.UserID = user.ID, user.ID
	b.cmd.APIKeyID, b.log.APIKeyID = key.ID, key.ID
	b.cmd.AccountID, b.log.AccountID = account.ID, account.ID
	for _, uid := range []int64{cmd.UserID, user.ID} {
		_, err := r.db.ExecContext(ctx, repairQuotaInsert, uid, "openai")
		require.NoError(t, err)
	}
	calls := make([]*walletSettlementCall, walletReceiptBatchLimit+3)
	for i := range calls {
		calls[i] = a.call(ctx, fmt.Sprintf("hot-%03d", i), "openai", .125)
	}
	leader, lock := repairBlockLeader(t, ctx, j, calls[0])
	defer lock.Rollback()
	full := repairBurst(j, calls[1:1+walletReceiptBatchLimit])
	repairWaitTail(t, j, cmd.UserID, walletReceiptBatchLimit)
	excess := calls[1+walletReceiptBatchLimit:]
	waiters := make([]*repairWaitContext, len(excess))
	for i, c := range excess {
		waiters[i] = &repairWaitContext{Context: ctx, waiting: make(chan struct{})}
		c.ctx = waiters[i]
	}
	overflow := repairBurst(j, excess)
	for _, waiter := range waiters {
		select {
		case <-waiter.waiting:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	waiting := &repairWaitContext{Context: wait, waiting: make(chan struct{})}
	cancelled := a.call(waiting, "cancelled", "openai", .125)
	returned := repairBurst(j, []*walletSettlementCall{cancelled})
	select {
	case <-waiting.waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled caller blocked behind wallet A")
	}
	require.ErrorIs(t, cancelled.err, context.Canceled)
	require.Nil(t, cancelled.receipt)
	otherCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	other := b.call(otherCtx, "independent", "openai", .25)
	other.receipt, other.err = j.ApplyUsage(other.ctx, other.cmd, other.usage)
	repairReceipt(t, other, true, true)
	select {
	case <-leader:
		t.Fatal("hot wallet leader completed while locked")
	default:
	}
	repairFlush(t, ctx, r, 1)
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT balance=99.75 FROM users WHERE id=$1", user.ID).Scan(&ok))
	require.True(t, ok)
	require.NoError(t, lock.Commit())
	<-leader
	<-full
	<-overflow
	for _, c := range calls {
		repairReceipt(t, c, true, true)
	}
	repairFlush(t, ctx, r, len(calls))
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100-$2::numeric*.125 AND
  (SELECT quota_used=$2::numeric*.125 FROM api_keys WHERE id=$3) AND
  (SELECT count(*)=$2 AND count(DISTINCT request_id)=$2 FROM usage_logs WHERE user_id=$1) AND
  (SELECT count(*)=$2 FROM usage_billing_dedup WHERE api_key_id=$3) AND
  (SELECT count(*)=$2 AND bool_and(wallet_debit=.125) FROM usage_billing_quotes WHERE debited_user_id=$1)
  FROM users WHERE id=$1`, cmd.UserID, len(calls), cmd.APIKeyID).Scan(&ok))
	require.True(t, ok, "hot wallet did not settle exactly once per caller")
	for _, c := range calls {
		require.True(t, r.lookupUsageReceipt(ctx, c.cmd), "missing canonical receipt for %s", c.cmd.RequestID)
	}
	for _, table := range []string{"usage_logs", "usage_billing_dedup", "usage_billing_quotes", "usage_billing_events", "billing_balance_settlements"} {
		var n int
		require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE request_id=$1", cancelled.cmd.RequestID).Scan(&n))
		require.Zero(t, n, table)
	}
}

func TestBillingRepairPostgresInterleavedAutoCreditAndStripeFlushNoDeadlock(t *testing.T) {
	r, cmd, log, _ := durableBillingFixture(t)
	ctx := repairContext(t)
	db := r.db
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	_, err := db.ExecContext(ctx, "UPDATE users SET balance=1 WHERE id=$1", cmd.UserID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO auto_credit_config(user_id,enabled,threshold,amount,cap)
   VALUES($1,true,2,1,1)`, cmd.UserID)
	require.NoError(t, err)

	// The usage insert owns FK key-share locks before the wallet update.
	usage := repairBegin(t, ctx, db)
	defer usage.Rollback()
	_, err = usage.ExecContext(ctx, `INSERT INTO usage_logs(request_id,user_id,api_key_id,account_id,model,actual_cost)
   VALUES('fk-holder',$1,$2,$3,'synthetic',1)`, cmd.UserID, cmd.APIKeyID, cmd.AccountID)
	require.NoError(t, err)
	creditDone := make(chan struct{})
	var credit *service.AutoCreditResult
	var creditErr error
	go func() {
		defer close(creditDone)
		credit, creditErr = (&autoCreditRepository{db: db}).EvaluateAdmission(ctx, cmd.UserID, cmd.APIKeyID)
	}()
	// A compatible key check can finish immediately. With FOR UPDATE it
	// waits on our FK lock after locking users. Only then close the cycle.
	for {
		select {
		case <-creditDone:
			goto debit
		default:
		}
		_, err = usage.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()")
		require.NoError(t, err)
		var waiting bool
		require.NoError(t, usage.QueryRowContext(ctx, `SELECT EXISTS(
    SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()
     AND state='active' AND query ILIKE '%FROM api_keys%' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting))
		if waiting {
			break
		}
	}
debit:
	_, debitErr := usage.ExecContext(ctx, "UPDATE users SET balance=balance-1 WHERE id=$1", cmd.UserID)
	commitErr := usage.Commit()
	<-creditDone
	assert.NoError(t, debitErr, "usage transaction must not deadlock (40P01)")
	assert.NoError(t, commitErr)
	assert.NoError(t, creditErr, "credit transaction must not deadlock (40P01)")
	if debitErr != nil || commitErr != nil || creditErr != nil {
		return
	}
	require.NotNil(t, credit)
	require.True(t, credit.Issued)

	// Both batches cross the 127 -> 0 boundary. Hold stripe 0 to stop the
	// producer at its pending write and the flush at its pre-lock before
	// it releases the previous batch. KEY SHARE remains compatible.
	w := repairWallet{cmd, log}
	batch := func(prefix string, first int) []*walletSettlementCall {
		_, err := db.ExecContext(ctx, "SELECT setval(pg_get_serial_sequence('billing_balance_settlements','id'),$1,false)", first)
		require.NoError(t, err)
		return []*walletSettlementCall{w.call(ctx, prefix+"-127", "openai", .25), w.call(ctx, prefix+"-0", "openai", .25)}
	}
	initial := batch("old", 127)
	require.NoError(t, r.commitWalletBatch(initial))
	for _, c := range initial {
		repairReceipt(t, c, true, false)
	}
	incoming := batch("new", 255)
	gate := repairBegin(t, ctx, db)
	defer gate.Rollback()
	var stripe int
	require.NoError(t, gate.QueryRowContext(ctx, `SELECT stripe FROM billing_balance_pending
  WHERE user_id=$1 AND stripe=0 AND event_count=1 FOR NO KEY UPDATE`, cmd.UserID).Scan(&stripe))
	_, _, err = lockAutoCreditUser(ctx, gate, cmd.UserID)
	require.NoError(t, err)
	produced := make(chan error, 1)
	go func() { produced <- r.commitWalletBatch(incoming) }()
	repairWaitBlocked(t, ctx, gate, "billing_balance_pending")
	flushed := make(chan struct{})
	var flushedBatch service.BalanceSettlementBatch
	var flushErr error
	go func() {
		defer close(flushed)
		flushedBatch, flushErr = r.FlushBalanceSettlements(ctx)
	}()
	repairWaitBlocked(t, ctx, gate, "SELECT u.id FROM users u")
	require.NoError(t, gate.Commit())
	require.NoError(t, <-produced, "pending producer must not deadlock (40P01)")
	<-flushed
	require.NoError(t, flushErr, "flush must not deadlock (40P01)")
	require.Equal(t, 2, flushedBatch.Selected)
	require.Zero(t, flushedBatch.Deferred)
	for _, c := range incoming {
		repairReceipt(t, c, true, false)
	}
	repairFlush(t, ctx, r, 2)
	var exact bool
	require.NoError(t, db.QueryRowContext(ctx, `SELECT balance=0 AND
   balance-COALESCE((SELECT sum(amount_usd) FROM billing_balance_pending WHERE user_id=$1),0)=0E-10 AND
   (SELECT count(*)=1 AND sum(amount)=1 FROM auto_credit_ledger WHERE user_id=$1) AND
   (SELECT count(*)=4 AND sum(wallet_debit)=1 FROM usage_billing_quotes WHERE debited_user_id=$1) AND
   (SELECT count(*)=5 AND sum(actual_cost)=2 FROM usage_logs WHERE user_id=$1) AND
   (SELECT deadlocks=0 FROM pg_stat_database WHERE datname=current_database())
   FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
	require.True(t, exact, "opening balance + credit - debit - four stripe charges must be exactly zero")
}

func TestBillingRepairPostgresMidBatchAgentConflictRollback(t *testing.T) {
	for _, path := range []string{"batch", "singleton"} {
		t.Run(path, func(t *testing.T) {
			r, cmd, log, client := durableBillingFixture(t)
			ctx := repairContext(t)
			agent := mustCreateUser(t, client, &service.User{})
			group := mustCreateGroup(t, client, &service.Group{Name: "repair-agent", Platform: service.PlatformOpenAI, RateMultiplier: 1})
			w := repairWallet{cmd, log}
			first, second := w.call(ctx, "mid-first", "openai", .5), w.call(ctx, "mid-conflict", "openai", .5)
			calls := []*walletSettlementCall{first, second}
			state := "pending"
			if path == "singleton" {
				calls = calls[1:]
				state = "blocked"
			}
			for _, c := range calls {
				terms := &service.AgentBillingSnapshot{AgentUserID: agent.ID, GroupID: group.ID, PurchaseMultiplier: .5, SellMultiplier: 1,
					CustomerRateMultiplier: 1, BaseCost: .5, CustomerCost: .5, PurchaseAmount: .25, CommissionAmount: .25}
				c.usage.GroupID, c.usage.AgentPricing, c.cmd.AgentPricing = &group.ID, terms, terms
				c.cmd.RequestFingerprint = ""
				c.cmd.Normalize()
			}
			keys := repairStage(t, ctx, r, calls...)
			// The sequence survives rollback, proving the conflict came from the
			// strict INSERT after the claims, agent entries and quotes were visible.
			_, err := r.db.ExecContext(ctx, fmt.Sprintf(`CREATE SEQUENCE conflict_seen;
	CREATE FUNCTION inject_conflict() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.request_id='mid-conflict' AND pg_trigger_depth()=1 THEN
			IF (SELECT count(*) FROM usage_billing_dedup)<>%[1]d OR
			   (SELECT count(*) FROM usage_billing_quotes)<>%[1]d OR
			   (SELECT count(*) FROM agent_usage_settlements)<>%[1]d OR
			   (SELECT count(*) FROM usage_logs WHERE request_id='mid-first')<>%[1]d-1 THEN
				RAISE EXCEPTION 'missing earlier transactional writes';
			END IF;
			INSERT INTO usage_logs(request_id,user_id,api_key_id,account_id,model)
				VALUES(NEW.request_id,NEW.user_id,NEW.api_key_id,NEW.account_id,'conflicting');
			PERFORM nextval('conflict_seen');
		END IF;
		RETURN NEW;
	END $$;
	CREATE TRIGGER inject_conflict BEFORE INSERT ON usage_logs FOR EACH ROW EXECUTE FUNCTION inject_conflict()`, len(calls)))
			require.NoError(t, err)
			before := repairSnapshot(t, ctx, r.db)
			if path == "singleton" {
				_, err = r.ApplyStagedUsageBilling(ctx, keys[0])
			} else {
				_, err = r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
			}
			require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
			var seen bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT is_called AND last_value=1 AND
		(SELECT count(*)=$1 FROM usage_billing_events WHERE state=$2) FROM conflict_seen`, len(calls), state).Scan(&seen))
			require.True(t, seen)
			require.Equal(t, before, repairSnapshot(t, ctx, r.db))
		})
	}
}

// Only the first writer uses this connector. PostgreSQL performs the real
// COMMIT. The caller loses its reply and the subsequent receipt read.
type repairLostReply struct {
	driver.Connector
	committed, probed atomic.Bool
}

type repairLostConn struct {
	driver.Conn
	fault *repairLostReply
}

type repairLostTx struct {
	driver.Tx
	fault *repairLostReply
}

func (f *repairLostReply) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := f.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &repairLostConn{c, f}, nil
}

func (c *repairLostConn) Begin() (driver.Tx, error) {
	tx, err := c.Conn.Begin()
	if err != nil {
		return nil, err
	}
	return &repairLostTx{tx, c.fault}, nil
}

func (tx *repairLostTx) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	tx.fault.committed.Store(true)
	return errors.New("synthetic lost commit response")
}

func (c *repairLostConn) Prepare(query string) (driver.Stmt, error) {
	if c.fault.committed.Load() && strings.Contains(query, "FROM usage_billing_dedup AS d") && !c.fault.probed.Swap(true) {
		return nil, context.DeadlineExceeded
	}
	return c.Conn.Prepare(query)
}

func TestBillingRepairPostgresAmbiguousCommitRecoverySettlesOnce(t *testing.T) {
	r, cmd, log, _ := durableBillingFixture(t)
	ctx := repairContext(t)
	c := (repairWallet{cmd, log}).call(ctx, "lost-commit", "openai", .25)
	var quota int64
	require.NoError(t, r.db.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, "openai").Scan(&quota))
	j := &postgresWalletJournal{db: r.db, settlement: r}
	payload, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *c.cmd, Usage: *c.usage})
	require.NoError(t, err)
	written, err := j.PersistWalletBatch(ctx, []service.WalletMutation{{Insert: &service.WalletTicket{
		RequestID: c.cmd.RequestID, APIKeyID: c.cmd.APIKeyID, Fingerprint: c.cmd.RequestFingerprint,
		Payload: payload, CreatedMS: time.Now().UnixMilli(),
	}}})
	require.NoError(t, err)
	require.True(t, written[0].Changed)
	cfg := walletFixtureConfig(t, r)
	connector, err := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
	require.NoError(t, err)
	fault := &repairLostReply{Connector: connector}
	db := sql.OpenDB(fault)
	defer db.Close()
	_, err = (&usageBillingRepository{db: db}).ApplyUsage(ctx, c.cmd, c.usage)
	require.ErrorIs(t, err, service.ErrUsageBillingOutcomeUnknown)
	require.True(t, fault.committed.Load() && fault.probed.Load())
	require.True(t, r.hasUsageReceipt(ctx, c.cmd))
	before := repairSnapshot(t, ctx, r.db)

	tickets, err := j.ClaimWalletBatch(ctx, 1)
	require.NoError(t, err)
	require.Len(t, tickets, 1)
	require.Equal(t, written[0].ID, tickets[0].ID)
	var event service.UsageBillingEvent
	require.NoError(t, json.Unmarshal(tickets[0].Payload, &event))
	c.receipt, err = j.ApplyUsage(ctx, &event.Command, &event.Usage)
	require.NoError(t, err)
	require.True(t, c.receipt.Settled)
	require.False(t, c.receipt.Result.Applied)
	require.Equal(t, before, repairSnapshot(t, ctx, r.db))
	repairCheckRows(t, ctx, r.db, []*walletSettlementCall{c}, 100, .25, map[int64]float64{quota: .25}, 0)
	repairDrained(t, ctx, r.db)
}

// An AFTER STATEMENT trigger runs after the FK checks. Shared waiters can
// all continue together when the observer releases its exclusive lock.
func repairPauseWriters(t *testing.T, ctx context.Context, db *sql.DB, event string) *sql.Tx {
	t.Helper()
	_, err := db.ExecContext(ctx, `CREATE FUNCTION pause_writer() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN PERFORM pg_advisory_xact_lock_shared(81235); RETURN NULL; END $$;
	CREATE TRIGGER pause_writer AFTER `+event+` FOR EACH STATEMENT EXECUTE FUNCTION pause_writer()`)
	require.NoError(t, err)
	gate := repairBegin(t, ctx, db)
	_, err = gate.ExecContext(ctx, "SELECT pg_advisory_xact_lock(81235)")
	require.NoError(t, err)
	return gate
}

// Wait for the exact blocking chain before releasing the barrier. In the
// two-stage cases the second writer must be waiting on the paused writer.
func repairWaitWriters(t *testing.T, ctx context.Context, gate *sql.Tx, paused int, follower string) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		_, err := gate.ExecContext(wait, "SELECT pg_stat_clear_snapshot()")
		require.NoError(t, err)
		var ready bool
		err = gate.QueryRowContext(wait, `WITH paused AS (
			SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND state='active'
			AND wait_event_type='Lock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
		) SELECT (SELECT count(*) FROM paused)=$1 AND ($2::text='' OR EXISTS(
			SELECT 1 FROM pg_stat_activity a JOIN paused p ON p.pid=ANY(pg_blocking_pids(a.pid))
			WHERE a.datname=current_database() AND a.state='active' AND a.wait_event_type='Lock'
			AND position(lower($2) IN lower(a.query))>0))`, paused, follower).Scan(&ready)
		require.NoError(t, err, "waiting for %d paused writers and %q", paused, follower)
		if ready {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func repairReleaseWriters(t *testing.T, ctx context.Context, db *sql.DB, gate *sql.Tx, done <-chan error) {
	t.Helper()
	require.NoError(t, gate.Commit())
	for range 2 {
		select {
		case err := <-done:
			assert.NoError(t, err, "writer must commit without deadlock (40P01)")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var deadlocks int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()").Scan(&deadlocks))
	require.Zero(t, deadlocks)
}

// Pause each PostgreSQL writer once between statements, keeping its real
// transaction open. This allows a second session to act after the first
// snapshot or FK check, without adding any lock to the transaction.
type repairBarrier struct {
	driver.Connector
	ctx             context.Context
	fragment        string
	reached, resume chan struct{}
}

type repairBarrierConn struct {
	driver.Conn
	barrier *repairBarrier
}

func (b *repairBarrier) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := b.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &repairBarrierConn{conn, b}, nil
}

func (c *repairBarrierConn) Prepare(query string) (driver.Stmt, error) {
	if b := c.barrier; b != nil && strings.Contains(query, b.fragment) {
		c.barrier = nil
		b.reached <- struct{}{}
		select {
		case <-b.resume:
		case <-b.ctx.Done():
			return nil, b.ctx.Err()
		}
	}
	return c.Conn.Prepare(query)
}

func repairBarrierDB(t *testing.T, ctx context.Context, r *usageBillingRepository, fragment string, writers int) (*sql.DB, *repairBarrier) {
	t.Helper()
	cfg := walletFixtureConfig(t, r)
	connector, err := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
	require.NoError(t, err)
	b := &repairBarrier{Connector: connector, ctx: ctx, fragment: fragment, reached: make(chan struct{}, writers), resume: make(chan struct{})}
	db := sql.OpenDB(b)
	db.SetMaxOpenConns(writers)
	t.Cleanup(func() { _ = db.Close() })
	return db, b
}

func (b *repairBarrier) wait(t *testing.T) {
	t.Helper()
	for range cap(b.reached) {
		select {
		case <-b.reached:
		case <-b.ctx.Done():
			t.Fatalf("writers did not reach %q: %v", b.fragment, b.ctx.Err())
		}
	}
}

func TestBillingRepairPostgresCrossPathLocksNoDeadlock(t *testing.T) {
	for _, op := range []string{"deposit", "rotation"} {
		t.Run("zero_cost_team_usage_and_"+op, func(t *testing.T) {
			r, cmd, log, client := durableBillingFixture(t)
			ctx := repairContext(t)
			team := enableDepositTeam(t, r.db, cmd.UserID)
			var key int64
			require.NoError(t, r.db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,team_id,name,key)
				VALUES($1,$2,'deposit',$3) RETURNING id`, cmd.UserID, team, uuid.NewString()).Scan(&key))
			cmd.TeamID, cmd.APIKeyID, log.APIKeyID = &team, key, key
			c := (repairWallet{cmd, log}).call(ctx, "free-team", "", 0)
			gate := repairPauseWriters(t, ctx, r.db, "INSERT ON usage_logs")
			done := make(chan error, 2)
			go func() { _, err := r.ApplyUsage(ctx, c.cmd, c.usage); done <- err }()
			repairWaitWriters(t, ctx, gate, 1, "")
			// Even without a wallet debit FK, usage must own KEY SHARE on
			// the team before either mutation attempts its exclusive lock.
			var id int64
			require.ErrorIs(t, gate.QueryRowContext(ctx, "SELECT id FROM teams WHERE id=$1 FOR UPDATE SKIP LOCKED", team).Scan(&id), sql.ErrNoRows)
			amount := 0
			if op == "deposit" {
				amount = 2
				go func() {
					_, err := NewTeamRepository(r.db).DepositToTeamAtomic(ctx, team, cmd.UserID, decimal.NewFromInt(2), uuid.NewString(), "")
					done <- err
				}()
				repairWaitWriters(t, ctx, gate, 1, "FROM teams WHERE")
			} else {
				go func() {
					done <- (&apiKeyRepository{client: client}).RotateTeamCredential(ctx, team, cmd.UserID, key, uuid.NewString())
				}()
				repairWaitWriters(t, ctx, gate, 1, "FOR UPDATE OF t,m,k")
			}
			repairReleaseWriters(t, ctx, r.db, gate, done)
			var exact bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT
				(SELECT balance=100-$3::numeric FROM users WHERE id=$1) AND
				(SELECT balance=$3 AND frozen_balance=0 FROM teams WHERE id=$2) AND
				(SELECT count(*)=1 FROM usage_logs WHERE request_id='free-team' AND actual_cost=0)`, cmd.UserID, team, amount).Scan(&exact))
			require.True(t, exact)
		})
	}

	t.Run("deposit_waits_for_queued_personal_debit", func(t *testing.T) {
		r, cmd, log, _ := durableBillingFixture(t)
		ctx := repairContext(t)
		team := enableDepositTeam(t, r.db, cmd.UserID)
		r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
		c := (repairWallet{cmd, log}).call(ctx, "queued", "openai", .25)
		gate := repairPauseWriters(t, ctx, r.db, "INSERT ON billing_balance_pending")
		done := make(chan error, 2)
		go func() { c.receipt, c.err = r.ApplyUsage(ctx, c.cmd, c.usage); done <- c.err }()
		repairWaitWriters(t, ctx, gate, 1, "")
		go func() {
			_, err := NewTeamRepository(r.db).DepositToTeamAtomic(ctx, team, cmd.UserID, decimal.NewFromInt(100), uuid.NewString(), "")
			if !errors.Is(err, service.ErrTeamUserInsufficientFunds) {
				done <- fmt.Errorf("expected insufficient funds after queued debit, got %v", err)
				return
			}
			done <- nil
		}()
		repairWaitWriters(t, ctx, gate, 1, "SELECT status FROM users")
		repairReleaseWriters(t, ctx, r.db, gate, done)
		repairReceipt(t, c, true, false)
		repairFlush(t, ctx, r, 1)
		repairCheckRows(t, ctx, r.db, []*walletSettlementCall{c}, 100, .25, nil, 0)
	})

	t.Run("personal_video_and_quota_creation", func(t *testing.T) {
		_, r, v, user := videoPrechargeFixture(t)
		ctx := repairContext(t)
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, r.db)))
		c := &v.Event.Command
		c.PlatformQuotaPlatform, c.PlatformQuotaCost, c.PlatformUsageAt = "openai", v.Amount, v.Event.Usage.CreatedAt
		c.RequestFingerprint = ""
		c.Normalize()
		_, err := r.db.ExecContext(ctx, repairQuotaInsert, user.ID, "openai")
		require.NoError(t, err)
		gate := repairPauseWriters(t, ctx, r.db, "INSERT ON video_precharges")
		done := make(chan error, 2)
		go func() { done <- (&videoTaskRepository{db: r.db}).ReserveVideo(ctx, v, "personal-quota") }()
		repairWaitWriters(t, ctx, gate, 1, "")
		limit := 20.0
		go func() {
			done <- NewUserPlatformQuotaRepository(client).UpsertForUser(ctx, user.ID, []UserPlatformQuotaRecord{
				{UserID: user.ID, Platform: "openai", DailyLimitUSD: &limit},
				{UserID: user.ID, Platform: "anthropic", DailyLimitUSD: &limit},
			})
		}()
		repairWaitWriters(t, ctx, gate, 1, "SELECT 1 FROM users")
		repairReleaseWriters(t, ctx, r.db, gate, done)
		require.True(t, v.PlatformQuotaApplied)
		stored, err := (&videoTaskRepository{db: r.db}).FindVideo(ctx, user.ID, c.APIKeyID, v.Task.TaskID)
		require.NoError(t, err)
		require.True(t, stored.PlatformQuotaApplied)
		var exact bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=8 AND frozen_balance=2 AND
			(SELECT count(*)=2 FROM user_platform_quotas WHERE user_id=$1 AND deleted_at IS NULL) AND
			(SELECT daily_usage_usd=2 FROM usage_platform_quota_effective WHERE user_id=$1 AND platform='openai')
			FROM users WHERE id=$1`, user.ID).Scan(&exact))
		require.True(t, exact)
	})

	t.Run("retired_key_replacement_and_overlapping_batch", func(t *testing.T) {
		r, cmd, log, _ := durableBillingFixture(t)
		ctx := repairContext(t)
		var grant int64
		require.NoError(t, r.db.QueryRowContext(ctx, `WITH app AS (
			INSERT INTO oauth_apps(client_id,config,secret_hash) VALUES($1,'{}','') RETURNING id)
			INSERT INTO oauth_app_grants(app_id,user_id) SELECT id,$2 FROM app RETURNING id`, uuid.NewString(), cmd.UserID).Scan(&grant))
		var keys [3]int64
		for i := range keys {
			label := uuid.NewString()
			if i != 1 {
				label = "app:" + label
			}
			require.NoError(t, r.db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,name,key,deleted_at)
				VALUES($1,'quota',$2,CASE WHEN $3 THEN now() END) RETURNING id`, cmd.UserID, label, i == 0).Scan(&keys[i]))
		}
		_, err := r.db.ExecContext(ctx, `INSERT INTO oauth_app_bindings(grant_id,api_key_id,group_id,retired_at)
			VALUES($1,$2,1,now()),($1,$3,1,NULL)`, grant, keys[0], keys[2])
		require.NoError(t, err)
		gate := repairPauseWriters(t, ctx, r.db, "UPDATE ON api_keys")
		done := make(chan error, 2)
		apply := func(start int) {
			var cmds []*service.UsageBillingCommand
			for i := start; i < start+2; i++ {
				cmds = append(cmds, &service.UsageBillingCommand{RequestID: fmt.Sprintf("managed-%d-%d", start, i), APIKeyID: keys[i], UserID: cmd.UserID, AccountID: cmd.AccountID, APIKeyQuotaCost: .25})
			}
			_, err := r.ApplyBatch(ctx, cmds)
			done <- err
		}
		// The trigger on the lowest key writes the highest. Its transaction
		// must already own the grant and middle key before the second batch can start.
		go apply(0)
		repairWaitWriters(t, ctx, gate, 1, "")
		go apply(1)
		repairWaitWriters(t, ctx, gate, 1, "FROM oauth_app_grants g")
		repairReleaseWriters(t, ctx, r.db, gate, done)
		var exact bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT array_agg(quota_used ORDER BY id)=ARRAY[.25,.5,.5]::numeric[]
			FROM api_keys WHERE id=ANY($1::bigint[])`, pq.Array(keys[:])).Scan(&exact))
		require.True(t, exact)

		// Pause a singleton immediately before it locks the grant. It must
		// not own the retired key yet. The overlapping batch can finish.
		db, barrier := repairBarrierDB(t, ctx, r, "FROM oauth_app_grants g", 1)
		cmd.APIKeyID, log.APIKeyID = keys[0], keys[0]
		one := (repairWallet{cmd, log}).call(ctx, "single-retired", "openai", .25)
		go func() {
			_, err := (&usageBillingRepository{db: db, seedRollupBuckets: true}).ApplyUsage(ctx, one.cmd, one.usage)
			done <- err
		}()
		barrier.wait(t)
		go func() {
			_, err := r.ApplyBatch(ctx, []*service.UsageBillingCommand{
				{UserID: cmd.UserID, APIKeyID: keys[0], AccountID: cmd.AccountID, RequestID: "more-old", APIKeyQuotaCost: .25},
				{UserID: cmd.UserID, APIKeyID: keys[1], AccountID: cmd.AccountID, RequestID: "more-middle", APIKeyQuotaCost: .25},
			})
			done <- err
		}()
		select {
		case err = <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("singleton locked a key before its grant")
		}
		close(barrier.resume)
		require.NoError(t, <-done)
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT array_agg(quota_used ORDER BY id)=ARRAY[.75,.75,1]::numeric[]
            AND (SELECT deadlocks=0 FROM pg_stat_database WHERE datname=current_database())
            FROM api_keys WHERE id=ANY($1::bigint[])`, pq.Array(keys[:])).Scan(&exact))
		require.True(t, exact)

	})

	t.Run("two_newly_created_platform_quotas_opposite_order", func(t *testing.T) {
		r, cmd, _, client := durableBillingFixture(t)
		ctx := repairContext(t)
		// Two independent writers pause after the empty bulk scan and
		// before either probe. No other effects serialize these requests.
		db, barrier := repairBarrierDB(t, ctx, r, "SELECT COALESCE(locked.id", 2)
		done := make(chan error, 2)
		at := time.Now().UTC()
		for i, order := range [][]string{{"openai", "anthropic"}, {"anthropic", "openai"}} {
			go func() {
				var cmds []*service.UsageBillingCommand
				for _, platform := range order {
					cmds = append(cmds, &service.UsageBillingCommand{RequestID: fmt.Sprintf("quota-%d-%s", i, platform), UserID: cmd.UserID, APIKeyID: cmd.APIKeyID,
						AccountID: cmd.AccountID, PlatformQuotaPlatform: platform, PlatformQuotaCost: .25, PlatformUsageAt: at})
				}
				out, err := (&usageBillingRepository{db: db}).ApplyBatch(ctx, cmds)
				if err == nil {
					for _, o := range out {
						if o.Result == nil || !o.Result.Applied || !o.Result.PlatformQuotaEvaluated || !o.Result.PlatformQuotaApplied {
							err = errors.New("missing mid-batch platform receipt")
						}
					}
				}
				done <- err
			}()
		}
		barrier.wait(t)
		limit := 10.0
		require.NoError(t, NewUserPlatformQuotaRepository(client).UpsertForUser(ctx, cmd.UserID, []UserPlatformQuotaRecord{
			{UserID: cmd.UserID, Platform: "anthropic", DailyLimitUSD: &limit},
			{UserID: cmd.UserID, Platform: "openai", DailyLimitUSD: &limit},
		}))
		// Hold the first writer inside the totals INSERT. Its peer must
		// already wait on the owner advisory lock before locking its row.
		gate := repairPauseWriters(t, ctx, r.db, "INSERT ON usage_platform_quota_totals")
		close(barrier.resume)
		repairWaitWriters(t, ctx, gate, 1, "pg_advisory_xact_lock")
		repairReleaseWriters(t, ctx, r.db, gate, done)
		var exact bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*)=2 AND
			bool_and(daily_usage_usd=.5 AND weekly_usage_usd=.5 AND monthly_usage_usd=.5)
			AND (SELECT count(*)=4 FROM usage_billing_dedup) FROM usage_platform_quota_totals`).Scan(&exact))
		require.True(t, exact)
	})

	t.Run("team_video_reserve_and_deposit", func(t *testing.T) {
		_, r, v, user := videoPrechargeFixture(t)
		ctx := repairContext(t)
		team := enableDepositTeam(t, r.db, user.ID)
		_, err := r.db.ExecContext(ctx, "UPDATE teams SET balance=20 WHERE id=$1", team)
		require.NoError(t, err)
		var key int64
		require.NoError(t, r.db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,team_id,name,key,quota)
            VALUES($1,$2,'video',$3,100) RETURNING id`, user.ID, team, uuid.NewString()).Scan(&key))
		v.Task.APIKeyID, v.Event.Usage.APIKeyID = key, key
		c := &v.Event.Command
		c.TeamID, c.APIKeyID, c.RequestFingerprint = &team, key, ""
		c.Normalize()
		gate := repairPauseWriters(t, ctx, r.db, "INSERT ON video_tasks")
		done := make(chan error, 2)
		go func() { done <- (&videoTaskRepository{db: r.db}).ReserveVideo(ctx, v, v.Task.ID) }()
		repairWaitWriters(t, ctx, gate, 1, "")
		go func() {
			_, err := NewTeamRepository(r.db).DepositToTeamAtomic(ctx, team, user.ID, decimal.NewFromInt(2), uuid.NewString(), "")
			done <- err
		}()
		repairWaitWriters(t, ctx, gate, 1, "FROM teams WHERE")
		repairReleaseWriters(t, ctx, r.db, gate, done)
		var exact bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=20 AND frozen_balance=2 AND
          (SELECT balance=8 FROM users WHERE id=$2) FROM teams WHERE id=$1`, team, user.ID).Scan(&exact))
		require.True(t, exact)
	})

	t.Run("team_video_capture", func(t *testing.T) {
		_, r, v, user := videoPrechargeFixture(t)
		ctx, db := repairContext(t), r.db
		money := &videoTaskRepository{db: db}
		var team, key int64
		require.NoError(t, db.QueryRowContext(ctx, "INSERT INTO teams(name,owner_user_id,balance) VALUES('Capture',$1,20) RETURNING id", user.ID).Scan(&team))
		_, err := db.ExecContext(ctx, "INSERT INTO team_members(team_id,user_id,role) VALUES($1,$2,'owner')", team, user.ID)
		require.NoError(t, err)
		require.NoError(t, db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,team_id,name,key,quota)
			VALUES($1,$2,'video', $3,100) RETURNING id`, user.ID, team, uuid.NewString()).Scan(&key))
		v.Task.APIKeyID, v.Event.Usage.APIKeyID = key, key
		v.Event.Command.TeamID, v.Event.Command.APIKeyID = &team, key
		other := *v
		other.Task.ID, other.Task.TaskID = uuid.NewString(), "video_proxy_"+uuid.NewString()
		other.Event.Command.RequestID = service.StableGrokVideoBillingRequestID(other.Task.TaskID)
		other.Event.Usage.RequestID = other.Event.Command.RequestID
		videos := []*service.VideoPrecharge{v, &other}
		for _, video := range videos {
			video.Event.Command.RequestFingerprint = ""
			video.Event.Command.Normalize()
			id := video.Task.ID
			require.NoError(t, money.ReserveVideo(ctx, video, id))
			require.NoError(t, money.BeginVideoDispatch(ctx, id))
			require.NoError(t, money.AcceptVideo(ctx, id, id))
			require.NoError(t, money.ObserveVideo(ctx, id, "completed"))
		}
		// Pause the first capture at usage_billing_quotes while the second
		// capture waits cleanly on the pre-quote teams FOR NO KEY UPDATE lock.
		gate := repairPauseWriters(t, ctx, db, "INSERT ON usage_billing_quotes")
		done := make(chan error, 2)
		for _, video := range videos {
			go func() { done <- money.FinalizeVideo(ctx, video.Task.ID) }()
		}
		repairWaitWriters(t, ctx, gate, 1, "SELECT id FROM teams WHERE id=$1 FOR NO KEY UPDATE")
		var seeded bool
		require.NoError(t, db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM account_usage_financial_pending WHERE bucket=account_usage_bucket($1))", v.Event.Usage.CreatedAt).Scan(&seeded))
		require.True(t, seeded)
		repairReleaseWriters(t, ctx, db, gate, done)
		var exact bool
		require.NoError(t, db.QueryRowContext(ctx, `SELECT balance=16 AND frozen_balance=0 AND daily_usage_usd=4 AND monthly_usage_usd=4
			AND (SELECT count(*)=2 FROM video_precharges WHERE state='settled')
			AND (SELECT count(*)=2 FROM usage_billing_quotes WHERE debited_team_id=$1 AND wallet_debit=2)
			AND (SELECT count(*)=2 FROM usage_logs) FROM teams WHERE id=$1`, team).Scan(&exact))
		require.True(t, exact)
	})

	t.Run("subscription_video_and_usage", func(t *testing.T) {
		_, r, v, user := videoPrechargeFixture(t)
		ctx, db := repairContext(t), r.db
		var group, sub int64
		require.NoError(t, db.QueryRowContext(ctx, "INSERT INTO groups(name) VALUES('Video subscription') RETURNING id").Scan(&group))
		require.NoError(t, db.QueryRowContext(ctx, `INSERT INTO user_subscriptions(user_id,group_id,starts_at,expires_at,status)
			VALUES($1,$2,now()-interval '1 hour',now()+interval '1 day','active') RETURNING id`, user.ID, group).Scan(&sub))
		v.Task.GroupID, v.Event.Usage.GroupID, v.Event.Usage.SubscriptionID = &group, &group, &sub
		c := &v.Event.Command
		c.SubscriptionID, c.SubscriptionCost, c.BalanceCost, c.BillingType = &sub, v.Amount, 0, service.BillingTypeSubscription
		c.RequestFingerprint = ""
		c.Normalize()
		price := .25
		usage := service.UsageLog{RequestID: "sub-usage", UserID: user.ID, APIKeyID: c.APIKeyID, AccountID: c.AccountID, GroupID: &group, SubscriptionID: &sub,
			Model: "sub-model", ActualCost: price, TotalCost: price, CreatedAt: time.Now().UTC(), BillingType: service.BillingTypeSubscription}
		cmd := service.UsageBillingCommand{RequestID: usage.RequestID, UserID: user.ID, APIKeyID: c.APIKeyID, AccountID: c.AccountID, SubscriptionID: &sub,
			Model: usage.Model, SubscriptionCost: price, APIKeyQuotaCost: price, QuotedActualCost: &price, BillingType: service.BillingTypeSubscription}
		gate := repairPauseWriters(t, ctx, db, "UPDATE ON user_subscriptions")
		done := make(chan error, 2)
		go func() { done <- (&videoTaskRepository{db: db}).ReserveVideo(ctx, v, "sub-video") }()
		repairWaitWriters(t, ctx, gate, 1, "")
		go func() { _, err := r.ApplyUsage(ctx, &cmd, &usage); done <- err }()
		repairWaitWriters(t, ctx, gate, 1, "SELECT id FROM user_subscriptions WHERE id=$1 FOR NO KEY UPDATE")
		repairReleaseWriters(t, ctx, db, gate, done)
		var exact bool
		require.NoError(t, db.QueryRowContext(ctx, `SELECT daily_usage_usd=2.25 AND weekly_usage_usd=2.25 AND monthly_usage_usd=2.25
			AND (SELECT quota_used=2.25 FROM api_keys WHERE id=$2)
			AND (SELECT count(*)=1 FROM video_precharges WHERE state='reserved')
			AND (SELECT count(*)=1 FROM usage_logs) FROM user_subscriptions WHERE id=$1`, sub, c.APIKeyID).Scan(&exact))
		require.True(t, exact)
	})

	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("personal_hold_v%d_and_usage", version), func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx, db := repairContext(t), r.db
			c := (repairWallet{cmd, log}).call(ctx, "personal", "openai", .25)
			hold := &service.BatchImageBalanceHoldCommand{BatchID: "repair", RequestID: service.BatchImageHoldRequestID("repair"),
				APIKeyID: cmd.APIKeyID, UserID: cmd.UserID, MonetaryVersion: version, HoldAmount: 2}
			gate := repairPauseWriters(t, ctx, db, "INSERT ON usage_logs")
			done := make(chan error, 2)
			go func() { _, err := r.ApplyUsage(ctx, c.cmd, c.usage); done <- err }()
			repairWaitWriters(t, ctx, gate, 1, "")
			go func() { _, err := r.ReserveBatchImageBalance(ctx, hold); done <- err }()
			repairWaitWriters(t, ctx, gate, 1, "SELECT id FROM users")
			repairReleaseWriters(t, ctx, db, gate, done)
			var exact bool
			require.NoError(t, db.QueryRowContext(ctx, `SELECT balance=97.75 AND frozen_balance=2
				AND (SELECT count(*)=1 FROM usage_logs) AND (SELECT count(*)=1 FROM usage_billing_quotes WHERE wallet_debit=.25)
				FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
			require.True(t, exact)
		})
	}
}

func TestBillingRepairPostgresStagedReceiptAfterConcurrentCredit(t *testing.T) {
	for _, path := range []string{"direct", "singleton", "size_1", "size_2"} {
		t.Run(path, func(t *testing.T) {
			n := 1
			if path == "size_2" {
				n = 2
			}
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			w := repairWallet{cmd, log}
			calls := []*walletSettlementCall{w.call(ctx, "first", "openai", .25), w.call(ctx, "second", "openai", .25)}[:n]
			var keys []service.UsageBillingEventKey
			if path != "direct" {
				keys = repairStage(t, ctx, r, calls...)
			}
			_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=0 WHERE id=$1", cmd.UserID)
			require.NoError(t, err)
			// The debit starts with zero visible funds. Its atomic UPDATE
			// must derive the receipt from the row after this credit commits.
			credit := repairBegin(t, ctx, r.db)
			_, err = credit.ExecContext(ctx, "UPDATE users SET balance=balance+1 WHERE id=$1", cmd.UserID)
			require.NoError(t, err)
			done := make(chan error, 1)
			receipts := make([]*service.UsageBillingRecovery, n)
			go func() {
				var applyErr error
				switch path {
				case "direct":
					receipts[0], applyErr = r.ApplyUsage(ctx, calls[0].cmd, calls[0].usage)
				case "singleton":
					receipts[0], applyErr = r.ApplyStagedUsageBilling(ctx, keys[0])
				default:
					receipts, applyErr = r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
				}
				done <- applyErr
			}()
			repairWaitBlocked(t, ctx, credit, "SELECT id FROM users")
			require.NoError(t, credit.Commit())
			require.NoError(t, <-done)
			require.Len(t, receipts, n)
			for i, c := range calls {
				c.receipt = receipts[i]
				repairReceipt(t, c, false, false)
			}
			repairCheckRows(t, ctx, r.db, calls, 1, float64(n)*.25, nil, 0)
		})
	}
}

// Route the last gateway request through a real commit with a lost reply.
// Save the exact gateway envelope first so replay uses the same fingerprint.
type repairRequestWriter struct {
	*usageBillingRepository
	lost    *usageBillingRepository
	journal *postgresWalletJournal
	receipt *service.UsageBillingRecovery
}

func (w *repairRequestWriter) ApplyUsage(ctx context.Context, c *service.UsageBillingCommand, u *service.UsageLog) (*service.UsageBillingRecovery, error) {
	writer := w.usageBillingRepository
	if c.RequestID == "lost" {
		snapshot := *u
		snapshot.User, snapshot.APIKey, snapshot.Account, snapshot.Group, snapshot.Subscription = nil, nil, nil, nil, nil
		payload, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *c, Usage: snapshot})
		if err != nil {
			return nil, err
		}
		_, err = w.journal.PersistWalletBatch(ctx, []service.WalletMutation{{Insert: &service.WalletTicket{
			RequestID: c.RequestID, APIKeyID: c.APIKeyID, Fingerprint: c.RequestFingerprint, Payload: payload, CreatedMS: time.Now().UnixMilli(),
		}}})
		if err != nil {
			return nil, err
		}
		writer = w.lost
	}
	out, err := writer.ApplyUsage(ctx, c, u)
	w.receipt = out
	return out, err
}

func TestBillingRepairPostgresPerRequestReservationLifecycle(t *testing.T) {
	r, cmd, _, client := durableBillingFixture(t)
	ctx := repairContext(t)
	_, err := r.db.ExecContext(ctx, repairQuotaInsert, cmd.UserID, "anthropic")
	require.NoError(t, err)
	cfg := walletFixtureConfig(t, r)
	cfg.Default.RateMultiplier = 1
	connector, err := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
	require.NoError(t, err)
	fault := &repairLostReply{Connector: connector}
	db := sql.OpenDB(fault)
	defer db.Close()
	j := &postgresWalletJournal{db: r.db, settlement: r}
	writer := &repairRequestWriter{usageBillingRepository: r, lost: &usageBillingRepository{db: db, seedRollupBuckets: true}, journal: j}
	redis, cache, billing := newInflightTestEnv(t, true, 60)
	user := &service.User{ID: cmd.UserID, Balance: 100}
	require.NoError(t, cache.SetUserBalance(ctx, user.ID, 100))
	gateway := service.NewGatewayService(nil, nil, nil, writer, nil, nil, nil, nil, cfg, nil, nil,
		service.NewBillingService(cfg, nil), nil, billing, nil, nil, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	// Local fallback pricing bills 10,000 input tokens at $3 per million.
	for _, tc := range []struct {
		name, request, platform string
		charges, hits           int
		wantErr                 error
	}{
		{"normal", "normal", "anthropic", 1, 1, nil},
		{"absent_quota", "absent", "openai", 2, 1, nil},
		{"duplicate", "normal", "anthropic", 2, 1, nil},
		{"conflict", "conflict", "anthropic", 2, 1, service.ErrUsageBillingRequestConflict},
		{"lost", "lost", "anthropic", 3, 2, service.ErrUsageBillingOutcomeUnknown},
	} {
		if tc.name == "lost" {
			limit := 100.
			require.NoError(t, cache.SetDurablePlatformQuotaCache(ctx, user.ID, tc.platform, &service.UserPlatformQuotaCacheEntry{SchemaVersion: service.UserPlatformQuotaCacheSchemaV1, DailyLimitUSD: &limit, DailyUsageUSD: .03}, time.Minute))
		}
		if tc.name == "conflict" {
			_, err = r.db.ExecContext(ctx, `INSERT INTO usage_logs(request_id,user_id,api_key_id,account_id,model)
				VALUES($1,$2,$3,$4,'unclaimed')`, tc.request, user.ID, cmd.APIKeyID, cmd.AccountID)
			require.NoError(t, err)
		}
		before := repairSnapshot(t, ctx, r.db)
		res, err := billing.ReserveInflight(ctx, user, nil, nil, .03)
		require.NoError(t, err)
		require.NotNil(t, res)
		done := res.Acquire()
		res.HandlerDone()
		require.Equal(t, int64(1), inflightCount(t, cache, user.ID))
		result := &service.ForwardResult{RequestID: tc.request, Model: "claude-sonnet-4"}
		result.Usage.InputTokens = 10000
		err = gateway.RecordUsage(service.WithInflightReservation(ctx, res), &service.RecordUsageInput{
			Result: result, User: user, APIKey: &service.APIKey{ID: cmd.APIKeyID, UserID: user.ID},
			Account:       &service.Account{ID: cmd.AccountID, Type: service.AccountTypeAPIKey, Platform: tc.platform},
			QuotaPlatform: tc.platform,
		})
		done()
		require.ErrorIs(t, err, tc.wantErr, tc.name)
		if tc.wantErr == nil {
			require.NotNil(t, writer.receipt)
			require.True(t, writer.receipt.Settled)
			require.Equal(t, tc.name != "duplicate", writer.receipt.Result.Applied)
			if writer.receipt.Result.Applied {
				require.True(t, writer.receipt.Result.PlatformQuotaEvaluated)
				require.Equal(t, tc.name == "normal", writer.receipt.Result.PlatformQuotaApplied)
			}
		}
		if tc.name == "duplicate" || tc.name == "conflict" {
			require.Equal(t, before, repairSnapshot(t, ctx, r.db), tc.name)
		}
		var exact bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT
			(SELECT balance=100-.03*$2 FROM users WHERE id=$1) AND
			(SELECT count(*)=$2 FROM usage_billing_dedup) AND
			(SELECT count(*)=$2 FROM usage_billing_quotes) AND
			(SELECT count(*)=$2 FROM usage_logs WHERE request_id<>'conflict') AND
			(SELECT count(*)=$2 FROM usage_billing_dedup d
			 JOIN usage_billing_quotes q USING(request_id,api_key_id)
			 JOIN usage_logs u USING(request_id,api_key_id)
			 WHERE q.request_fingerprint=d.request_fingerprint AND q.wallet_debit=.03 AND u.actual_cost=.03
			 AND u.user_id=$1 AND u.input_tokens=10000) AND
			(SELECT count(*)=1 AND bool_and(daily_usage_usd=.03*$3 AND weekly_usage_usd=.03*$3 AND monthly_usage_usd=.03*$3)
			 FROM usage_platform_quota_totals)`, user.ID, tc.charges, tc.hits).Scan(&exact))
		require.True(t, exact, tc.name)
		if tc.name != "lost" {
			require.Zero(t, inflightCount(t, cache, user.ID), tc.name)
			balance, err := cache.GetUserBalance(ctx, user.ID)
			if tc.name == "duplicate" {
				// Foreground duplicate conservatively invalidates balance cache so a
				// prior crash before cache sync never leaves a stale higher balance.
				require.Error(t, err)
				require.NoError(t, cache.SetUserBalance(ctx, user.ID, 100-.03*float64(tc.charges)))
			} else {
				require.NoError(t, err)
				require.InDelta(t, 100-.03*float64(tc.charges), balance, 1e-8)
			}
			continue
		}
		require.True(t, fault.committed.Load() && fault.probed.Load())
		require.Equal(t, int64(1), inflightCount(t, cache, user.ID))
		committed := repairSnapshot(t, ctx, r.db)
		tickets, err := j.ClaimWalletBatch(ctx, 1)
		require.NoError(t, err)
		require.Len(t, tickets, 1)
		var event service.UsageBillingEvent
		require.NoError(t, json.Unmarshal(tickets[0].Payload, &event))
		replayed, err := j.ApplyUsage(ctx, &event.Command, &event.Usage)
		require.NoError(t, err)
		require.True(t, replayed.Settled)
		require.False(t, replayed.Result.Applied)
		require.Equal(t, committed, repairSnapshot(t, ctx, r.db))
		require.Equal(t, int64(1), inflightCount(t, cache, user.ID))
		// The first replay lost its acknowledgement. Expire only this lease
		// and let the production journal worker repeat cache work and ACK it.
		_, present, err := cache.GetDurablePlatformQuotaCache(ctx, user.ID, tc.platform)
		require.NoError(t, err)
		require.True(t, present)
		_, err = r.db.ExecContext(ctx, "UPDATE billing_wallet_journal SET due_ms=0 WHERE id=$1", tickets[0].ID)
		require.NoError(t, err)
		cfg.Billing.UsageOutboxEnabled = false
		cfg.Billing.UsageJournalConnections = 0
		cfg.Billing.UserPlatformQuotaCacheTTLSeconds = 120
		cfg.Billing.InflightReservation.AggregationEpoch = "test"
		lanes := service.NewUsageBillingLaneCombiner(r)
		defer lanes.Stop()
		configured, err := service.ProvideConfiguredUsageBillingRepository(lanes, cfg)
		require.NoError(t, err)
		worker := service.ProvideUsageRecordWorkerPool(cfg, configured, billing, nil, nil)
		defer worker.Stop()
		require.Eventually(t, func() bool {
			pending, blocked, err := j.WalletBacklog(ctx)
			return err == nil && pending == 0 && blocked == 0
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, committed, repairSnapshot(t, ctx, r.db))
		_, present, err = cache.GetDurablePlatformQuotaCache(ctx, user.ID, tc.platform)
		require.NoError(t, err)
		require.False(t, present)
		pending, blocked, err := j.WalletBacklog(ctx)
		require.NoError(t, err)
		require.Zero(t, pending+blocked)
		reload := service.NewBillingCacheService(cache, NewUserRepository(client, r.db), nil, nil, nil, nil, cfg, NewUserPlatformQuotaServiceAdapter(NewUserPlatformQuotaRepository(client)))
		defer reload.Stop()
		balance, err := reload.GetUserBalance(ctx, user.ID)
		require.NoError(t, err)
		require.Equal(t, 99.91, balance)
		require.NoError(t, reload.CheckUserPlatformQuotaEligibilityForRequest(ctx, user, nil, nil, tc.platform))
		_, present, err = cache.GetDurablePlatformQuotaCache(ctx, user.ID, tc.platform)
		require.NoError(t, err)
		require.False(t, present, "the recovery fence still suppresses DB fills")
		redis.FastForward(11 * time.Second)
		require.NoError(t, reload.CheckUserPlatformQuotaEligibilityForRequest(ctx, user, nil, nil, tc.platform))
		quota, ok, err := cache.GetDurablePlatformQuotaCache(ctx, user.ID, tc.platform)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, .06, quota.DailyUsageUSD)
		require.Equal(t, int64(1), inflightCount(t, cache, user.ID))
		balance, err = reload.GetUserBalance(ctx, user.ID)
		require.NoError(t, err)
		require.Equal(t, 99.91, balance)
		require.Eventually(t, func() bool {
			actual, err := cache.GetUserBalance(ctx, user.ID)
			return err == nil && actual == 99.91
		}, time.Second, time.Millisecond)
		redis.FastForward(61 * time.Second)
		require.Zero(t, inflightCount(t, cache, user.ID))
	}
}

func TestBillingRepairPostgresRefreshBetweenSeedAndSettlement(t *testing.T) {
	r, cmd, log, client := durableBillingFixture(t)
	ctx := repairContext(t)
	log.CreatedAt = time.Now().UTC().Truncate(5 * time.Minute).Add(-15 * time.Minute)
	worker := newDashboardAggregationRepositoryWithSQL(r.db)
	// Match only the in-transaction statement, after the seed committed.
	db, barrier := repairBarrierDB(t, ctx, r, ") SELECT bucket,pg_advisory_xact_lock_shared", 1)
	writer := &usageBillingRepository{db: db, seedRollupBuckets: true}
	c := (repairWallet{cmd, log}).call(ctx, "late", "openai", .25)
	var quota int64
	require.NoError(t, r.db.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, "openai").Scan(&quota))
	lock := repairBegin(t, ctx, r.db)
	_, err := lock.ExecContext(ctx, "SELECT id FROM user_platform_quotas WHERE id=$1 FOR UPDATE", quota)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { _, err := writer.ApplyUsage(ctx, c.cmd, c.usage); done <- err }()
	barrier.wait(t)
	refreshed, err := worker.RefreshAccountUsageFinancial(ctx)
	require.NoError(t, err)
	require.True(t, refreshed)
	check := func(expected bool) {
		var pending bool
		require.NoError(t, r.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM account_usage_financial_pending WHERE bucket=$1)", log.CreatedAt).Scan(&pending))
		require.Equal(t, expected, pending)
	}
	check(false)
	close(barrier.resume)
	repairWaitBlocked(t, ctx, lock, "user_platform_quotas")
	check(true)
	refreshed, err = worker.RefreshAccountUsageFinancial(ctx)
	require.NoError(t, err)
	require.False(t, refreshed)
	// The reseeded tuple must be committed even while this writer is stuck.
	user := mustCreateUser(t, client, &service.User{Balance: 100})
	key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, Name: "other", Quota: 100})
	account := mustCreateAccount(t, client, &service.Account{Name: "other", Type: service.AccountTypeAPIKey})
	other := repairWallet{cmd, log}
	other.cmd.UserID, other.log.UserID = user.ID, user.ID
	other.cmd.APIKeyID, other.log.APIKeyID = key.ID, key.ID
	other.cmd.AccountID, other.log.AccountID = account.ID, account.ID
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	independent := other.call(ctx, "other-late", "openai", .5)
	rec, err := r.ApplyUsage(ctx, independent.cmd, independent.usage)
	require.NoError(t, err)
	require.True(t, rec.Result.BalanceQueued)
	repairFlush(t, ctx, r, 1)
	require.NoError(t, lock.Commit())
	require.NoError(t, <-done)
	refreshed, err = worker.RefreshAccountUsageFinancial(ctx)
	require.NoError(t, err)
	require.True(t, refreshed)
	check(false)
	cleanup := NewUsageCleanupRepository(nil, r.db)
	n, err := cleanup.DeleteUsageLogsBatch(ctx, service.UsageCleanupFilters{StartTime: log.CreatedAt, EndTime: log.CreatedAt.Add(time.Minute)}, 1)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	check(true)
}

func TestBillingRepairPostgresPoisonPlatformBatch(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			w := repairWallet{cmd, log}
			a, bad, b := w.call(ctx, "left", "openai", .25), w.call(ctx, "malformed", "openai", .75), w.call(ctx, "right", "openai", .5)
			if staged {
				keys := []service.UsageBillingEventKey{
					{RequestID: a.cmd.RequestID, APIKeyID: a.cmd.APIKeyID},
					{RequestID: bad.cmd.RequestID, APIKeyID: bad.cmd.APIKeyID},
					{RequestID: b.cmd.RequestID, APIKeyID: b.cmd.APIKeyID},
				}
				repairStage(t, ctx, r, a, b)
				bad.cmd.Normalize()
				bad.cmd.PlatformQuotaPlatform = ""
				badRaw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *bad.cmd, Usage: *bad.usage})
				require.NoError(t, err)
				_, err = r.db.ExecContext(ctx, `INSERT INTO usage_billing_events(request_id,api_key_id,request_fingerprint,schema_version,payload,observed_at)
					VALUES($1,$2,$3,1,$4::jsonb,$5)`, bad.cmd.RequestID, bad.cmd.APIKeyID, bad.cmd.RequestFingerprint, string(badRaw), bad.usage.CreatedAt)
				require.NoError(t, err)
				batch := make([]*stagedBillingRequest, len(keys))
				for i, key := range keys {
					batch[i] = &stagedBillingRequest{ctx: ctx, key: key, done: make(chan stagedBillingOutcome, 1)}
				}
				r.stagedLanes.execute(strconv.FormatInt(cmd.UserID, 10), r, batch)
				for i, req := range batch {
					out := <-req.done
					if i == 1 {
						require.ErrorIs(t, out.err, service.ErrUsageBillingRequestConflict)
						require.False(t, service.BillingRemainsRecoverable(out.err))
					} else {
						require.NoError(t, out.err)
						require.True(t, out.recovery.Settled && out.recovery.Result.Applied)
					}
				}
				var exact bool
				require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*)=3 AND bool_and(state=CASE WHEN request_id='malformed' THEN 'blocked' ELSE 'applied' END)
                 AND count(*) FILTER (WHERE request_id='malformed' AND failure_code='request_conflict')=1
				 AND (SELECT count(*)=2 AND sum(actual_cost)=.75 FROM usage_logs)
				 AND (SELECT count(*)=2 FROM usage_billing_quotes) FROM usage_billing_events`).Scan(&exact))
				require.True(t, exact)
			} else {
				bad.cmd.PlatformQuotaPlatform = ""
				out, err := r.ApplyBatch(ctx, []*service.UsageBillingCommand{a.cmd, bad.cmd, b.cmd})
				require.NoError(t, err)
				require.ErrorIs(t, out[1].Err, service.ErrUsageBillingRequestConflict)
				require.True(t, out[0].Result.Applied && out[2].Result.Applied)
			}
			var exact bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=99.25 AND
			 (SELECT count(*)=2 AND bool_and(request_id<>'malformed') FROM usage_billing_dedup)
			 FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
			require.True(t, exact)
		})
	}
}

func TestBillingRepairPostgresChronologicalCreditBisection(t *testing.T) {
	for _, bisect := range []bool{false, true} {
		t.Run(fmt.Sprint(bisect), func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=12 WHERE id=$1", cmd.UserID)
			require.NoError(t, err)
			_, err = r.db.ExecContext(ctx, "INSERT INTO auto_credit_config(user_id,enabled,threshold,amount,cap) VALUES($1,true,10,2,10)", cmd.UserID)
			require.NoError(t, err)
			_, err = r.db.ExecContext(ctx, "SELECT setval(pg_get_serial_sequence('billing_balance_settlements','id'),127,false)")
			require.NoError(t, err)
			w := repairWallet{cmd, log}
			for _, call := range []*walletSettlementCall{w.call(ctx, "first", "openai", 1), w.call(ctx, "second", "openai", 5)} {
				out, err := r.ApplyUsage(ctx, call.cmd, call.usage)
				require.NoError(t, err)
				require.True(t, out.Result.BalanceQueued)
			}
			if bisect {
				_, err = r.db.ExecContext(ctx, `CREATE SEQUENCE fail_once;
				CREATE FUNCTION split_once() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN IF nextval('fail_once')=1 THEN RAISE EXCEPTION 'split this group'; END IF; RETURN NEW; END $$;
				CREATE TRIGGER split_once BEFORE UPDATE ON usage_billing_quotes FOR EACH ROW EXECUTE FUNCTION split_once()`)
				require.NoError(t, err)
			}
			repairFlush(t, ctx, r, 2)
			var exact bool
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=8 AND
			 (SELECT count(*)=1 AND bool_and(balance_before=6 AND balance_after=8 AND trigger_identity LIKE '%:second') FROM auto_credit_ledger)
			 FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
			require.True(t, exact)
		})
	}
}

func TestBillingRepairPostgresMixedTeamCredit(t *testing.T) {
	for _, path := range []string{"legacy", "staged", "queued", "personal", "rejected_team"} {
		t.Run(path, func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			team := enableDepositTeam(t, r.db, cmd.UserID)
			var key int64
			require.NoError(t, r.db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,team_id,name,key) VALUES($1,$2,'mixed',$3) RETURNING id`, cmd.UserID, team, uuid.NewString()).Scan(&key))
			_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=12 WHERE id=$1", cmd.UserID)
			require.NoError(t, err)
			_, err = r.db.ExecContext(ctx, "INSERT INTO auto_credit_config(user_id,enabled,threshold,amount,cap) VALUES($1,true,10,2,10)", cmd.UserID)
			require.NoError(t, err)
			w := repairWallet{cmd, log}
			a, b := w.call(ctx, "one", "openai", 5), w.call(ctx, "two", "openai", 1)
			free := &service.UsageBillingCommand{RequestID: "team", UserID: cmd.UserID, AccountID: cmd.AccountID, TeamID: &team, APIKeyID: key}
			if path == "queued" {
				r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
				for _, c := range []*walletSettlementCall{a, b} {
					rec, err := r.ApplyUsage(ctx, c.cmd, c.usage)
					require.NoError(t, err)
					require.True(t, rec.Result.BalanceQueued)
				}
				repairFlush(t, ctx, r, 2)
			} else {
				var first, last *service.UsageBillingApplyResult
				_, err = r.db.ExecContext(ctx, repairQuotaInsert, cmd.UserID, "openai")
				require.NoError(t, err)
				if path != "staged" {
					commands := []*service.UsageBillingCommand{a.cmd, free, b.cmd}
					if path == "legacy" {
						free.PlatformQuotaPlatform, free.PlatformQuotaCost, free.PlatformUsageAt = "openai", .5, log.CreatedAt
					}
					if path == "personal" {
						commands = []*service.UsageBillingCommand{a.cmd, b.cmd}
					}
					if path == "rejected_team" {
						free.PlatformQuotaCost = 1
					}
					out, err := r.ApplyBatch(ctx, commands)
					require.NoError(t, err)
					if path == "rejected_team" {
						require.ErrorIs(t, out[1].Err, service.ErrUsageBillingRequestConflict)
					}
					if path == "legacy" {
						require.True(t, out[1].Result.PlatformQuotaApplied && out[1].Result.PlatformQuotaEvaluated)
					}
					first, last = out[0].Result, out[len(out)-1].Result
				} else {
					zero := w.call(ctx, "team", "", 0)
					zero.cmd.TeamID, zero.cmd.APIKeyID, zero.usage.APIKeyID, zero.cmd.RequestFingerprint = &team, key, key, ""
					zero.cmd.PlatformQuotaPlatform, zero.cmd.PlatformQuotaCost = "openai", .5
					zero.cmd.Normalize()
					keys := repairStage(t, ctx, r, a, zero, b)
					out, err := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
					require.NoError(t, err)
					require.True(t, out[1].Result.PlatformQuotaApplied && out[1].Result.PlatformQuotaEvaluated)
					first, last = &out[0].Result, &out[2].Result
				}
				require.True(t, first.PlatformQuotaEvaluated && first.PlatformQuotaApplied)
				require.True(t, last.PlatformQuotaEvaluated && last.PlatformQuotaApplied)
				require.True(t, last.AutoCreditIssued)
				if path == "staged" {
					require.False(t, first.AutoCreditIssued)
					require.Equal(t, 7., *first.NewBalance)
					require.Equal(t, 8., *last.NewBalance)
				} else {
					require.True(t, first.AutoCreditIssued)
					require.Equal(t, 9., *first.NewBalance)
					require.Equal(t, 10., *last.NewBalance)
				}
			}
			var before, after pq.Float64Array
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT array_agg(balance_before ORDER BY epoch),
                array_agg(balance_after ORDER BY epoch) FROM auto_credit_ledger WHERE user_id=$1`, cmd.UserID).Scan(&before, &after))
			var balance float64
			require.NoError(t, r.db.QueryRowContext(ctx, "SELECT balance FROM users WHERE id=$1", cmd.UserID).Scan(&balance))
			if path == "staged" {
				require.Equal(t, pq.Float64Array{6}, before)
				require.Equal(t, pq.Float64Array{8}, after)
				require.Equal(t, 8., balance)
			} else {
				require.Equal(t, pq.Float64Array{7, 8}, before)
				require.Equal(t, pq.Float64Array{9, 10}, after)
				require.Equal(t, 10., balance)
			}
		})
	}
}

func TestBillingRepairPostgresVideoQuotaMiss(t *testing.T) {
	ctx, r, v, user := videoPrechargeFixture(t)
	c := &v.Event.Command
	c.PlatformQuotaPlatform, c.PlatformQuotaCost, c.PlatformUsageAt = "openai", v.Amount, v.Event.Usage.CreatedAt
	c.RequestFingerprint = ""
	c.Normalize()
	money := &videoTaskRepository{db: r.db}
	require.NoError(t, money.ReserveVideo(ctx, v, v.Task.ID))
	require.False(t, v.PlatformQuotaApplied)
	stored, err := money.FindVideo(ctx, user.ID, c.APIKeyID, v.Task.TaskID)
	require.NoError(t, err)
	require.False(t, stored.PlatformQuotaApplied)
}

func TestBillingRepairDeductTransportReplay(t *testing.T) {
	_, cache, _ := newInflightTestEnv(t, true, 60)
	ctx := t.Context()
	require.NoError(t, cache.SetUserBalance(ctx, 1, 1))
	keys := []string{billingBalanceKey(1), "billing:deduct_once:replay", balanceFenceKey(1)}
	for _, want := range []int64{1, 0} {
		actual, err := deductBalanceScript.Run(ctx, cache.rdb, keys, .25, 300).Int64()
		require.NoError(t, err)
		require.Equal(t, want, actual)
	}
	require.NoError(t, cache.DeductUserBalance(ctx, 1, .25))
	balance, err := cache.GetUserBalance(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, .5, balance)
}

func TestBillingRepairPostgresDeferredCreditPrefix(t *testing.T) {
	r, cmd, log, _ := durableBillingFixture(t)
	ctx := repairContext(t)
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=12 WHERE id=$1", cmd.UserID)
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, "INSERT INTO auto_credit_config(user_id,enabled,threshold,amount,cap) VALUES($1,true,10,2,10)", cmd.UserID)
	require.NoError(t, err)
	w := repairWallet{cmd, log}
	for _, c := range []*walletSettlementCall{w.call(ctx, "first", "openai", 1), w.call(ctx, "second", "openai", 5)} {
		rec, err := r.ApplyUsage(ctx, c.cmd, c.usage)
		require.NoError(t, err)
		require.True(t, rec.Result.BalanceQueued)
	}
	_, err = r.db.ExecContext(ctx, `CREATE FUNCTION fail_first() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.request_id='first' THEN RAISE EXCEPTION 'poison'; END IF; RETURN NEW; END $$;
    CREATE TRIGGER fail_first BEFORE UPDATE ON usage_billing_quotes FOR EACH ROW EXECUTE FUNCTION fail_first()`)
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		batch, err := r.FlushBalanceSettlements(ctx)
		require.NoError(t, err)
		require.Equal(t, 2-i, batch.Deferred)
		var unchanged bool
		require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=12 AND NOT EXISTS(SELECT 1 FROM auto_credit_ledger)
         AND (SELECT count(*)=2 FROM billing_balance_settlements) FROM users WHERE id=$1`, cmd.UserID).Scan(&unchanged))
		require.True(t, unchanged)
		_, err = r.db.ExecContext(ctx, `UPDATE billing_balance_settlements SET available_at=CASE WHEN request_id='first' THEN now()+interval '1 hour' ELSE now() END`)
		require.NoError(t, err)
	}
	_, err = r.db.ExecContext(ctx, `DROP TRIGGER fail_first ON usage_billing_quotes;UPDATE billing_balance_settlements SET available_at=now()`)
	require.NoError(t, err)
	repairFlush(t, ctx, r, 2)
	var exact bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=8 AND
      (SELECT count(*)=1 AND bool_and(balance_before=6 AND balance_after=8 AND trigger_identity LIKE '%:second') FROM auto_credit_ledger)
      FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
	require.True(t, exact)
}

func TestBillingRepairPostgresUniqueConflictRollback(t *testing.T) {
	for _, kind := range []string{"quote", "agent"} {
		t.Run(kind, func(t *testing.T) {
			r, cmd, log, client := durableBillingFixture(t)
			ctx := repairContext(t)
			c := (repairWallet{cmd, log}).call(ctx, "collision", "openai", .5)
			r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			if kind == "agent" {
				agent := mustCreateUser(t, client, &service.User{})
				group := mustCreateGroup(t, client, &service.Group{Name: "repair-agent", Platform: service.PlatformOpenAI, RateMultiplier: 1})
				terms := &service.AgentBillingSnapshot{AgentUserID: agent.ID, GroupID: group.ID, PurchaseMultiplier: .5, SellMultiplier: 1, CustomerRateMultiplier: 1, BaseCost: .5, CustomerCost: .5, PurchaseAmount: .25, CommissionAmount: .25}
				c.usage.GroupID, c.usage.AgentPricing, c.cmd.AgentPricing = &group.ID, terms, terms
				c.cmd.RequestFingerprint = ""
				c.cmd.Normalize()
			}
			tx := repairBegin(t, ctx, r.db)
			if kind == "quote" {
				require.NoError(t, writeUsageBillingQuote(ctx, tx, c.cmd, true))
			} else {
				require.NoError(t, insertAgentSettlement(ctx, tx, c.cmd))
			}
			require.NoError(t, tx.Commit())
			before := repairSnapshot(t, ctx, r.db)
			_, err := r.ApplyUsage(ctx, c.cmd, c.usage)
			require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
			var pg *pq.Error
			require.ErrorAs(t, err, &pg)
			require.Equal(t, pq.ErrorCode("23505"), pg.Code)
			require.Equal(t, before, repairSnapshot(t, ctx, r.db))
			_, err = r.ApplyBatch(ctx, []*service.UsageBillingCommand{c.cmd})
			require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
			require.Equal(t, before, repairSnapshot(t, ctx, r.db))
		})
	}
}

func TestBillingRepairPostgresActiveKeyRetirement(t *testing.T) {
	r, cmd, log, _ := durableBillingFixture(t)
	ctx := repairContext(t)
	var grant, key int64
	require.NoError(t, r.db.QueryRowContext(ctx, `WITH app AS (
        INSERT INTO oauth_apps(client_id,config,secret_hash) VALUES($1,'{}','') RETURNING id)
        INSERT INTO oauth_app_grants(app_id,user_id) SELECT id,$2 FROM app RETURNING id`, uuid.NewString(), cmd.UserID).Scan(&grant))
	require.NoError(t, r.db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,name,key) VALUES($1,'managed',$2) RETURNING id`, cmd.UserID, "app:"+uuid.NewString()).Scan(&key))
	_, err := r.db.ExecContext(ctx, `INSERT INTO oauth_app_bindings(grant_id,api_key_id,group_id) VALUES($1,$2,1)`, grant, key)
	require.NoError(t, err)
	db, barrier := repairBarrierDB(t, ctx, r, "SELECT k.id FROM api_keys k WHERE k.id IN", 1)
	cmd.APIKeyID, log.APIKeyID = key, key
	c := (repairWallet{cmd, log}).call(ctx, "active-key", "openai", .25)
	done := make(chan error, 1)
	go func() {
		_, err := (&usageBillingRepository{db: db, seedRollupBuckets: true}).ApplyUsage(ctx, c.cmd, c.usage)
		done <- err
	}()
	barrier.wait(t)
	// The grant must already be owned while the key is still active.
	retire := repairBegin(t, ctx, r.db)
	var id int64
	require.ErrorIs(t, retire.QueryRowContext(ctx, "SELECT id FROM oauth_app_grants WHERE id=$1 FOR UPDATE SKIP LOCKED", grant).Scan(&id), sql.ErrNoRows)
	var pid int
	require.NoError(t, retire.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	retired := make(chan error, 1)
	go func() {
		_, err := retire.ExecContext(ctx, "UPDATE oauth_app_grants SET revoked_at=now() WHERE id=$1", grant)
		if err == nil {
			_, err = retire.ExecContext(ctx, "UPDATE oauth_app_bindings SET retired_at=now() WHERE grant_id=$1", grant)
		}
		if err == nil {
			err = retire.Commit()
		}
		retired <- err
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		return r.db.QueryRowContext(ctx, "SELECT cardinality(pg_blocking_pids($1))>0", pid).Scan(&waiting) == nil && waiting
	}, 3*time.Second, time.Millisecond)
	close(barrier.resume)
	require.NoError(t, <-done)
	require.NoError(t, <-retired)
	var exact bool
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT deleted_at IS NOT NULL AND quota_used=.25 FROM api_keys WHERE id=$1", key).Scan(&exact))
	require.True(t, exact)
}

func TestBillingRepairRedisMutationFences(t *testing.T) {
	mr, writer, _ := newInflightTestEnv(t, true, 60)
	reader := &billingCache{rdb: writer.rdb}
	ctx := t.Context()
	for i, op := range []string{"deduct", "invalidate", "existing"} {
		id := int64(i + 1)
		switch op {
		case "deduct":
			require.NoError(t, writer.DeductUserBalance(ctx, id, 10))
		case "invalidate":
			require.NoError(t, writer.InvalidateUserBalance(ctx, id))
		case "existing":
			require.NoError(t, writer.SetUserBalance(ctx, id, 90))
		}
		require.NoError(t, reader.PopulateUserBalance(ctx, id, 100))
		value, err := writer.GetUserBalance(ctx, id)
		if op == "existing" {
			require.NoError(t, err)
			require.Equal(t, 90., value)
		} else {
			require.Error(t, err)
		}
		mr.FastForward(11 * time.Second)
		require.NoError(t, reader.PopulateUserBalance(ctx, id, 90))
		value, err = writer.GetUserBalance(ctx, id)
		require.NoError(t, err)
		require.Equal(t, 90., value)
	}
	const platform = "openai"
	limit := 10.
	for i, entry := range []*service.UserPlatformQuotaCacheEntry{
		{SchemaVersion: service.UserPlatformQuotaCacheSchemaV1},
		{SchemaVersion: service.UserPlatformQuotaCacheSchemaV1, WeeklyLimitUSD: &limit},
		{SchemaVersion: service.UserPlatformQuotaCacheSchemaV1, DailyUsageUSD: 3.5},
		{},
	} {
		require.NoError(t, writer.SetDurablePlatformQuotaCache(ctx, 1, platform, entry, time.Minute))
		require.NoError(t, reader.DeleteConfiguredDurablePlatformQuotaCache(ctx, 1, platform))
		_, present, err := writer.GetDurablePlatformQuotaCache(ctx, 1, platform)
		require.NoError(t, err)
		require.Equal(t, i == 0, present)
		mr.FastForward(11 * time.Second)
		require.NoError(t, reader.DeleteDurablePlatformQuotaCache(ctx, 1, platform))
		require.NoError(t, writer.PopulateDurablePlatformQuotaCache(ctx, 1, platform, entry, time.Minute))
		_, present, err = reader.GetDurablePlatformQuotaCache(ctx, 1, platform)
		require.NoError(t, err)
		require.False(t, present, "confirmed hit must evict even an unlimited sentinel and fence late fills")
		mr.FastForward(11 * time.Second)
		require.NoError(t, writer.PopulateDurablePlatformQuotaCache(ctx, 1, platform, entry, time.Minute))
		_, present, err = reader.GetDurablePlatformQuotaCache(ctx, 1, platform)
		require.NoError(t, err)
		require.True(t, present)
		require.NoError(t, writer.DeleteUserPlatformQuotaCache(ctx, 1, platform))
		require.NoError(t, reader.PopulateDurablePlatformQuotaCache(ctx, 1, platform, entry, time.Minute))
		_, present, err = reader.GetDurablePlatformQuotaCache(ctx, 1, platform)
		require.NoError(t, err)
		require.False(t, present)
	}
}

func TestBillingRepairRedisRefreshOnlyLiveUnfencedQuota(t *testing.T) {
	mr, cache, _ := newInflightTestEnv(t, true, 60)
	ctx := t.Context()
	const platform = "openai"
	limit := 10.
	entry := &service.UserPlatformQuotaCacheEntry{SchemaVersion: service.UserPlatformQuotaCacheSchemaV1, DailyUsageUSD: 3, DailyLimitUSD: &limit}
	refresh := func() {
		require.NoError(t, cache.RefreshDurablePlatformQuotaCache(ctx, 1, platform, entry, time.Minute))
	}
	refresh()
	_, present, err := cache.GetDurablePlatformQuotaCache(ctx, 1, platform)
	require.NoError(t, err)
	require.False(t, present)
	require.NoError(t, cache.DeleteUserPlatformQuotaCache(ctx, 1, platform))
	require.NoError(t, cache.SetDurablePlatformQuotaCache(ctx, 1, platform, entry, time.Minute))
	entry.DailyUsageUSD = 0
	refresh()
	got, present, err := cache.GetDurablePlatformQuotaCache(ctx, 1, platform)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, 3., got.DailyUsageUSD)
	mr.FastForward(11 * time.Second)
	refresh()
	got, present, err = cache.GetDurablePlatformQuotaCache(ctx, 1, platform)
	require.NoError(t, err)
	require.True(t, present)
	require.Zero(t, got.DailyUsageUSD)
}

func TestBillingRepairRedisBalanceVersions(t *testing.T) {
	mr, writer, _ := newInflightTestEnv(t, true, 60)
	reader := &billingCache{rdb: writer.rdb}
	ctx := t.Context()
	for i, path := range []string{"warm", "cold", "refill", "eviction"} {
		user := int64(10 + i)
		if path != "cold" {
			require.NoError(t, writer.SetUserBalance(ctx, user, 100))
		}
		version := reader.ObserveBalanceCacheVersion(ctx, user)
		require.Equal(t, path == "cold", version == 0)
		switch path {
		case "cold", "eviction":
			if path == "eviction" {
				require.NoError(t, writer.InvalidateUserBalance(ctx, user))
				mr.FastForward(11 * time.Second)
			}
			require.NoError(t, writer.PopulateUserBalance(ctx, user, 90))
		case "refill":
			require.NoError(t, writer.SetUserBalance(ctx, user, 90))
		}
		if path != "warm" {
			require.Greater(t, reader.ObserveBalanceCacheVersion(ctx, user), version)
		}
		require.NoError(t, reader.DeductUserBalanceWithVersion(ctx, user, 10, version))
		if path != "warm" {
			require.Zero(t, writer.ObserveBalanceCacheVersion(ctx, user))
			require.NoError(t, writer.PopulateUserBalance(ctx, user, 100))
			_, err := writer.GetUserBalance(ctx, user)
			require.Error(t, err)
			mr.FastForward(11 * time.Second)
			require.NoError(t, writer.PopulateUserBalance(ctx, user, 90))
		}
		balance, err := writer.GetUserBalance(ctx, user)
		require.NoError(t, err)
		require.Equal(t, 90., balance, path)
	}
}

func TestBillingRepairPostgresGrantBeforeKeyMutation(t *testing.T) {
	for _, op := range []string{"delete", "audit", "disable"} {
		t.Run(op, func(t *testing.T) {
			r, cmd, _, client := durableBillingFixture(t)
			ctx := repairContext(t)
			var grant, key int64
			require.NoError(t, r.db.QueryRowContext(ctx, `WITH app AS (
 INSERT INTO oauth_apps(client_id,config,secret_hash) VALUES($1,'{}','') RETURNING id)
 INSERT INTO oauth_app_grants(app_id,user_id) SELECT id,$2 FROM app RETURNING id`, uuid.NewString(), cmd.UserID).Scan(&grant))
			require.NoError(t, r.db.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,name,key) VALUES($1,'managed',$2) RETURNING id`, cmd.UserID, "app:"+uuid.NewString()).Scan(&key))
			_, err := r.db.ExecContext(ctx, `INSERT INTO oauth_app_bindings(grant_id,api_key_id,group_id) VALUES($1,$2,1)`, grant, key)
			require.NoError(t, err)
			gate := repairBegin(t, ctx, r.db)
			_, err = gate.ExecContext(ctx, "SELECT id FROM oauth_app_grants WHERE id=$1 FOR UPDATE", grant)
			require.NoError(t, err)
			repo := &apiKeyRepository{client: client, sql: r.db}
			done := make(chan error, 1)
			go func() {
				switch op {
				case "delete":
					done <- repo.Delete(ctx, key)
				case "audit":
					done <- repo.DeleteWithAudit(ctx, key)
				case "disable":
					done <- repo.Update(ctx, &service.APIKey{ID: key, Status: "inactive"}, service.APIKeyUpdateFields{Status: true})
				}
			}()
			repairWaitBlocked(t, ctx, gate, "SELECT g.id FROM oauth_app_grants")
			_, err = gate.ExecContext(ctx, "SELECT id FROM api_keys WHERE id=$1 FOR UPDATE NOWAIT", key)
			require.NoError(t, err)
			require.NoError(t, gate.Commit())
			require.NoError(t, <-done)
		})
	}
}

func TestBillingRepairPostgresUsageForeignKeyOrder(t *testing.T) {
	for _, path := range []string{"wallet", "staged"} {
		for _, table := range []string{"accounts", "api_keys"} {
			t.Run(path+"/"+table, func(t *testing.T) {
				r, cmd, log, client := durableBillingFixture(t)
				ctx := repairContext(t)
				w := repairWallet{cmd, log}
				low := w.call(ctx, "low", "openai", 1)
				key := mustCreateApiKey(t, client, &service.APIKey{UserID: cmd.UserID, Key: uuid.NewString(), Name: "higher", Quota: 100})
				account := mustCreateAccount(t, client, &service.Account{Name: uuid.NewString(), Type: service.AccountTypeAPIKey})
				w.cmd.APIKeyID, w.log.APIKeyID = key.ID, key.ID
				w.cmd.AccountID, w.log.AccountID = account.ID, account.ID
				high := w.call(ctx, "high", "openai", 1)
				var keys []service.UsageBillingEventKey
				if path == "staged" {
					keys = repairStage(t, ctx, r, high, low)
				}
				first, last := cmd.AccountID, account.ID
				if table == "api_keys" {
					first, last = cmd.APIKeyID, key.ID
				}
				require.Less(t, first, last)
				gate := repairBegin(t, ctx, r.db)
				_, err := gate.ExecContext(ctx, "SELECT id FROM "+table+" WHERE id=$1 FOR UPDATE", first)
				require.NoError(t, err)
				done := make(chan error, 1)
				go func() {
					if path == "wallet" {
						done <- r.commitWalletBatch([]*walletSettlementCall{high, low})
						return
					}
					_, err := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
					done <- err
				}()
				waitQuery := "SELECT id FROM " + table + " WHERE id=ANY"
				if table == "api_keys" {
					waitQuery = "SELECT id FROM api_keys WHERE id IN"
				}
				repairWaitBlocked(t, ctx, gate, waitQuery)
				_, err = gate.ExecContext(ctx, "SELECT id FROM "+table+" WHERE id=$1 FOR UPDATE NOWAIT", last)
				require.NoError(t, err)
				require.NoError(t, gate.Commit())
				require.NoError(t, <-done)
				var n int
				require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*) FROM usage_logs WHERE user_id=$1", cmd.UserID).Scan(&n))
				require.Equal(t, 2, n)
			})
		}
	}
}

func TestBillingRepairPostgresCreditOrder(t *testing.T) {
	for _, path := range []string{"producer", "batch_producer", "direct", "enable_while_waiting"} {
		t.Run(path, func(t *testing.T) {
			r, cmd, log, _ := durableBillingFixture(t)
			ctx := repairContext(t)
			r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=12 WHERE id=$1", cmd.UserID)
			require.NoError(t, err)
			const configure = `INSERT INTO auto_credit_config(user_id,enabled,threshold,amount,cap) VALUES($1,true,10,2,10)`
			if path != "enable_while_waiting" {
				_, err = r.db.ExecContext(ctx, configure, cmd.UserID)
				require.NoError(t, err)
			}
			w := repairWallet{cmd, log}
			early := w.call(ctx, "first", "openai", 1)
			late := w.call(ctx, "second", "openai", 5)
			queue := func(c *walletSettlementCall) {
				receipt, err := r.ApplyUsage(ctx, c.cmd, c.usage)
				require.NoError(t, err)
				require.True(t, receipt.Result.BalanceQueued)
			}
			switch path {
			case "producer", "batch_producer":
				db, barrier := repairBarrierDB(t, ctx, r, "INSERT INTO usage_billing_quotes", 1)
				producer := &usageBillingRepository{db: db, seedRollupBuckets: true}
				producer.EnableBalanceMerge(service.BalanceMergeScope{All: true})
				done := make(chan error, 1)
				go func() {
					if path == "batch_producer" {
						done <- producer.commitWalletBatch([]*walletSettlementCall{w.call(ctx, "half", "openai", .5), w.call(ctx, "rest", "openai", .5)})
						return
					}
					_, err := producer.ApplyUsage(ctx, early.cmd, early.usage)
					done <- err
				}()
				barrier.wait(t)
				queue(late)
				// The earlier sequence ID is still invisible. The worker must defer.
				batch, err := r.FlushBalanceSettlements(ctx)
				require.NoError(t, err)
				require.Equal(t, 1, batch.Deferred)
				require.Empty(t, batch.Results)
				close(barrier.resume)
				require.NoError(t, <-done)
				_, err = r.db.ExecContext(ctx, "UPDATE billing_balance_settlements SET available_at=now() WHERE user_id=$1", cmd.UserID)
				require.NoError(t, err)
				n := 2
				if path == "batch_producer" {
					n = 3
				}
				repairFlush(t, ctx, r, n)
			case "direct":
				queue(early)
				r.EnableBalanceMerge(service.BalanceMergeScope{})
				receipt, err := r.ApplyUsage(ctx, late.cmd, late.usage)
				require.NoError(t, err)
				require.False(t, receipt.Result.BalanceQueued)
				require.True(t, receipt.Result.AutoCreditIssued)
				require.Equal(t, 8., *receipt.Result.NewBalance)
			case "enable_while_waiting":
				// 5 then 1 requires two credits. The stale bulk snapshot would issue only one.
				queue(w.call(ctx, "first", "openai", 5))
				queue(w.call(ctx, "second", "openai", 1))
				gate := repairBegin(t, ctx, r.db)
				_, _, err := lockAutoCreditUser(ctx, gate, cmd.UserID)
				require.NoError(t, err)
				_, err = gate.ExecContext(ctx, configure, cmd.UserID)
				require.NoError(t, err)
				done := make(chan error, 1)
				go func() {
					_, err := r.FlushBalanceSettlements(ctx)
					done <- err
				}()
				repairWaitBlocked(t, ctx, gate, "SELECT u.id FROM users u")
				require.NoError(t, gate.Commit())
				require.NoError(t, <-done)
			}
			repairDrained(t, ctx, r.db)
			var exact bool
			if path == "enable_while_waiting" {
				require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=10 AND
 (SELECT array_agg(balance_before ORDER BY epoch)=ARRAY[7,8]::numeric[] AND
 array_agg(balance_after ORDER BY epoch)=ARRAY[9,10]::numeric[]
 FROM auto_credit_ledger WHERE user_id=$1)
 FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
				require.True(t, exact)
				return
			}
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=8 AND
 (SELECT count(*)=1 AND bool_and(balance_before=6 AND balance_after=8 AND trigger_identity LIKE '%:second')
 FROM auto_credit_ledger WHERE user_id=$1)
 FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
			require.True(t, exact)
		})
	}
}

func TestBillingRepairPostgresTwoConnWindowResetDuringSettlement(t *testing.T) {
	r, cmd, log, client := durableBillingFixture(t)
	ctx := repairContext(t)
	r.db.SetMaxOpenConns(2)
	var quota int64
	require.NoError(t, r.db.QueryRowContext(ctx, repairQuotaInsert, cmd.UserID, "openai").Scan(&quota))
	cutoff := log.CreatedAt.Truncate(time.Microsecond)
	cmd.PlatformQuotaPlatform, cmd.PlatformQuotaCost, cmd.PlatformUsageAt = "openai", .5, cutoff.Add(-time.Second)
	gate := repairBegin(t, ctx, r.db)
	hit, err := applyBillingPlatformQuota(ctx, gate, &cmd, nil)
	require.NoError(t, err)
	require.True(t, hit)
	// The reset must wait at the per-user advisory lock, before touching
	// either the baseline or the durable totals row.
	quotas := NewUserPlatformQuotaRepository(client)
	done := make(chan error, 1)
	go func() { done <- quotas.ResetExpiredWindow(ctx, cmd.UserID, "openai", "daily", cutoff) }()
	repairWaitBlocked(t, ctx, gate, "pg_advisory_xact_lock")
	require.NoError(t, gate.Commit())
	require.NoError(t, <-done)

	// A late pre-reset settlement is excluded, a subsequent one counts.
	for i, offset := range []time.Duration{-time.Second, time.Second} {
		c := (repairWallet{cmd, log}).call(ctx, fmt.Sprintf("reset-%d", i), "openai", .25)
		c.cmd.PlatformUsageAt = cutoff.Add(offset)
		c.cmd.RequestFingerprint = ""
		c.cmd.Normalize()
		rec, err := r.ApplyUsage(ctx, c.cmd, c.usage)
		require.NoError(t, err)
		require.True(t, rec.Result.PlatformQuotaApplied)
		var daily float64
		require.NoError(t, r.db.QueryRowContext(ctx, "SELECT daily_usage_usd FROM usage_platform_quota_totals WHERE quota_id=$1", quota).Scan(&daily))
		require.Equal(t, float64(i)*.25, daily)
	}
}

func TestBillingRepairPostgresStagedOverflowIsolation(t *testing.T) {
	r, cmd, log, _ := durableBillingFixture(t)
	ctx := repairContext(t)
	w := repairWallet{cmd, log}
	before, poison, after := w.call(ctx, "before", "openai", .25), w.call(ctx, "poison", "openai", 1), w.call(ctx, "after", "openai", .5)
	repairStage(t, ctx, r, before, after)
	poison.cmd.Normalize()
	raw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *poison.cmd, Usage: *poison.usage})
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, `INSERT INTO usage_billing_events(request_id,api_key_id,request_fingerprint,schema_version,payload,observed_at)
        VALUES($1,$2,$3,1,jsonb_set($4::jsonb,'{command,AccountQuotaCost}','1e400'::jsonb),$5)`,
		poison.cmd.RequestID, poison.cmd.APIKeyID, poison.cmd.RequestFingerprint, string(raw), poison.usage.CreatedAt)
	require.NoError(t, err)
	keys := []service.UsageBillingEventKey{
		{RequestID: before.cmd.RequestID, APIKeyID: before.cmd.APIKeyID},
		{RequestID: poison.cmd.RequestID, APIKeyID: poison.cmd.APIKeyID},
		{RequestID: after.cmd.RequestID, APIKeyID: after.cmd.APIKeyID},
	}
	out, err := r.applyStagedUsageBillingBatch(ctx, strconv.FormatInt(cmd.UserID, 10), keys)
	require.NoError(t, err)
	require.Len(t, out, 3)
	require.Nil(t, out[1])
	require.True(t, out[0].Settled && out[2].Settled)
	var exact bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=99.25 AND
        (SELECT count(*)=2 FROM usage_billing_dedup) AND
        (SELECT state='blocked' AND attempts=1 AND failure_code='request_conflict' FROM usage_billing_events WHERE request_id='poison')
        FROM users WHERE id=$1`, cmd.UserID).Scan(&exact))
	require.True(t, exact)
}

func TestBillingRepairPostgresVideoLostCommitReply(t *testing.T) {
	for _, outcome := range []string{"completed", "failed"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, r, v, _ := videoPrechargeFixture(t)
			money := &videoTaskRepository{db: r.db}
			id := v.Task.ID
			require.NoError(t, money.ReserveVideo(ctx, v, id))
			require.NoError(t, money.BeginVideoDispatch(ctx, id))
			require.NoError(t, money.AcceptVideo(ctx, id, id))
			require.NoError(t, money.ObserveVideo(ctx, id, outcome))
			cfg := walletFixtureConfig(t, r)
			connector, err := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
			require.NoError(t, err)
			fault := &repairLostReply{Connector: connector}
			db := sql.OpenDB(fault)
			defer db.Close()
			require.NoError(t, (&videoTaskRepository{db: db}).FinalizeVideo(ctx, id))
			require.True(t, fault.committed.Load())
			require.NoError(t, money.FinalizeVideo(ctx, id))
			var state string
			require.NoError(t, r.db.QueryRowContext(ctx, "SELECT state FROM video_precharges WHERE task_uuid=$1 AND cache_dirty", id).Scan(&state))
			require.Equal(t, map[string]string{"completed": "settled", "failed": "refunded"}[outcome], state)
		})
	}
}
