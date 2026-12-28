package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// Adapted from kiss-kedaya/sub2api@8ec681680d6f22711ac1cd796ad69ccd833c427d.
func (r *usageBillingRepository) EnableBalanceMerge(scope service.BalanceMergeScope) {
	r.mergeScope.Store(&scope)
}

func (r *usageBillingRepository) balanceMergeEnabled(id int64) bool {
	if r.mergeOwner != nil {
		r = r.mergeOwner
	}
	scope := r.mergeScope.Load()
	return scope != nil && scope.Includes(id)
}

// Limit the canary to quoted personal token usage. Team transfers, agent
// commissions, subscriptions, media receipts and legacy journals stay atomic
// with the actual debit. The INSERT also checks authoritative subsite ownership.
// Key quota/rate, account quota and platform quota writes remain synchronous
// and can still serialize a hot key or account. Check limits before expansion.
func canQueueBalance(cmd *service.UsageBillingCommand, usage *service.UsageLog) bool {
	return usage != nil && cmd.QuotedActualCost != nil && cmd.BalanceCost > 0 && !math.IsInf(cmd.BalanceCost, 0) &&
		cmd.TeamID == nil && cmd.FundingLeaseID == "" && cmd.AgentPricing == nil && usage.AgentPricing == nil &&
		cmd.SubscriptionID == nil && cmd.SubscriptionCost == 0 && cmd.BillingType == service.BillingTypeBalance &&
		cmd.ImageCount == 0 && cmd.MediaType == "" && usage.ImageCount == 0 && usage.VideoCount == 0 && usage.MediaType == nil &&
		(usage.BillingMode == nil || *usage.BillingMode == string(service.BillingModeToken))
}

// Fence all producers before nextval. Save must also wait for producers
// that started before auto-credit was enabled.
const creditProducerFence = `pg_advisory_xact_lock_shared(hashtextextended('autocredit:' || u.id::text, 0)) AS producer_lock`
const creditConsumerFence = `SELECT pg_advisory_xact_lock(hashtextextended('autocredit:' || $1::bigint::text, 0))`
const creditEnabledSQL = `SELECT EXISTS(SELECT 1 FROM auto_credit_config WHERE user_id=$1 AND enabled)`
const lockDebitUserSQL = `SELECT id FROM users WHERE id=$1 AND deleted_at IS NULL FOR NO KEY UPDATE`

func enqueueBalanceSettlement(ctx context.Context, tx *sql.Tx, cmd *service.UsageBillingCommand) (int64, error) {
	var id int64
	err := tx.QueryRowContext(ctx, `WITH locked_user AS MATERIALIZED (
        SELECT u.id FROM users u
        WHERE u.id=$4 AND u.deleted_at IS NULL AND u.subsite_id IS NULL FOR KEY SHARE OF u
    ), fenced AS MATERIALIZED (
        SELECT u.id,`+creditProducerFence+` FROM locked_user u
    )
    INSERT INTO billing_balance_settlements
        (request_id,api_key_id,request_fingerprint,user_id,amount_usd)
        SELECT $1,$2,$3,w.id,$5 FROM fenced w RETURNING id`,
		cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, cmd.UserID, cmd.BalanceCost).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return id, err
}

// A restart with a missing/shortened allowlist must still account for, and
// drain, the old users. Their presence never opts them into new queue writes.
func (r *usageBillingRepository) PendingBalanceUsers(ctx context.Context) ([]int64, error) {
	var ids pq.Int64Array
	err := r.db.QueryRowContext(ctx, `SELECT ARRAY(SELECT user_id FROM billing_balance_pending WHERE event_count>0
 UNION SELECT user_id FROM billing_balance_drain_receipts)`).Scan(&ids)
	return ids, err
}

var lastBalanceLagWarning atomic.Int64

// Both terms use one MVCC snapshot, including rows in retry backoff. A pending
// credit receivable has already increased users.balance, so never add it again.
func (r *usageBillingRepository) EffectiveBillingBalance(ctx context.Context, userID int64) (float64, error) {
	start := time.Now()
	var balance float64
	var pending int64
	err := r.db.QueryRowContext(ctx, `SELECT u.balance-p.amount,p.events FROM users u
        CROSS JOIN (SELECT COALESCE(sum(amount_usd),0) AS amount, COALESCE(sum(event_count),0) AS events
            FROM billing_balance_pending WHERE user_id=$1) p
        WHERE u.id=$1 AND u.deleted_at IS NULL`, userID).Scan(&balance, &pending)
	elapsed := time.Since(start)
	if pending >= 1024 || elapsed >= 50*time.Millisecond {
		now := time.Now().Unix()
		if last := lastBalanceLagWarning.Load(); now-last >= 10 && lastBalanceLagWarning.CompareAndSwap(last, now) {
			slog.Warn("billing balance admission lag", "pending", pending, "duration_ms", elapsed.Milliseconds())
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		err = service.ErrUserNotFound
	}
	return balance, err
}

const settlementLock int64 = 0x5355423242414c // SUB2BAL

func (r *usageBillingRepository) FlushBalanceSettlements(ctx context.Context) (service.BalanceSettlementBatch, error) {
	return r.flushBalanceSettlements(ctx, 0)
}

// On a low balance, try one ready batch for an enabled auto-credit wallet.
// Never issue speculative credit against a receivable or replay pending debits.
func (r *usageBillingRepository) FlushBalanceForCredit(ctx context.Context, userID int64) (service.BalanceSettlementBatch, error) {
	var eligible bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM auto_credit_config c
        WHERE c.user_id=$1 AND c.enabled AND EXISTS (SELECT 1 FROM billing_balance_pending
            WHERE user_id=c.user_id AND event_count>0))`, userID).Scan(&eligible)
	if err != nil || !eligible {
		return service.BalanceSettlementBatch{}, err
	}
	return r.flushBalanceSettlements(ctx, userID)
}

func (r *usageBillingRepository) flushBalanceSettlements(ctx context.Context, userID int64) (service.BalanceSettlementBatch, error) {
	var empty service.BalanceSettlementBatch
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer func() { _ = tx.Rollback() }()
	var leader bool
	if err = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock($1)", settlementLock).Scan(&leader); err != nil || !leader {
		return empty, err
	}
	// Bound row lock waits only in the retryable worker, never on request writes.
	if _, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout='100ms'"); err != nil {
		return empty, err
	}
	var ids, owners pq.Int64Array
	var batch service.BalanceSettlementBatch
	err = tx.QueryRowContext(ctx, `SELECT array_agg(id ORDER BY user_id,id),array_agg(user_id ORDER BY user_id,id),
        COALESCE(EXTRACT(epoch FROM now()-min(created_at)),0)
        FROM (SELECT id,user_id,created_at FROM billing_balance_settlements
        WHERE available_at<=now() AND ($2::bigint=0 OR user_id=$2)
        ORDER BY available_at,id LIMIT $1 FOR UPDATE SKIP LOCKED) ready`,
		service.BalanceSettlementBatchSize, userID).Scan(&ids, &owners, &batch.OldestAgeSeconds)
	if err != nil {
		return empty, err
	}
	if userID == 0 {
		batch.Results, err = claimDrainReceipts(ctx, tx)
		if err != nil {
			return empty, err
		}
	}
	if len(ids) == 0 && len(batch.Results) == 0 {
		return empty, nil
	}
	batch.Selected = len(ids)
	// One bulk UPDATE on the normal path. Bound isolation work during an outage.
	budget := 24
	if userID != 0 {
		// A failing admission assist is rolled back. Only the regular worker
		// performs poison isolation, with its own bounded retry budget.
		batch.Results, err = applyBalanceGroup(ctx, tx, ids)
	} else if len(ids) > 0 {
		err = settleBalanceGroup(ctx, tx, ids, owners, &batch, &budget, false)
	}
	if err != nil {
		return empty, err
	}
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	return batch, nil
}

// The original row locks precede all savepoints. A failed group can be
// bisected without releasing the claim or replaying successful siblings.
// Before splitting a single wallet across chronological sub-batches, lock all
// of its pending stripes in ascending order (after its users lock) so sub-batch
// savepoints never acquire stripes out of order or ahead of users.
func settleBalanceGroup(ctx context.Context, tx *sql.Tx, ids, owners []int64, batch *service.BalanceSettlementBatch, budget *int, stripesLocked bool) error {
	if *budget > 0 {
		*budget--
		if _, err := tx.ExecContext(ctx, "SAVEPOINT wallet_batch"); err != nil {
			return err
		}
		results, err := applyBalanceGroup(ctx, tx, ids)
		if err == nil {
			if _, err = tx.ExecContext(ctx, "RELEASE SAVEPOINT wallet_batch"); err != nil {
				return err
			}
			batch.Results = append(batch.Results, results...)
			return nil
		}
		if _, err = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT wallet_batch"); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "RELEASE SAVEPOINT wallet_batch"); err != nil {
			return err
		}
		if len(ids) > 1 {
			if owners[0] != owners[len(owners)-1] {
				mid := len(ids) / 2
				split, _ := slices.BinarySearch(owners, owners[mid])
				if split == 0 {
					for split < len(owners) && owners[split] == owners[0] {
						split++
					}
				}
				if err = settleBalanceGroup(ctx, tx, ids[:split], owners[:split], batch, budget, false); err != nil {
					return err
				}
				return settleBalanceGroup(ctx, tx, ids[split:], owners[split:], batch, budget, false)
			}
			if !stripesLocked {
				var pg *pq.Error
				if _, err = tx.ExecContext(ctx, "SAVEPOINT wallet_stripes"); err != nil {
					return err
				}
				_, lockErr := tx.ExecContext(ctx, `SELECT 1 FROM users WHERE id=$1 AND deleted_at IS NULL FOR NO KEY UPDATE`, owners[0])
				if lockErr == nil {
					var enabled bool
					lockErr = tx.QueryRowContext(ctx, creditEnabledSQL, owners[0]).Scan(&enabled)
					if lockErr == nil && enabled {
						_, lockErr = tx.ExecContext(ctx, creditConsumerFence, owners[0])
					}
				}
				if lockErr == nil {
					_, lockErr = tx.ExecContext(ctx, `SELECT 1 FROM billing_balance_pending p
        JOIN (SELECT DISTINCT user_id,id%128 AS stripe FROM billing_balance_settlements
              WHERE id=ANY($1::bigint[])) t USING(user_id,stripe)
        ORDER BY p.user_id,p.stripe FOR NO KEY UPDATE OF p`, pq.Array(ids))
				}
				if lockErr != nil {
					if _, rbErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT wallet_stripes"); rbErr != nil {
						return rbErr
					}
					if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT wallet_stripes"); relErr != nil {
						return relErr
					}
					if errors.As(lockErr, &pg) && pg.Code == "55P03" {
						return deferBalanceGroup(ctx, tx, ids, batch)
					}
					return lockErr
				}
				if _, err = tx.ExecContext(ctx, "RELEASE SAVEPOINT wallet_stripes"); err != nil {
					return err
				}
			}
			half := len(ids) / 2
			before := batch.Deferred
			if err = settleBalanceGroup(ctx, tx, ids[:half], owners[:half], batch, budget, true); err != nil {
				return err
			}
			if batch.Deferred > before {
				var enabled bool
				if err := tx.QueryRowContext(ctx, creditEnabledSQL, owners[0]).Scan(&enabled); err != nil {
					return err
				}
				if enabled {
					return deferBalanceGroup(ctx, tx, ids[half:], batch)
				}
			}
			return settleBalanceGroup(ctx, tx, ids[half:], owners[half:], batch, budget, true)
		}
	}
	return deferBalanceGroup(ctx, tx, ids, batch)
}

func deferBalanceGroup(ctx context.Context, tx *sql.Tx, ids []int64, batch *service.BalanceSettlementBatch) error {
	_, err := tx.ExecContext(ctx, `UPDATE billing_balance_settlements SET attempts=attempts+1,
        available_at=clock_timestamp() + interval '1 second' * (1 << least(attempts,8))
        WHERE id=ANY($1::bigint[])`, pq.Array(ids))
	batch.Deferred += len(ids)
	return err
}

func applyBalanceGroup(ctx context.Context, tx *sql.Tx, ids []int64) ([]service.BalanceSettlementResult, error) {
	// Save also locks users. Read configuration in the next READ COMMITTED
	// snapshot, after any concurrent configuration change has committed.
	if _, err := tx.ExecContext(ctx, `SELECT u.id FROM users u
 WHERE u.id IN (SELECT DISTINCT user_id FROM billing_balance_settlements WHERE id=ANY($1::bigint[]))
 AND u.deleted_at IS NULL ORDER BY u.id FOR NO KEY UPDATE`, pq.Array(ids)); err != nil {
		return nil, err
	}
	// SUM(NUMERIC) never crosses float64. Only notification DTOs use floats.
	rows, err := tx.QueryContext(ctx, `WITH totals AS (
        SELECT user_id,sum(amount_usd) AS amount,max(id) AS last_id,count(*) AS n
        FROM billing_balance_settlements WHERE id=ANY($1::bigint[]) GROUP BY user_id
    ), wallets AS MATERIALIZED (
        SELECT u.id,u.balance,u.balance_notify_enabled AND u.status='active' AS notify_user,t.amount,t.last_id,t.n,
            EXISTS(SELECT 1 FROM auto_credit_config c WHERE c.user_id=u.id AND c.enabled) AS sequential
        FROM users u JOIN totals t ON u.id=t.user_id WHERE u.deleted_at IS NULL
    ), bulk AS (
        UPDATE users u SET balance=u.balance-w.amount,updated_at=now()
        FROM wallets w WHERE u.id=w.id AND NOT w.sequential
        RETURNING u.id,u.balance,w.notify_user,w.amount,w.last_id,w.n,w.sequential
    ), debits AS (
        SELECT id,balance,notify_user,amount,last_id,n,sequential FROM bulk
        UNION ALL SELECT id,balance,notify_user,amount,last_id,n,sequential FROM wallets WHERE sequential
    ) SELECT d.id,d.balance,d.notify_user,d.amount,d.n,s.api_key_id,s.request_id,d.sequential
      FROM debits d JOIN billing_balance_settlements s ON s.id=d.last_id ORDER BY d.id`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var results []service.BalanceSettlementResult
	var sequential []bool
	var applied int
	for rows.Next() {
		var item service.BalanceSettlementResult
		var n int
		var enabled bool
		if err = rows.Scan(&item.UserID, &item.NewBalance, &item.Notify, &item.Amount, &n, &item.LastKey.APIKeyID, &item.LastKey.RequestID, &enabled); err != nil {
			return nil, err
		}
		applied += n
		results = append(results, item)
		sequential = append(sequential, enabled)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if applied != len(ids) {
		return nil, service.ErrUserNotFound
	}

	// Publish proof of debit only now. Missing or mismatched evidence rolls
	// the wallet back and leaves the original queue entry available to retry.
	var n int
	var configured pq.Int64Array
	err = tx.QueryRowContext(ctx, `WITH proven AS (
        UPDATE usage_billing_quotes q SET debited_user_id=s.user_id,wallet_debit=s.amount_usd
        FROM billing_balance_settlements s WHERE s.id=ANY($1::bigint[])
        AND q.request_id=s.request_id AND q.api_key_id=s.api_key_id
        AND q.request_fingerprint=s.request_fingerprint AND q.wallet_debit IS NULL
        RETURNING s.id
    ) SELECT count(*), ARRAY(SELECT user_id FROM auto_credit_config
        WHERE user_id IN (SELECT user_id FROM billing_balance_settlements WHERE id=ANY($1::bigint[]))) FROM proven`, pq.Array(ids)).Scan(&n, &configured)
	if err != nil {
		return nil, err
	}
	if n != len(ids) {
		return nil, service.ErrUsageBillingRequestConflict
	}

	for i := range results {
		item := &results[i]
		if sequential[i] {
			// Credit can change the closing balance. Adding the gross debit
			// back to it would invent a threshold crossing.
			before := item.NewBalance
			item.BalanceBefore = &before
			if err := settleCreditWallet(ctx, tx, ids, item); err != nil {
				return nil, err
			}
		} else if slices.Contains(configured, item.UserID) {
			// Preserve the debit epoch of a disabled configuration.
			cmd := service.UsageBillingCommand{UserID: item.UserID, APIKeyID: item.LastKey.APIKeyID, RequestID: item.LastKey.RequestID}
			var res service.UsageBillingApplyResult
			if err := advanceAutoCreditAfterDebit(ctx, tx, &cmd, &res); err != nil {
				return nil, err
			}
			if res.NewBalance != nil {
				item.NewBalance = *res.NewBalance
			}
		}
	}
	// Release only these exact events, after all credit work. Conditional
	// count checks and the nonnegative constraints guard against ledger drift.
	err = tx.QueryRowContext(ctx, `WITH removed AS (
        DELETE FROM billing_balance_settlements WHERE id=ANY($1::bigint[])
        RETURNING user_id,id%128 AS stripe,amount_usd
    ), totals AS (
        SELECT user_id,stripe,sum(amount_usd) AS amount,count(*) AS n FROM removed GROUP BY user_id,stripe
    ), locked AS (
        SELECT p.user_id,p.stripe,t.amount,t.n FROM billing_balance_pending p
        JOIN totals t ON p.user_id=t.user_id AND p.stripe=t.stripe
        ORDER BY p.user_id,p.stripe FOR NO KEY UPDATE OF p
    ), adjusted AS (
        UPDATE billing_balance_pending p SET amount_usd=p.amount_usd-t.amount,event_count=p.event_count-t.n
        FROM locked t WHERE p.user_id=t.user_id AND p.stripe=t.stripe RETURNING t.n
    ) SELECT COALESCE(sum(n),0) FROM adjusted`, pq.Array(ids)).Scan(&n)
	if err != nil {
		return nil, err
	}
	if n != len(ids) {
		return nil, service.ErrUsageBillingRequestConflict
	}
	return results, nil
}

// Direct debits must not overtake a queued debit that could trigger credit.
// Take the producer fence before testing pending, even if the queue appears
// empty. NOWAIT avoids a lock cycle with a worker that claimed rows first.
func drainCreditWallet(ctx context.Context, tx *sql.Tx, user int64) error {
	if _, err := tx.ExecContext(ctx, lockDebitUserSQL, user); err != nil {
		return err
	}
	return drainLockedCreditWallet(ctx, tx, user)
}

var errCreditWalletDrainRetryable = errors.New("earlier auto-credit debit remains pending")

func drainLockedCreditWallet(ctx context.Context, tx *sql.Tx, user int64) error {
	var enabled bool
	if err := tx.QueryRowContext(ctx, creditEnabledSQL, user).Scan(&enabled); err != nil || !enabled {
		return err
	}
	if _, err := tx.ExecContext(ctx, creditConsumerFence, user); err != nil {
		var pg *pq.Error
		if errors.As(err, &pg) && pg.Code == "55P03" {
			return fmt.Errorf("%w: %v", errCreditWalletDrainRetryable, err)
		}
		return err
	}
	var ids pq.Int64Array
	var ready bool
	if err := tx.QueryRowContext(ctx, `SELECT array_agg(id ORDER BY id),COALESCE(bool_and(available_at<=clock_timestamp()),true)
 FROM (SELECT id,available_at FROM billing_balance_settlements
 WHERE user_id=$1 AND EXISTS(SELECT 1 FROM billing_balance_pending WHERE user_id=$1 AND event_count>0)
 ORDER BY id FOR UPDATE NOWAIT) pending`, user).Scan(&ids, &ready); err != nil {
		var pg *pq.Error
		if errors.As(err, &pg) && pg.Code == "55P03" {
			return fmt.Errorf("%w: %v", errCreditWalletDrainRetryable, err)
		}
		return err
	}
	if !ready {
		return errCreditWalletDrainRetryable
	}
	if len(ids) == 0 {
		return nil
	}
	results, err := applyBalanceGroup(ctx, tx, ids)
	if err != nil {
		return fmt.Errorf("%w: %s", errCreditWalletDrainRetryable, err.Error())
	}
	// All callers (including media holds) share this transaction. A lost
	// commit reply must neither suppress this result nor cause another debit.
	if len(results) != 1 || results[0].UserID != user || results[0].BalanceBefore == nil {
		return service.ErrUsageBillingRequestConflict
	}
	item := results[0]
	_, err = tx.ExecContext(ctx, `INSERT INTO billing_balance_drain_receipts
        (settlement_id,user_id,api_key_id,request_id,balance_before,balance_after,amount,notify_user)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, ids[len(ids)-1], user, item.LastKey.APIKeyID, item.LastKey.RequestID, *item.BalanceBefore, item.NewBalance, item.Amount, item.Notify)
	return err
}

// Only the regular settlement leader claims these immutable receipts. An
// ambiguous claim commit or a worker crash leaves them eligible after expiry.
func claimDrainReceipts(ctx context.Context, tx *sql.Tx) ([]service.BalanceSettlementResult, error) {
	rows, err := tx.QueryContext(ctx, `WITH ready AS (
 SELECT settlement_id FROM billing_balance_drain_receipts WHERE available_at<=now()
 ORDER BY settlement_id LIMIT 32 FOR UPDATE SKIP LOCKED
 ) UPDATE billing_balance_drain_receipts r SET available_at=clock_timestamp()+interval '30 seconds'
 FROM ready WHERE r.settlement_id=ready.settlement_id
 RETURNING r.settlement_id,r.user_id,r.api_key_id,r.request_id,r.balance_before,r.balance_after,r.amount,r.notify_user`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []service.BalanceSettlementResult
	for rows.Next() {
		var item service.BalanceSettlementResult
		if err = rows.Scan(&item.DrainID, &item.UserID, &item.LastKey.APIKeyID, &item.LastKey.RequestID, &item.BalanceBefore, &item.NewBalance, &item.Amount, &item.Notify); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (r *usageBillingRepository) AcknowledgeBalanceDrains(ctx context.Context, ids []int64) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM billing_balance_drain_receipts WHERE settlement_id=ANY($1::bigint[])`, pq.Array(ids))
	return err
}

// A credit changes the opening balance of the next debit. Read the whole
// outstanding prefix, including unclaimed rows in backoff, before advancing.
func settleCreditWallet(ctx context.Context, tx *sql.Tx, ids []int64, item *service.BalanceSettlementResult) error {
	if _, err := tx.ExecContext(ctx, creditConsumerFence, item.UserID); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,api_key_id,request_id,id=ANY($1::bigint[])
    FROM billing_balance_settlements WHERE user_id=$2 AND id<=(
        SELECT max(id) FROM billing_balance_settlements WHERE user_id=$2 AND id=ANY($1::bigint[]))
    ORDER BY id`, pq.Array(ids), item.UserID)
	if err != nil {
		return err
	}
	defer rows.Close()
	type debit struct {
		id int64
		service.UsageBillingEventKey
	}
	var pending []debit
	for rows.Next() {
		var d debit
		var claimed bool
		if err := rows.Scan(&d.id, &d.APIKeyID, &d.RequestID, &claimed); err != nil {
			return err
		}
		if !claimed {
			return errors.New("earlier auto-credit debit remains pending")
		}
		pending = append(pending, d)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(pending) == 0 {
		return service.ErrUsageBillingRequestConflict
	}
	advanced := false
	for i, d := range pending {
		var below bool
		err := tx.QueryRowContext(ctx, `UPDATE users u SET balance=u.balance-s.amount_usd,updated_at=now()
        FROM billing_balance_settlements s JOIN auto_credit_config c ON c.user_id=s.user_id
        WHERE s.id=$1 AND u.id=$2 AND s.user_id=u.id RETURNING u.balance,u.balance<c.threshold`, d.id, item.UserID).Scan(&item.NewBalance, &below)
		if err != nil {
			return err
		}
		// Preserve a single ordinary epoch when no debit crosses the threshold.
		if !below && (advanced || i < len(pending)-1) {
			continue
		}
		cmd := service.UsageBillingCommand{UserID: item.UserID, RequestID: d.RequestID, APIKeyID: d.APIKeyID}
		var result service.UsageBillingApplyResult
		if err := advanceAutoCreditAfterDebit(ctx, tx, &cmd, &result); err != nil {
			return err
		}
		advanced = true
		if result.AutoCreditIssued {
			item.NewBalance = *result.NewBalance
		}
	}
	return nil
}
