//go:build integration

package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Opt in with WALLET_LOAD_SECONDS=1800 for the half-hour run. Only synthetic
// priced commands in the private billing fixture are used. No gateway calls.
func TestWalletJournalRecoveryUnderLoad(t *testing.T) {
	if os.Getenv("WALLET_LOAD_SECONDS") == "" {
		t.Skip("set WALLET_LOAD_SECONDS for a paced single-wallet run")
	}
	seconds, err := strconv.Atoi(os.Getenv("WALLET_LOAD_SECONDS"))
	require.NoError(t, err)
	require.GreaterOrEqual(t, seconds, 40)
	require.LessOrEqual(t, seconds, 1800)
	ctx := t.Context()
	r, cmd, u, client := durableBillingFixture(t)
	keys := []int64{cmd.APIKeyID}
	for i := 1; i < 4; i++ {
		key := mustCreateApiKey(t, client, &service.APIKey{UserID: cmd.UserID, Key: fmt.Sprintf("sk-mock-load-%d", i), Name: "load", Quota: 100})
		keys = append(keys, key.ID)
	}
	const price = 0.0001
	makeEvent := func(i int) service.UsageBillingEvent {
		c, log := cmd, u
		c.RequestID = fmt.Sprintf("wallet-load-%09d", i)
		c.RequestFingerprint = ""
		c.APIKeyID = keys[i%len(keys)]
		cost := float64(price)
		c.BalanceCost, c.APIKeyQuotaCost, c.QuotedActualCost = cost, cost, &cost
		c.Normalize()
		log.User, log.APIKey = nil, nil
		log.RequestID, log.APIKeyID = c.RequestID, c.APIKeyID
		log.ActualCost, log.TotalCost, log.CreatedAt = price, price, time.Now().UTC()
		return service.UsageBillingEvent{Version: 1, Command: c, Usage: log}
	}
	cfg := walletFixtureConfig(t, r)
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	j, err := r.OpenWalletJournal(cfg)
	require.NoError(t, err)
	defer j.Close()
	const backlog = 4000
	// Simulate a restart with due tickets, using exactly the stored envelope.
	for i := 0; i < backlog; {
		ops := make([]service.WalletMutation, 0, 128)
		for i < backlog && len(ops) < cap(ops) {
			e := makeEvent(i)
			raw, err := json.Marshal(e)
			require.NoError(t, err)
			ops = append(ops, service.WalletMutation{Insert: &service.WalletTicket{
				RequestID: e.Command.RequestID, APIKeyID: e.Command.APIKeyID, Fingerprint: e.Command.RequestFingerprint,
				Payload: raw, CreatedMS: e.Usage.CreatedAt.UnixMilli(),
			}})
			i++
		}
		out, err := j.PersistWalletBatch(ctx, ops)
		require.NoError(t, err)
		for _, v := range out {
			require.NoError(t, v.Err)
			require.True(t, v.Changed)
		}
	}
	begin := time.Now()
	live, _ := startWalletFixture(t, r, cfg)
	var drained time.Duration
	count := backlog
	for _, phase := range []struct{ rate, seconds int }{{120, seconds}, {60, 5}, {150, 5}} {
		first := count
		n := phase.rate * phase.seconds
		elapsed := make([]time.Duration, n)
		failures := make([]error, n)
		var wg sync.WaitGroup
		// Do not create an unbounded number of callers on a slow machine.
		capacity := make(chan struct{}, 192)
		t0 := time.Now()
		for i := range n {
			time.Sleep(time.Until(t0.Add(time.Second * time.Duration(i) / time.Duration(phase.rate))))
			capacity <- struct{}{}
			wg.Go(func() {
				defer func() { <-capacity }()
				e := makeEvent(first + i)
				req, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				rec, err := live.ApplyUsage(req, &e.Command, &e.Usage)
				if err == nil && (rec == nil || !rec.Settled || !rec.Result.Applied || !rec.Result.BalanceQueued) {
					err = fmt.Errorf("missing durable result at %d", i)
				}
				failures[i] = err
				elapsed[i] = time.Since(e.Usage.CreatedAt)
			})
			if drained == 0 && i%phase.rate == 0 {
				var done bool
				err = r.db.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM billing_wallet_journal WHERE request_id<$2)
                    AND (SELECT count(*) FROM usage_billing_quotes WHERE request_id<$2 AND wallet_debit IS NOT NULL)=$1`,
					backlog, makeEvent(backlog).Command.RequestID).Scan(&done)
				if err != nil {
					wg.Wait()
					t.Fatal(err)
				}
				if done {
					drained = time.Since(begin)
				}
			}
		}
		wg.Wait()
		for _, failure := range failures {
			require.NoError(t, failure)
		}
		count += n
		slices.Sort(elapsed)
		t.Logf("rate=%d/s accepted=%d duration=%s live receipt p50=%s p95=%s p99=%s", phase.rate, n, time.Since(t0), elapsed[n/2], elapsed[n*95/100], elapsed[n*99/100])
	}
	require.Eventually(t, func() bool {
		var done bool
		return r.db.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM billing_wallet_journal) AND
          NOT EXISTS(SELECT FROM billing_balance_settlements) AND NOT EXISTS(SELECT FROM billing_balance_pending WHERE event_count<>0 OR amount_usd<>0)`).Scan(&done) == nil && done
	}, 30*time.Second, 100*time.Millisecond)
	if drained == 0 {
		drained = time.Since(begin)
	}
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT
      (SELECT balance FROM users WHERE id=$1)=100-$2::numeric*0.0001
      AND (SELECT count(*)=$2 AND bool_and(actual_cost=0.0001) FROM usage_logs)
      AND (SELECT count(*)=$2 FROM usage_billing_dedup)
      AND (SELECT count(*)=$2 FROM usage_billing_quotes)
      AND (SELECT sum(quota_used) FROM api_keys WHERE user_id=$1)=$2::numeric*0.0001
      AND (SELECT count(*)=$2 FROM usage_logs l JOIN usage_billing_dedup d USING(request_id,api_key_id)
           JOIN usage_billing_quotes q USING(request_id,api_key_id)
           WHERE q.wallet_debit=l.actual_cost AND q.debited_user_id=l.user_id AND d.request_fingerprint=q.request_fingerprint)`, cmd.UserID, count).Scan(&ok))
	require.True(t, ok)
	stats := service.UsageBillingFailureStats().PostgresJournal
	require.Zero(t, stats.Blocked)
	t.Logf("reconciled=%d backlog=%d drain=%s pages=%d storage_errors=%d retries=%d", count, backlog, drained, stats.RecoveryPages, stats.StorageErrors, stats.RetryErrors)
	require.Less(t, drained, 120*time.Second)
}

// Compare live collection delays independent of the outbox. Every variant
// uses the same helper, payload, arrival rate and private database.
func TestWalletJournalCollectionWindows(t *testing.T) {
	if os.Getenv("WALLET_LOAD_SECONDS") == "" {
		t.Skip("opt in with WALLET_LOAD_SECONDS")
	}
	r, makeCall := walletBatchFixture(t)
	const n = 360
	for trial, ms := range []int{1, 2, 5, 5, 2, 1} {
		var b walletSettlementBatches
		calls := make([]*walletSettlementCall, n)
		waits := make([]time.Duration, n)
		for i := range calls {
			calls[i] = makeCall(fmt.Sprintf("delay-%d-%d", trial, i))
		}
		var wg sync.WaitGroup
		start := time.Now()
		for i, c := range calls {
			time.Sleep(time.Until(start.Add(time.Second * time.Duration(i) / 120)))
			wg.Go(func() {
				t0 := time.Now()
				b.submitGroup(r, []*walletSettlementCall{c}, time.Duration(ms)*time.Millisecond)
				waits[i] = time.Since(t0)
			})
		}
		wg.Wait()
		for _, c := range calls {
			require.NoError(t, c.err)
			require.True(t, c.receipt.Settled)
		}
		slices.Sort(waits)
		batch, err := r.FlushBalanceSettlements(t.Context())
		require.NoError(t, err)
		require.Equal(t, n, batch.Selected)
		t.Logf("window=%dms receipts=%d groups=%d p95=%s p99=%s", ms, n, b.groups.Load(), waits[n*95/100], waits[n*99/100])
	}
}
