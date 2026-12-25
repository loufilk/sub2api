//go:build unit

package repository

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestRoutePressureBudgetIncludesWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, m, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(384)
		repo := newAccountRepositoryWithSQL(nil, db, nil)
		require.Equal(t, 96, cap(repo.routeReads))
		for range cap(repo.routeReads) {
			repo.routeReads <- struct{}{}
		}
		start := time.Now()
		_, _, err = repo.GatewayRequestAccount(t.Context(), 7, 8)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 2*time.Second, time.Since(start))
		require.Zero(t, db.Stats().InUse)
		require.NoError(t, m.ExpectationsWereMet())
	})
}

func TestSlotReadsShareOnlyTentativeLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, m := routeTestRepo(t)
		row := func(paused bool) *sqlmock.Rows {
			return sqlmock.NewRows([]string{"concurrency", "pool", "limit", "paused"}).AddRow(10, 0, 0, paused)
		}
		m.ExpectQuery("SELECT a.concurrency").WithArgs(int64(7)).WillDelayFor(20 * time.Millisecond).WillReturnRows(row(false))
		ctx, cancel := context.WithCancel(t.Context())
		first := make(chan error, 1)
		go func() { _, err := r.ReadAccountSlotPolicy(ctx, 7, false); first <- err }()
		synctest.Wait()
		second := make(chan error, 1)
		go func() {
			p, err := r.ReadAccountSlotPolicy(t.Context(), 7, false)
			if err == nil && p.Concurrency != 10 {
				err = errors.New("missing shared policy")
			}
			second <- err
		}()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		require.NoError(t, <-second)
		for _, paused := range []bool{false, true} {
			m.ExpectQuery("FOR KEY SHARE OF a").WithArgs(int64(7)).WillReturnRows(row(paused))
			p, err := r.ReadAccountSlotPolicy(t.Context(), 7, true)
			require.NoError(t, err)
			require.Equal(t, paused, p.Paused)
		}
		require.Empty(t, r.routeReads)
		require.NoError(t, m.ExpectationsWereMet())
	})
}

func TestWalletBatchesQueueBeforeSQL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, m, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(32)
		r := &usageBillingRepository{db: db}
		r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
		batches := &walletSettlementBatches{}
		stalled := errors.New("synthetic settlement stall")
		m.ExpectBegin().WillDelayFor(100 * time.Millisecond).WillReturnError(stalled)
		m.ExpectBegin().WillReturnError(stalled)
		m.ExpectBegin().WillReturnError(stalled)
		submit := func(ctx context.Context, user int64, seq int) <-chan error {
			done := make(chan error, 1)
			go func() {
				quote := 0.01
				key := fmt.Sprintf("burst-%d-%d", user, seq)
				c := &service.UsageBillingCommand{UserID: user, APIKeyID: user, AccountID: 3, RequestID: key, BalanceCost: quote, QuotedActualCost: &quote}
				c.Normalize()
				u := &service.UsageLog{UserID: user, APIKeyID: user, AccountID: 3, RequestID: key, ActualCost: quote}
				call := &walletSettlementCall{ctx: ctx, cmd: c, usage: u}
				batches.submit(r, call)
				done <- call.err
			}()
			return done
		}
		first := submit(t.Context(), 1, 0)
		time.Sleep(2 * walletReceiptWait)
		synctest.Wait()
		require.Equal(t, 1, db.Stats().InUse)
		var next []<-chan error
		for n := 1; n <= walletReceiptBatchLimit; n++ {
			next = append(next, submit(t.Context(), 1, n))
		}
		synctest.Wait()
		wait, cancel := context.WithCancel(t.Context())
		excess := submit(wait, 1, 100)
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-excess, context.Canceled)
		require.ErrorIs(t, <-submit(t.Context(), 2, 0), stalled)
		require.Equal(t, 1, db.Stats().InUse)
		require.Empty(t, first, "an unrelated wallet must finish while the hot wallet is stalled")
		require.ErrorIs(t, <-first, stalled)
		for _, done := range next {
			require.ErrorIs(t, <-done, stalled)
		}
		require.Empty(t, batches.open)
		require.NoError(t, m.ExpectationsWereMet())
	})
}
