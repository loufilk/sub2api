//go:build integration && distill

package repository

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func sessionPlans(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_prepared_statements").Scan(&n))
	return n
}

func TestPreparedRouteAdmissionIsLive(t *testing.T) {
	t.Setenv("DISTILL_DB_PLANS", "on")
	raw, cmd, _, client := durableBillingFixture(t)
	db := raw.db
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	ctx := t.Context()
	set := func(v bool) {
		_, err := client.Account.UpdateOneID(cmd.AccountID).SetSchedulable(v).Save(ctx)
		require.NoError(t, err)
	}
	set(true)
	r := newAccountRepositoryWithSQL(client, db, nil)
	n := sessionPlans(t, db)
	for i := range 12 {
		want := i%2 == 0
		set(want)
		row, _, err := r.SchedulingAccountWithParent(ctx, cmd.AccountID)
		require.NoError(t, err)
		require.Equal(t, want, row.Schedulable)
	}
	require.Equal(t, n+1, sessionPlans(t, db))
	_, err := r.SchedulingAccount(service.WithObserverScope(ctx, nil), cmd.AccountID)
	require.Error(t, err)
	require.Equal(t, n+1, sessionPlans(t, db))

	tx, err := client.Tx(ctx)
	require.NoError(t, err)
	func() {
		defer func() { require.NoError(t, tx.Rollback()) }()
		_, err = tx.Account.UpdateOneID(cmd.AccountID).SetSchedulable(true).Save(ctx)
		require.NoError(t, err)
		a, err := r.SchedulingAccount(dbent.NewTxContext(ctx, tx), cmd.AccountID)
		require.NoError(t, err)
		require.True(t, a.Schedulable)
	}()
	require.Equal(t, n+1, sessionPlans(t, db))
	row, _, err := r.SchedulingAccountWithParent(ctx, cmd.AccountID)
	require.NoError(t, err)
	require.False(t, row.Schedulable)
	_, _, err = r.SchedulingAccountWithParent(ctx, -1)
	require.ErrorIs(t, err, service.ErrAccountNotFound)

	_, err = client.Account.UpdateOneID(cmd.AccountID).SetPlatform(service.PlatformOpenAI).
		SetStatus(service.StatusActive).SetSchedulable(true).SetConcurrency(17).Save(ctx)
	require.NoError(t, err)
	for _, paused := range []bool{false, true, false} {
		_, err = db.ExecContext(ctx, `INSERT INTO account_performance_monitors(account_id,config,paused,revision,pause_generation)
			VALUES($1,'{"enabled":true}',$2,1,1) ON CONFLICT(account_id) DO UPDATE SET paused=EXCLUDED.paused`, cmd.AccountID, paused)
		require.NoError(t, err)
		found, err := r.PerformancePaused(ctx, []int64{cmd.AccountID})
		require.NoError(t, err)
		require.Equal(t, paused, found[cmd.AccountID])
		for _, confirm := range []bool{false, true} {
			policy, err := r.ReadAccountSlotPolicy(ctx, cmd.AccountID, confirm)
			require.NoError(t, err)
			require.Equal(t, paused, policy.Paused)
			require.EqualValues(t, 17, policy.Concurrency)
		}
		err = checkLegacyAuthConnectionEgress(ctx, db, cmd.AccountID)
		if paused {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
	rates := &userGroupRateRepository{db: db, sql: db}
	terms, err := rates.GetAgentBillingTerms(ctx, cmd.UserID, 1)
	require.NoError(t, err)
	require.Nil(t, terms)
	_, err = rates.GetAgentBillingTerms(ctx, -1, 1)
	require.ErrorIs(t, err, service.ErrUserNotFound)
	require.Equal(t, n+6, sessionPlans(t, db))
}

// Use a separate single-connection pool. No transaction, prepared statement
// or session state here is shared with the application or the fixture pool.
func TestPreparedRouteStatementBound(t *testing.T) {
	for _, timing := range []bool{false, true} {
		t.Run(fmt.Sprint(timing), func(t *testing.T) {
			db, err := openGatewayPostgres(integrationPostgresDSN, true, timing)
			require.NoError(t, err)
			defer db.Close()
			db.SetMaxOpenConns(1)
			db.SetMaxIdleConns(1)
			read := context.WithValue(t.Context(), routePlanKey{}, true)
			query := func(i int) string { return fmt.Sprintf("SELECT $1::int /* plan-%d */", i) }
			var got int
			require.NoError(t, db.QueryRowContext(t.Context(), query(1), 17).Scan(&got))
			require.Zero(t, sessionPlans(t, db))
			for i := range 2 * maxRoutePlans {
				require.NoError(t, db.QueryRowContext(read, query(i), i+1).Scan(&got))
				require.Equal(t, i+1, got)
			}
			require.Equal(t, maxRoutePlans, sessionPlans(t, db))
			// An invalidated plan must fail closed; a later request may
			// use the normal query path on the same connection.
			_, err = db.ExecContext(t.Context(), "DEALLOCATE ALL")
			require.NoError(t, err)
			require.Error(t, db.QueryRowContext(read, query(0), 25).Scan(&got))
			require.NoError(t, db.QueryRowContext(read, query(0), 26).Scan(&got))
			require.Equal(t, 26, got)
			require.Zero(t, sessionPlans(t, db))
		})
	}
}
